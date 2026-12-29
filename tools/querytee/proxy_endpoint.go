// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/tools/querytee/proxy_endpoint.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package querytee

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/tenant"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

type ResponsesComparator interface {
	Compare(expected, actual []byte, queryEvaluationTime time.Time) (ComparisonResult, error)
}

type QueryRequestDecoder interface {
	DecodeMetricsQueryRequest(ctx context.Context, r *http.Request) (querymiddleware.MetricsQueryRequest, error)
}

type ProxyEndpoint struct {
	backends                          []ProxyBackendInterface
	metrics                           *ProxyMetrics
	logger                            log.Logger
	comparator                        ResponsesComparator
	slowResponseThreshold             time.Duration
	secondaryBackendRequestProportion float64
	skipPreferredBackendFailures      bool

	decoder QueryRequestDecoder

	// The preferred backend, if any.
	preferredBackend ProxyBackendInterface

	route Route
}

func NewProxyEndpoint(backends []ProxyBackendInterface, route Route, metrics *ProxyMetrics, logger log.Logger, comparator ResponsesComparator, slowResponseThreshold time.Duration, secondaryBackendRequestProportion float64, skipPreferredBackendFailures bool, decoder QueryRequestDecoder) *ProxyEndpoint {
	var preferredBackend ProxyBackendInterface
	for _, backend := range backends {
		if backend.Preferred() {
			preferredBackend = backend
			break
		}
	}

	return &ProxyEndpoint{
		backends:                          backends,
		route:                             route,
		metrics:                           metrics,
		logger:                            logger,
		comparator:                        comparator,
		slowResponseThreshold:             slowResponseThreshold,
		secondaryBackendRequestProportion: secondaryBackendRequestProportion,
		preferredBackend:                  preferredBackend,
		skipPreferredBackendFailures:      skipPreferredBackendFailures,
		decoder:                           decoder,
	}
}

func (p *ProxyEndpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Send the same request to all selected backends.
	backends, err := p.selectBackends(r)
	if err != nil {
		level.Error(p.logger).Log("msg", "Unable to select backends", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if len(backends) == 0 {
		level.Warn(p.logger).Log("msg", "No backends selected for request", "route", p.route.RouteName)
		http.Error(w, "no backends selected for request", http.StatusBadRequest)
		return
	}
	resCh := make(chan *backendResponse, len(backends))
	if p.preferredBackend != nil && (len(backends) == 1 || p.comparator == nil) {
		// No comparison or response selection is needed. Stream the preferred body
		// and drain secondary bodies without retaining them.
		responseStarted := false
		var downstreamErr error
		go p.executeBackendRequests(r, backends, resCh, func(res *http.Response) error {
			responseStarted = true
			w.Header().Set("Content-Type", res.Header.Get("Content-Type"))
			for _, value := range res.Header.Values(serverTimingHeader) {
				w.Header().Add(serverTimingHeader, value)
			}
			w.WriteHeader(res.StatusCode)
			writer := &streamResponseWriter{Writer: w}
			_, err := io.Copy(writer, res.Body)
			if err != nil {
				switch {
				case writer.err != nil:
					downstreamErr = writer.err
				case r.Context().Err() != nil:
					// Cancelling the incoming request also interrupts reads from the preferred backend.
					downstreamErr = r.Context().Err()
				default:
					return fmt.Errorf("reading backend response: %w", err)
				}
			}
			// Downstream failures must not be attributed to the backend in logs or metrics.
			return nil
		})
		// Receiving the preferred result ensures its writer has finished before the
		// handler returns. Secondary requests may continue independently.
		res := p.waitBackendResponseForDownstream(resCh)
		p.metrics.responsesTotal.WithLabelValues(p.preferredBackend.Name(), r.Method, p.route.RouteName).Inc()
		if downstreamErr != nil {
			level.Warn(p.logger).Log("msg", "Unable to write response", "err", downstreamErr)
		}
		if res.err == nil && downstreamErr == nil {
			return
		}
		if responseStarted {
			// A partial response must not look like a successful, complete response.
			panic(http.ErrAbortHandler)
		}
		http.Error(w, res.err.Error(), http.StatusInternalServerError)
		return
	}
	go p.executeBackendRequests(r, backends, resCh, nil)

	// Wait for the first response that's feasible to be sent back to the client.
	downstreamRes := p.waitBackendResponseForDownstream(resCh)

	if downstreamRes.err != nil {
		http.Error(w, downstreamRes.err.Error(), http.StatusInternalServerError)
	} else {
		w.Header().Set("Content-Type", downstreamRes.contentType)
		for _, v := range downstreamRes.serverTiming {
			w.Header().Add(serverTimingHeader, v)
		}
		w.WriteHeader(downstreamRes.status)
		if _, err := w.Write(downstreamRes.body); err != nil {
			level.Warn(p.logger).Log("msg", "Unable to write response", "err", err)
		}
	}

	p.metrics.responsesTotal.WithLabelValues(downstreamRes.backend.Name(), r.Method, p.route.RouteName).Inc()
}

// streamResponseWriter records downstream errors separately from backend read errors.
// It intentionally exposes only Write so io.Copy cannot bypass error tracking via ReaderFrom.
type streamResponseWriter struct {
	io.Writer
	err error
}

func (w *streamResponseWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	w.err = err
	return n, err
}

func (p *ProxyEndpoint) selectBackends(r *http.Request) ([]ProxyBackendInterface, error) {
	if len(p.backends) == 1 {
		return p.backends, nil
	}
	minQueryTime, err := p.extractMinTimeFromRequest(r)
	if err != nil {
		return nil, fmt.Errorf("extract min query time: %w", err)
	}

	// On a missing or invalid X-Scope-OrgID header we ignore the error and treat it as no tenants, so the request is still forwarded (and compared) rather than rejected with a query-tee-generated error.
	tenantIDs, _ := tenant.TenantIDsFromOrgID(r.Header.Get("X-Scope-OrgID"))

	selected := []ProxyBackendInterface{}

	if p.preferredBackend != nil {
		selected = append(selected, p.preferredBackend)
	}

	for _, backend := range p.backends {
		if backend.Preferred() {
			continue
		}

		if !backend.ShouldHandleQuery(minQueryTime) {
			continue
		}

		if !backend.ShouldHandleTenants(tenantIDs) {
			continue
		}

		var proportion float64
		if backend.HasConfiguredProportion() {
			proportion = backend.RequestProportion()
		} else {
			proportion = p.secondaryBackendRequestProportion
		}

		if rand.Float64() <= proportion {
			selected = append(selected, backend)
		}
	}
	return selected, nil
}

func (p *ProxyEndpoint) executeBackendRequests(req *http.Request, backends []ProxyBackendInterface, resCh chan *backendResponse, responseHandler func(*http.Response) error) {
	var (
		wg             = sync.WaitGroup{}
		err            error
		body           []byte
		responses      = make([]*backendResponse, 0, len(backends))
		responsesMtx   = sync.Mutex{}
		timingMtx      = sync.Mutex{}
		query          = req.URL.RawQuery
		logger, ctx    = spanlogger.New(req.Context(), p.logger, tracer, "Incoming proxied request")
		evaluationTime = time.Now()
	)

	defer logger.Finish()

	if req.Body != nil {
		body, err = io.ReadAll(req.Body)
		if err != nil {
			level.Warn(logger).Log("msg", "Unable to read request body", "err", err)
			resCh <- &backendResponse{err: err}
			close(resCh)
			return
		}
		if err := req.Body.Close(); err != nil {
			level.Warn(logger).Log("msg", "Unable to close request body", "err", err)
		}

		req.Body = io.NopCloser(bytes.NewReader(body))
		if err := req.ParseForm(); err != nil {
			level.Warn(logger).Log("msg", "Unable to parse form", "err", err)
		}
		query = req.Form.Encode()
	}

	setSpanAndLogTags := func(logger *spanlogger.SpanLogger) {
		logger.SetSpanAndLogTag("path", req.URL.Path)
		logger.SetSpanAndLogTag("query", query)
		logger.SetSpanAndLogTag("route_name", p.route.RouteName)
		logger.SetSpanAndLogTag("user", req.Header.Get("X-Scope-OrgID"))
		logger.SetSpanAndLogTag("user_agent", req.Header.Get("User-Agent"))
	}

	setSpanAndLogTags(logger)

	level.Debug(logger).Log("msg", "Received request")

	for _, transform := range p.route.RequestTransformers {
		req, body, err = transform(req, body, logger)

		if err != nil {
			level.Error(logger).Log("msg", "Transforming request failed", "err", err)
			resCh <- &backendResponse{err: err}
			close(resCh)
			return
		}

		// Update the query used in logging based on the updated request.
		query = req.URL.RawQuery
		if body != nil {
			query = req.Form.Encode()
		}
	}

	// Keep track of the fastest and slowest backends
	var (
		fastestDuration time.Duration
		fastestBackend  ProxyBackendInterface
		slowestDuration time.Duration
		slowestBackend  ProxyBackendInterface
	)

	wg.Add(len(backends))
	for _, b := range backends {
		go func() {
			defer wg.Done()

			// Only the streamed preferred request shares the incoming request's cancellation.
			// Other requests may finish after the handler returns.
			backendCtx := ctx
			backendResponseHandler := responseHandler
			switch {
			case responseHandler == nil:
				backendCtx = context.WithoutCancel(ctx)
			case !b.Preferred():
				backendCtx = context.WithoutCancel(ctx)
				backendResponseHandler = func(res *http.Response) error {
					_, err := io.Copy(io.Discard, res.Body)
					if err != nil {
						return fmt.Errorf("reading backend response: %w", err)
					}
					return nil
				}
			}
			logger, ctx := spanlogger.New(backendCtx, p.logger, tracer, "Outgoing proxied request")
			defer logger.Finish()
			setSpanAndLogTags(logger)
			logger.SetSpanAndLogTag("backend", b.Name())

			var bodyReader io.ReadCloser
			if len(body) > 0 {
				bodyReader = io.NopCloser(bytes.NewReader(body))
			}

			res := &backendResponse{
				backend: b,
			}
			elapsed, err := b.ForwardRequest(ctx, req, bodyReader, func(resp *http.Response) error {
				res.status = resp.StatusCode
				res.contentType = resp.Header.Get("Content-Type")
				res.serverTiming = resp.Header.Values(serverTimingHeader)
				if backendResponseHandler != nil {
					return backendResponseHandler(resp)
				}
				// Retain bodies only for comparison or response selection without a preferred backend.
				var err error
				res.body, err = io.ReadAll(resp.Body)
				if err != nil {
					return fmt.Errorf("reading backend response: %w", err)
				}
				return nil
			})
			res.err = err
			res.elapsedTime = elapsed

			if p.slowResponseThreshold > 0 {
				timingMtx.Lock()
				if elapsed > slowestDuration {
					slowestDuration = elapsed
					slowestBackend = b
				}
				if fastestDuration == 0 || elapsed < fastestDuration {
					fastestDuration = elapsed
					fastestBackend = b
				}
				timingMtx.Unlock()
			}

			// Log with a level based on the backend response.
			lvl := level.Debug
			if !res.succeeded() {
				lvl = level.Warn
			}

			l := lvl(logger)

			// If we got an error (rather than just a non-2xx response), log that and mark the span as failed.
			if err != nil {
				l = log.With(l, "err", err)
				logger.SetError()
			}

			l.Log("msg", "Backend response", "status", res.status, "elapsed", elapsed)
			p.metrics.requestDuration.WithLabelValues(res.backend.Name(), req.Method, p.route.RouteName, strconv.Itoa(res.statusCode())).Observe(elapsed.Seconds())
			logger.SetTag("status", res.status)

			// Keep track of the response if required.
			if p.comparator != nil {
				responsesMtx.Lock()
				responses = append(responses, res)
				responsesMtx.Unlock()
			}

			resCh <- res
		}()
	}

	// Wait until all backend requests completed.
	wg.Wait()
	close(resCh)

	if p.comparator != nil && len(backends) > 1 {
		var preferredResponse *backendResponse
		var secondaryResponses []*backendResponse

		for _, response := range responses {
			if response.backend.Preferred() {
				preferredResponse = response
			} else {
				secondaryResponses = append(secondaryResponses, response)
			}
		}

		// Skip comparison if no preferred backend response was found
		if preferredResponse == nil {
			level.Warn(logger).Log("msg", "skipping response comparison because no preferred backend response was found")
			return
		}

		for _, secondaryResponse := range secondaryResponses {
			result, err := p.compareResponses(preferredResponse, secondaryResponse, evaluationTime)
			switch result {
			case ComparisonFailed:
				level.Error(logger).Log(
					"msg", "response comparison failed",
					"err", err,
					"preferred_backend", preferredResponse.backend.Name(),
					"secondary_backend", secondaryResponse.backend.Name(),
					"expected_response_duration", preferredResponse.elapsedTime,
					"actual_response_duration", secondaryResponse.elapsedTime,
				)
			case ComparisonSkipped:
				level.Warn(logger).Log(
					"msg", "response comparison skipped",
					"err", err,
					"preferred_backend", preferredResponse.backend.Name(),
					"secondary_backend", secondaryResponse.backend.Name(),
					"expected_response_duration", preferredResponse.elapsedTime,
					"actual_response_duration", secondaryResponse.elapsedTime,
				)
			}

			relativeDuration := secondaryResponse.elapsedTime - preferredResponse.elapsedTime
			proportionalDurationDifference := relativeDuration.Seconds() / preferredResponse.elapsedTime.Seconds()
			p.metrics.relativeDuration.WithLabelValues(p.route.RouteName, secondaryResponse.backend.Name()).Observe(relativeDuration.Seconds())
			p.metrics.proportionalDuration.WithLabelValues(p.route.RouteName, secondaryResponse.backend.Name()).Observe(proportionalDurationDifference)
			p.metrics.responsesComparedTotal.WithLabelValues(p.route.RouteName, secondaryResponse.backend.Name(), string(result)).Inc()
		}

		// Log queries that are slower in some backends than others
		if p.slowResponseThreshold > 0 && slowestDuration-fastestDuration >= p.slowResponseThreshold {
			level.Warn(logger).Log(
				"msg", "response time difference between backends exceeded threshold",
				"slowest_duration", slowestDuration,
				"slowest_backend", slowestBackend.Name(),
				"fastest_duration", fastestDuration,
				"fastest_backend", fastestBackend.Name(),
			)
		}
	}
}

func (p *ProxyEndpoint) waitBackendResponseForDownstream(resCh chan *backendResponse) *backendResponse {
	var firstResponse *backendResponse

	for res := range resCh {
		// If the response came from the preferred backend, return it immediately.
		// If there is no preferred backend configured, return the response if it was successful.
		if (res.backend != nil && res.backend.Preferred()) || (p.preferredBackend == nil && res.succeeded()) {
			return res
		}

		// Otherwise if this was the first response, keep track of it for later.
		if firstResponse == nil {
			firstResponse = res
		}
	}

	// No successful response, so let's pick the first one.
	return firstResponse
}

func (p *ProxyEndpoint) compareResponses(expectedResponse, actualResponse *backendResponse, queryEvaluationTime time.Time) (ComparisonResult, error) {
	if !expectedResponse.succeeded() && p.skipPreferredBackendFailures {
		return ComparisonSkipped, fmt.Errorf("skipped comparison of response because the request to the preferred backend failed")
	}

	if expectedResponse.err != nil {
		return ComparisonFailed, fmt.Errorf("skipped comparison of response because the request to the preferred backend failed: %w", expectedResponse.err)
	}

	if actualResponse.err != nil {
		return ComparisonFailed, fmt.Errorf("skipped comparison of response because the request to the secondary backend failed: %w", actualResponse.err)
	}

	if expectedResponse.status != actualResponse.status {
		return ComparisonFailed, fmt.Errorf("expected status code %d (returned by preferred backend) but got %d from secondary backend", expectedResponse.status, actualResponse.status)
	}

	if expectedResponse.contentType != "application/json" {
		return ComparisonSkipped, fmt.Errorf("skipped comparison of response because the response from the preferred backend contained an unexpected content type '%s', expected 'application/json'", expectedResponse.contentType)
	}

	if actualResponse.contentType != "application/json" {
		return ComparisonSkipped, fmt.Errorf("skipped comparison of response because the response from the secondary backend contained an unexpected content type '%s', expected 'application/json'", actualResponse.contentType)
	}

	return p.comparator.Compare(expectedResponse.body, actualResponse.body, queryEvaluationTime)
}

// serverTimingHeader carries the query stats the query-frontend reports (-query-frontend.query-stats-enabled).
const serverTimingHeader = "Server-Timing"

type backendResponse struct {
	backend     ProxyBackendInterface
	status      int
	contentType string
	// serverTiming is forwarded to the client so it gets the same query stats as without query-tee.
	serverTiming []string
	body         []byte
	err          error
	elapsedTime  time.Duration
}

func (r *backendResponse) succeeded() bool {
	if r.err != nil {
		return false
	}

	// We consider the response successful if it's a 2xx or 4xx (but not 429).
	return (r.status >= 200 && r.status < 300) || (r.status >= 400 && r.status < 500 && r.status != 429)
}

func (r *backendResponse) statusCode() int {
	if r.err != nil || r.status <= 0 {
		return 500
	}

	return r.status
}

// extractMinTimeFromRequest extracts the minimum time from a Prometheus API request
// Returns zero time if time parameters cannot be parsed, which causes all backends to handle the query.
func (p *ProxyEndpoint) extractMinTimeFromRequest(r *http.Request) (time.Time, error) {
	queryRequest, err := p.decoder.DecodeMetricsQueryRequest(r.Context(), r)
	if err != nil {
		// If we can't decode the request as a metrics query request, return zero time
		// which will cause all backends to handle the request
		return time.Time{}, nil
	}

	min, _, ok := querymiddleware.ExtractMinMaxTime(r.Context(), queryRequest, queryRequest.GetLookbackDelta())
	if !ok {
		// If we can't extract time information, return zero time
		// which will cause all backends to handle the request
		return time.Time{}, nil
	}
	return time.UnixMilli(min), nil
}
