// SPDX-License-Identifier: AGPL-3.0-only

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	prototypes "github.com/gogo/protobuf/types"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/server"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
	"github.com/grafana/mimir/pkg/frontend/transport"
	frontendv2 "github.com/grafana/mimir/pkg/frontend/v2"
	"github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/querier"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/validation"
)

type memoryProtectionQuery struct {
	name                 string
	expression           string
	rangeQuery           bool
	wantSeries           int
	wantSamplesPerSeries int
}

// TestQueryFrontendMemoryProtection checks admission and recovery under pressure
// from retained query results. Each case uses the production frontend pipeline,
// MQE, and heap sampler in an isolated process with synthetic data and an in-process
// protobuf transport.
//
// Each query shape is tested in 3 stages:
//  1. Admit the selected query and 2 heavy range queries while the sampled heap is
//     below the threshold. Wait until all 3 are admitted before starting execution.
//  2. Hold their completed results in memory before sending responses, keeping all
//     3 HTTP requests in flight. Once the heap sampler detects pressure, send the
//     selected query and vector(1) from each of 2 tenants: 4 new requests. Require
//     HTTP 429 before pipeline entry with limiting enabled, or HTTP 200 when disabled.
//  3. Release the original responses and check their results. After garbage collection
//     and a sample below the threshold, require a new vector(1) request to succeed.
//
// This models memory retained after computation. It does not test memory growth
// during computation or establish a safe production threshold.
func TestQueryFrontendMemoryProtection(t *testing.T) {
	branches := make([]string, 64)
	for i := range branches {
		branches[i] = fmt.Sprintf(`synthetic_memory_samples{series="%d"}`, i)
	}

	for _, queryShape := range []memoryProtectionQuery{
		{
			name:                 "nested aggregation",
			expression:           "count(count without(replica)(synthetic_memory_samples))",
			wantSeries:           1,
			wantSamplesPerSeries: 1,
		},
		{
			name:                 "wide vector",
			expression:           "synthetic_memory_samples",
			wantSeries:           256,
			wantSamplesPerSeries: 1,
		},
		{
			name:                 "month range vector",
			expression:           "synthetic_memory_samples[30d]",
			wantSeries:           256,
			wantSamplesPerSeries: 3601,
		},
		{
			name:                 "label join",
			expression:           "synthetic_memory_samples * on(series) group_left(group) synthetic_memory_info",
			wantSeries:           256,
			wantSamplesPerSeries: 1,
		},
		{
			name:                 "dense subquery",
			expression:           "sum_over_time((sum by(series)(synthetic_memory_samples))[1h:1s])",
			wantSeries:           256,
			wantSamplesPerSeries: 1,
		},
		{
			name:                 "fine step range with empty matcher",
			expression:           `synthetic_memory_samples{host=""}`,
			rangeQuery:           true,
			wantSeries:           256,
			wantSamplesPerSeries: 3601,
		},
		{
			name:                 "histogram range",
			expression:           "histogram_quantile(0.9, sum by(le, service)(rate(synthetic_memory_duration_seconds_bucket[1m])))",
			rangeQuery:           true,
			wantSeries:           16,
			wantSamplesPerSeries: 3600,
		},
		{
			name:                 "generated expression",
			expression:           strings.Join(branches, " or "),
			wantSeries:           64,
			wantSamplesPerSeries: 1,
		},
	} {
		t.Run(queryShape.name, func(t *testing.T) {
			for _, enabled := range []bool{false, true} {
				name := "memory limiting disabled"
				if enabled {
					name = "reject new queries while admitted queries retain results"
				}

				t.Run(name, func(t *testing.T) {
					// A separate heap keeps unrelated tests and their pooled buffers out of admission decisions.
					if os.Getenv("MIMIR_MEMORY_PROTECTION_CHILD") != "1" {
						cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.v", "-test.timeout=90s")
						cmd.Env = append(os.Environ(), "MIMIR_MEMORY_PROTECTION_CHILD=1")

						output, err := cmd.CombinedOutput()
						require.NoError(t, err, "%s", output)
						t.Log(string(output))

						return
					}

					runQueryFrontendMemoryProtection(t, queryShape, enabled)
				})
			}
		})
	}
}

func runQueryFrontendMemoryProtection(t *testing.T, queryShape memoryProtectionQuery, enabled bool) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	reg := prometheus.NewPedanticRegistry()
	rt, backend := newMemoryProtectionFrontend(t, reg)

	// Separate barriers control when admitted queries execute and when their responses are sent.
	const requests = 3
	admitted := make(chan struct{}, requests)
	retained := make(chan struct{}, requests)
	execute := make(chan struct{})
	release := make(chan struct{})

	start := sync.OnceFunc(func() {
		close(execute)
	})
	finish := sync.OnceFunc(func() {
		close(release)
	})

	// Rejected requests must not reach this counter inside the query pipeline.
	var entered atomic.Int64

	controlled := querymiddleware.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		entered.Add(1)

		hold := r.Header.Get("X-Test-Hold-Response") == "true"
		if hold {
			admitted <- struct{}{}

			select {
			case <-execute:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}

		response, err := rt.RoundTrip(r)
		if err != nil || !hold {
			return response, err
		}

		// The production codec retains the query result until this streaming body is consumed.
		retained <- struct{}{}

		select {
		case <-release:
			return response, nil
		case <-r.Context().Done():
			return nil, errors.Join(r.Context().Err(), response.Body.Close())
		}
	})

	handler := transport.NewHandler(transport.HandlerConfig{}, controlled, log.NewNopLogger(), reg)
	defer handler.Stop()

	// Two collections clear sync.Pool buffers before measuring the baseline heap.
	runtime.GC()
	runtime.GC()
	baseline := memoryProtectionHeap()
	threshold := baseline + (8 << 20)

	// Observe pressure even with admission disabled, so both cases check the same condition.
	lim := limiter.NewUtilizationBasedLimiter(0, threshold, false, log.NewNopLogger(), reg)
	require.NoError(t, services.StartAndAwaitRunning(ctx, lim))

	defer func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), lim))
	}()

	require.Empty(t, lim.LimitingReason())

	var h http.Handler = handler
	if enabled {
		h = transport.NewMemoryLimitMiddleware(lim, reg).Wrap(h)
	}

	frontend := httptest.NewServer(middleware.AuthenticateUser.Wrap(h))
	defer frontend.Close()

	// Unblock requests before closing the server if an assertion fails.
	defer finish()
	defer start()

	client := frontend.Client()
	client.Timeout = 45 * time.Second

	type result struct {
		status int
		body   string
		err    error
	}

	// Keep successful response data out of the results channel so it can be collected.
	request := func(q memoryProtectionQuery, tenant string, hold bool) result {
		values := url.Values{"query": {q.expression}, "time": {"3600"}}
		path := "/api/v1/query"
		if q.rangeQuery {
			path = "/api/v1/query_range"
			values.Set("start", "0")
			values.Set("end", "3600")
			values.Set("step", "1")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, frontend.URL+path+"?"+values.Encode(), nil)
		if err != nil {
			return result{err: err}
		}

		req.Header.Set("X-Scope-OrgID", tenant)
		if hold {
			req.Header.Set("X-Test-Hold-Response", "true")
		}

		resp, err := client.Do(req)
		if err != nil {
			return result{err: err}
		}

		body, readErr := io.ReadAll(resp.Body)
		if err := errors.Join(readErr, resp.Body.Close()); err != nil {
			return result{err: err}
		}

		if resp.StatusCode != http.StatusOK {
			return result{status: resp.StatusCode, body: string(body)}
		}

		var decoded struct {
			Status string `json:"status"`
			Data   struct {
				ResultType string          `json:"resultType"`
				Result     json.RawMessage `json:"result"`
			} `json:"data"`
		}

		if err := json.Unmarshal(body, &decoded); err != nil {
			return result{err: err}
		}

		if decoded.Status != "success" {
			return result{err: fmt.Errorf("query failed: %s", body)}
		}

		switch decoded.Data.ResultType {
		case "vector":
			var vector model.Vector
			if err := json.Unmarshal(decoded.Data.Result, &vector); err != nil {
				return result{err: err}
			}

			if len(vector) != q.wantSeries {
				return result{err: fmt.Errorf("expected %d series, got %d", q.wantSeries, len(vector))}
			}
		case "matrix":
			var matrix model.Matrix
			if err := json.Unmarshal(decoded.Data.Result, &matrix); err != nil {
				return result{err: err}
			}

			if len(matrix) != q.wantSeries {
				return result{err: fmt.Errorf("expected %d series, got %d", q.wantSeries, len(matrix))}
			}

			for _, series := range matrix {
				if len(series.Values) != q.wantSamplesPerSeries {
					return result{err: fmt.Errorf("expected %d samples for %s, got %d", q.wantSamplesPerSeries, series.Metric, len(series.Values))}
				}
			}
		default:
			return result{err: fmt.Errorf("unexpected result type: %s", decoded.Data.ResultType)}
		}

		return result{status: resp.StatusCode}
	}

	// This health check completes before the 3 workload requests are submitted.
	cheap := memoryProtectionQuery{
		expression:           "vector(1)",
		wantSeries:           1,
		wantSamplesPerSeries: 1,
	}

	healthy := request(cheap, "synthetic-a", false)
	require.NoError(t, healthy.err)
	require.Equal(t, http.StatusOK, healthy.status)

	// Stage 1: admit the selected query shape and 2 heavy range queries below the threshold.
	entered.Store(0)

	results := make(chan result, requests)
	background := memoryProtectionQuery{
		expression:           "synthetic_memory_samples",
		rangeQuery:           true,
		wantSeries:           256,
		wantSamplesPerSeries: 3601,
	}

	go func() {
		results <- request(queryShape, "synthetic-a", true)
	}()
	for range requests - 1 {
		go func() {
			results <- request(background, "synthetic-b", true)
		}()
	}

	wait := func(events <-chan struct{}) {
		t.Helper()

		for range requests {
			select {
			case <-events:
			case r := <-results:
				t.Fatalf("request finished before release: status=%d error=%v body=%s", r.status, r.err, r.body)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}

	wait(admitted)

	// Stage 2: hold completed results in memory and reject new requests under pressure.
	start()
	wait(retained)
	require.Equal(t, int64(requests), entered.Load())
	require.Eventually(t, func() bool {
		return backend.active.Load() == 0
	}, 5*time.Second, 10*time.Millisecond)

	// Measure retained results after querier execution and temporary allocations have been cleared.
	runtime.GC()
	runtime.GC()
	retainedHeap := memoryProtectionHeap()
	require.Greater(t, retainedHeap, threshold, "live query results must exceed the heap threshold")

	require.Eventually(t, func() bool {
		return lim.LimitingReason() == "memory"
	}, 5*time.Second, 10*time.Millisecond)
	require.Empty(t, results, "admitted queries must still be in flight")

	// Each tenant sends the selected query and vector(1), for 4 new requests in total.
	for _, tenant := range []string{"synthetic-a", "synthetic-b"} {
		for _, incoming := range []memoryProtectionQuery{queryShape, cheap} {
			response := request(incoming, tenant, false)
			require.NoError(t, response.err)

			if enabled {
				require.Equal(t, http.StatusTooManyRequests, response.status)
				require.Contains(t, response.body, string(globalerror.QueryFrontendMemoryUtilizationLimited))
			} else {
				require.Equal(t, http.StatusOK, response.status)
			}
		}
	}

	if enabled {
		require.Equal(t, int64(requests), entered.Load(), "rejected queries must not enter the query pipeline")

		families, err := reg.Gather()
		require.NoError(t, err)

		var rejected float64
		for _, family := range families {
			if family.GetName() == "cortex_query_frontend_memory_rejected_requests_total" {
				rejected = family.Metric[0].GetCounter().GetValue()
			}
		}

		require.Equal(t, float64(4), rejected)
	} else {
		require.Equal(t, int64(requests+4), entered.Load())
	}

	require.Empty(t, results)

	// Stage 3: release the admitted requests and verify admission recovers as pressure falls.
	finish()
	for range requests {
		select {
		case response := <-results:
			require.NoError(t, response.err)
			require.Equal(t, http.StatusOK, response.status)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	require.Eventually(t, func() bool {
		runtime.GC()
		return lim.LimitingReason() == ""
	}, 10*time.Second, 50*time.Millisecond)

	recovered := request(cheap, "synthetic-a", false)
	require.NoError(t, recovered.err)
	require.Equal(t, http.StatusOK, recovered.status)

	t.Logf("limiting enabled=%t baseline heap=%d threshold=%d retained heap=%d", enabled, baseline, threshold, retainedHeap)
}

func memoryProtectionHeap() uint64 {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)

	return samples[0].Value.Uint64()
}

func newMemoryProtectionFrontend(t *testing.T, reg *prometheus.Registry) (http.RoundTripper, *memoryProtectionBackend) {
	t.Helper()

	logger := log.NewNopLogger()

	// The querier evaluates the synthetic data through its production dispatcher and MQE.
	opts := streamingpromql.NewTestEngineOpts()
	backendPlanner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	backendEngine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(opts.CommonOpts.Reg), backendPlanner)
	require.NoError(t, err)

	var data []storage.Series
	from, to := time.Unix(0, 0), time.Unix(3600, 0)
	for i := range 256 {
		data = append(data,
			testdatagen.NewSeries(
				labels.FromStrings("__name__", "synthetic_memory_samples", "replica", strconv.Itoa(i%2), "series", strconv.Itoa(i)),
				from, to, time.Second, testdatagen.ArithmeticSequence(0),
			),
			testdatagen.NewSeries(
				labels.FromStrings("__name__", "synthetic_memory_info", "group", strconv.Itoa(i%8), "series", strconv.Itoa(i)),
				from, to, time.Minute, func(int64) float64 {
					return 1
				},
			),
		)
	}

	for i := range 16 {
		for bucketIndex, le := range []string{"0.1", "0.5", "1", "+Inf"} {
			data = append(data, testdatagen.NewSeries(
				labels.FromStrings("__name__", "synthetic_memory_duration_seconds_bucket", "le", le, "service", strconv.Itoa(i)),
				from, to, time.Second, testdatagen.Factor(float64(bucketIndex+1)),
			))
		}
	}

	queryable := memoryProtectionQueryable{Queryable: testdatagen.StorageSeriesQueryable(data)}
	backendReg := prometheus.NewPedanticRegistry()
	backend := &memoryProtectionBackend{
		ctx: t.Context(),
		dispatcher: querier.NewDispatcher(
			backendEngine,
			queryable,
			querier.NewRequestMetrics(backendReg),
			server.NewServerMetrics(server.Config{Registerer: backendReg}),
			&propagation.NoopExtractor{},
			logger,
		),
	}

	// Keep sharding and splitting inside the frontend's MQE, with results caching disabled.
	var limits validation.Limits
	var cfg querymiddleware.Config
	var remoteCfg frontendv2.Config
	flagext.DefaultValues(&limits, &cfg, &remoteCfg)
	limits.QueryShardingTotalShards = 4
	overrides := validation.NewOverrides(limits, nil)

	opts = streamingpromql.NewTestEngineOpts()
	opts.CommonOpts.Reg = reg
	opts.MemoryConsumptionTrackerFactory = limiter.NewInflightMemoryConsumptionTracker(nil, nil)
	opts.RangeQuerySplittingAndCaching.SplitEnabled = true
	opts.RangeQuerySplittingAndCaching.SplitInterval = 30 * time.Minute

	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(overrides, 0, nil, reg, logger))
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

	engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(reg), planner)
	require.NoError(t, err)
	require.NoError(t, frontendv2.RegisterRemoteExecutionMaterializers(engine, backend, remoteCfg))

	codec := querymiddleware.NewCodec(reg, 5*time.Minute, "json", nil, &propagation.NoopInjector{}, logger)
	cfg.CacheResults = false
	cfg.ShardedQueries = true
	cfg.EnableRemoteExecution = true
	cfg.UseMQEForSharding = true
	cfg.UseMQEForSplittingAndCachingResults = true

	tw, err := querymiddleware.NewTripperware(
		cfg,
		logger,
		overrides,
		opts.Limits,
		codec,
		nil,
		nil,
		engine,
		opts.CommonOpts,
		nil,
		true,
		false,
		engine,
		reg,
		opts.MemoryConsumptionTrackerFactory,
	)
	require.NoError(t, err)

	return tw(querymiddleware.RoundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected HTTP request to backend")
	})), backend
}

type memoryProtectionQueryable struct {
	storage.Queryable
}

func (memoryProtectionQueryable) ChunkQuerier(int64, int64) (storage.ChunkQuerier, error) {
	return nil, errors.New("unexpected chunk query")
}

type memoryProtectionBackend struct {
	ctx        context.Context
	dispatcher *querier.Dispatcher
	active     atomic.Int64
}

func (b *memoryProtectionBackend) DoProtobufRequest(ctx context.Context, req proto.Message, _, _ time.Time) (frontendv2.ResponseStream, error) {
	encoded, err := prototypes.MarshalAny(req)
	if err != nil {
		return nil, err
	}

	tenantID, err := user.ExtractOrgID(ctx)
	if err != nil {
		return nil, err
	}

	// An RPC carries the tenant and cancellation, but not the frontend's memory tracker or stats.
	backendCtx, cancel := context.WithCancel(user.InjectOrgID(b.ctx, tenantID))
	stop := context.AfterFunc(ctx, cancel)
	_, backendCtx = stats.ContextWithEmptyStats(backendCtx)

	stream := &memoryProtectionStream{
		messages: make(chan *frontendv2pb.QueryResultStreamRequest),
		cancel: func() {
			stop()
			cancel()
		},
	}

	b.active.Add(1)
	go func() {
		defer b.active.Add(-1)
		defer close(stream.messages)

		b.dispatcher.HandleProtobuf(backendCtx, encoded, propagation.MapCarrier{}, stream)
	}()

	return stream, nil
}

type memoryProtectionStream struct {
	messages chan *frontendv2pb.QueryResultStreamRequest
	cancel   context.CancelFunc
}

func (s *memoryProtectionStream) Write(ctx context.Context, message *frontendv2pb.QueryResultStreamRequest) error {
	// Match wire ownership: the querier can reuse its buffers after Write returns.
	encoded, err := proto.Marshal(message)
	if err != nil {
		return err
	}

	decoded := &frontendv2pb.QueryResultStreamRequest{}
	if err := proto.Unmarshal(encoded, decoded); err != nil {
		return err
	}

	select {
	case s.messages <- decoded:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *memoryProtectionStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	select {
	case message, ok := <-s.messages:
		if !ok {
			return nil, io.EOF
		}

		return message, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *memoryProtectionStream) Close() {
	s.cancel()
}
