// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/web/api/v1/api.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package querier

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	prototypes "github.com/gogo/protobuf/types"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/server"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	querier_stats "github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

var evaluateQueryRequestMessageName = proto.MessageName(&querierpb.EvaluateQueryRequest{})

var errMQENotEnabled = errors.New("MQE is not enabled on this querier")
var errZeroBatchSize = errors.New("requested batch size cannot be 0 for an instant vector result")
var errNoNodesInRequest = errors.New("request contains no nodes to evaluate")

type Dispatcher struct {
	engine    *streamingpromql.Engine
	queryable storage.SampleAndChunkQueryable
	extractor propagation.Extractor
	logger    log.Logger

	// We need to report two kinds of metrics, to mirror those emitted by HTTP requests:
	// cortex_querier_... (eg. cortex_querier_inflight_requests), and
	// cortex_... (eg. cortex_inflight_requests).
	querierMetrics *RequestMetrics
	serverMetrics  *server.Metrics

	// This will usually be time.Now(), but is replaced in some tests.
	timeNow func() time.Time
}

func NewDispatcher(engine *streamingpromql.Engine, queryable storage.SampleAndChunkQueryable, querierMetrics *RequestMetrics, serverMetrics *server.Metrics, extractor propagation.Extractor, logger log.Logger) *Dispatcher {
	queryable = NewErrorTranslateSampleAndChunkQueryable(queryable)

	return &Dispatcher{
		engine:         engine,
		queryable:      queryable,
		extractor:      extractor,
		logger:         logger,
		querierMetrics: querierMetrics,
		serverMetrics:  serverMetrics,
		timeNow:        time.Now,
	}
}

func (d *Dispatcher) HandleProtobuf(ctx context.Context, req *prototypes.Any, metadata propagation.Carrier, stream frontendv2pb.QueryResultStream) {
	logger := spanlogger.FromContext(ctx, d.logger)
	writer := newQueryResponseWriter(stream, d.querierMetrics, d.serverMetrics, logger)
	messageName, err := prototypes.AnyMessageName(req)
	writer.Start(messageName, len(req.Value)) // We deliberately call this before checking the error below, so that we still get stats for malformed requests.
	defer writer.Finish()

	if err != nil {
		writer.WriteError(ctx, apierror.TypeBadData, fmt.Errorf("malformed query request type %q: %w", req.TypeUrl, err))
		return
	}

	tenantID, err := user.ExtractOrgID(ctx)
	if err != nil {
		writer.WriteError(ctx, apierror.TypeBadData, err)
		return
	}

	ctx, err = d.extractor.ExtractFromCarrier(ctx, metadata)
	if err != nil {
		writer.WriteError(ctx, apierror.TypeBadData, err)
		return
	}

	writer.tenantID = tenantID

	switch messageName {
	case evaluateQueryRequestMessageName:
		d.evaluateQuery(ctx, req.Value, writer)

	default:
		writer.WriteError(ctx, apierror.TypeBadData, fmt.Errorf("unknown query request type %q", req.TypeUrl))
	}
}

func (d *Dispatcher) evaluateQuery(ctx context.Context, body []byte, resp *queryResponseWriter) {
	startTime := d.timeNow()
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("request.type", evaluateQueryRequestMessageName))

	if d.engine == nil {
		resp.WriteError(ctx, apierror.TypeNotFound, errMQENotEnabled)
		return
	}

	req := &querierpb.EvaluateQueryRequest{}
	if err := proto.Unmarshal(body, req); err != nil {
		resp.WriteError(ctx, apierror.TypeInternal, fmt.Errorf("could not read request body: %w", err))
		return
	}

	d.querierMetrics.PlansReceived.WithLabelValues(req.Plan.Version.String()).Inc()
	d.querierMetrics.NodesPerQueryEvaluationRequest.Observe(float64(len(req.Nodes)))

	if len(req.Nodes) == 0 {
		resp.WriteError(ctx, apierror.TypeBadData, errNoNodesInRequest)
		return
	}

	nodeIndices := make([]int64, 0, len(req.Nodes))
	for _, node := range req.Nodes {
		nodeIndices = append(nodeIndices, node.NodeIndex)
	}

	nodes, err := req.Plan.DecodeNodes(nodeIndices...)
	if err != nil {
		resp.WriteError(ctx, apierror.TypeBadData, fmt.Errorf("could not decode plan: %w", err))
		return
	}

	nodeRequests := make([]streamingpromql.NodeEvaluationRequest, 0, len(nodes))
	nodeToIndexMap := make(map[planning.Node]int64, len(nodes))
	instantVectorNodeCount := 0
	for idx, node := range nodes {
		nodeRequests = append(nodeRequests, streamingpromql.NodeEvaluationRequest{
			Node:      node,
			TimeRange: req.Nodes[idx].TimeRange.Decode(),
		})

		nodeToIndexMap[node] = req.Nodes[idx].NodeIndex

		if typ, err := node.ResultType(); err != nil {
			resp.WriteError(ctx, apierror.TypeInternal, fmt.Errorf("could not get result type for node: %w", err))
			return
		} else if typ == parser.ValueTypeVector {
			instantVectorNodeCount++
		}
	}

	if len(nodeToIndexMap) != len(req.Nodes) {
		resp.WriteError(ctx, apierror.TypeBadData, fmt.Errorf("request contains at least one node multiple times: have %v requested node(s), but only %v unique node(s)", len(req.Nodes), len(nodeToIndexMap)))
		return
	}

	e, err := d.engine.NewEvaluator(ctx, d.queryable, req.Plan.DecodeParameters(), nodeRequests)
	if err != nil {
		resp.WriteError(ctx, apierror.TypeBadData, fmt.Errorf("could not materialize query: %w", err))
		return
	}

	defer e.Close()

	e.RemoteResponseStats = &resp.responseStats

	observer := &evaluationObserver{
		w:                              resp,
		nodeIndices:                    nodeToIndexMap,
		startTime:                      startTime,
		timeNow:                        d.timeNow,
		originalExpression:             req.Plan.OriginalExpression,
		batchSize:                      req.BatchSize,
		seriesMetadataBatchSize:        req.SeriesMetadataBatchSize,
		sendPerNodeAnnotations:         req.EnablePerNodeAnnotations,
		instantVectorSeriesDataBatches: make(map[planning.Node]*instantVectorSeriesDataBatch, instantVectorNodeCount),
	}

	if err := e.Evaluate(ctx, observer); err != nil {
		resp.WriteError(ctx, apierror.TypeExec, err)
		return
	}

	span.SetStatus(codes.Ok, "evaluation completed successfully")
}

func errorTypeForError(err error, fallback apierror.Type) mimirpb.QueryErrorType {
	apiErrorType := apierror.TypeForError(err, fallback)
	t, conversionErr := mimirpb.ErrorTypeFromAPIErrorType(apiErrorType)

	// ErrorTypeFromAPIErrorType should never fail, as the APIError and QueryErrorType enums should remain
	// in sync (and this is enforced with a test).
	// If this does fail, it's a bug and should be fixed.
	if conversionErr != nil {
		return mimirpb.QUERY_ERROR_TYPE_INTERNAL
	}

	return t
}

type queryResponseWriter struct {
	stream         frontendv2pb.QueryResultStream
	querierMetrics *RequestMetrics
	serverMetrics  *server.Metrics
	logger         *spanlogger.SpanLogger
	responseStats  streamingpromql.RemoteEvaluationResponseStats

	querierInflightRequests     prometheus.Gauge
	serverInflightRequests      prometheus.Gauge
	querierResponseMessageBytes prometheus.Observer
	serverResponseMessageBytes  prometheus.Observer
	startTime                   time.Time
	routeName                   string
	status                      string
	tenantID                    string
}

func newQueryResponseWriter(stream frontendv2pb.QueryResultStream, querierMetrics *RequestMetrics, serverMetrics *server.Metrics, logger *spanlogger.SpanLogger) *queryResponseWriter {
	return &queryResponseWriter{
		stream:         stream,
		querierMetrics: querierMetrics,
		serverMetrics:  serverMetrics,
		logger:         logger,
	}
}

// Start emits metrics at the start of request processing.
// It should only be called once per instance.
func (w *queryResponseWriter) Start(routeName string, payloadSize int) {
	if routeName == "" {
		routeName = "<invalid>"
	}

	w.routeName = routeName
	w.status = "OK"
	w.startTime = time.Now()

	w.querierInflightRequests = w.querierMetrics.InflightRequests.WithLabelValues("gRPC", routeName)
	w.querierInflightRequests.Inc()
	w.serverInflightRequests = w.serverMetrics.InflightRequests.WithLabelValues("gRPC", routeName)
	w.serverInflightRequests.Inc()

	w.querierMetrics.ReceivedMessageSize.WithLabelValues("gRPC", routeName).Observe(float64(payloadSize))
	w.serverMetrics.ReceivedMessageSize.WithLabelValues("gRPC", routeName).Observe(float64(payloadSize))
	w.querierResponseMessageBytes = w.querierMetrics.SentMessageSize.WithLabelValues("gRPC", routeName)
	w.serverResponseMessageBytes = w.serverMetrics.SentMessageSize.WithLabelValues("gRPC", routeName)
}

// Finish emits metrics at the end of request processing.
// It should only be called after Start is called, and should only be called once per instance.
func (w *queryResponseWriter) Finish() {
	duration := time.Since(w.startTime)
	w.querierMetrics.RequestDuration.WithLabelValues("gRPC", w.routeName, w.status, "false").Observe(duration.Seconds())
	w.serverMetrics.RequestDuration.WithLabelValues("gRPC", w.routeName, w.status, "false").Observe(duration.Seconds())
	w.serverMetrics.PerTenantRequestDuration.WithLabelValues("gRPC", w.routeName, w.status, "false", w.tenantID).Observe(duration.Seconds())
	w.serverMetrics.PerTenantRequestTotal.WithLabelValues("gRPC", w.routeName, w.status, "false", w.tenantID).Inc()

	w.querierInflightRequests.Dec()
	w.serverInflightRequests.Dec()
}

func (w *queryResponseWriter) Write(ctx context.Context, r querierpb.EvaluateQueryResponse) error {
	resp := &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &r,
		},
	}

	if err := w.write(ctx, resp); err != nil {
		if grpcutil.IsCanceled(err) {
			level.Debug(w.logger).Log("msg", "failed to write message to query-frontend stream because the request was canceled", "err", err)
		} else {
			level.Warn(w.logger).Log("msg", "failed to write message to query-frontend stream", "err", err)
		}

		return err
	}

	switch m := r.Message.(type) {
	case *querierpb.EvaluateQueryResponse_SeriesMetadata:
		w.responseStats.SeriesCount += uint64(len(m.SeriesMetadata.Series))
		w.responseStats.SeriesBytes += uint64(m.SeriesMetadata.Size())
	case *querierpb.EvaluateQueryResponse_InstantVectorSeriesData:
		for _, series := range m.InstantVectorSeriesData.Series {
			w.responseStats.SamplesCount += uint64(len(series.Floats) + len(series.Histograms))
		}
		w.responseStats.SamplesBytes += uint64(m.InstantVectorSeriesData.Size())
	case *querierpb.EvaluateQueryResponse_RangeVectorStepData:
		w.responseStats.SamplesCount += uint64(len(m.RangeVectorStepData.Floats) + len(m.RangeVectorStepData.Histograms))
		w.responseStats.SamplesBytes += uint64(m.RangeVectorStepData.Size())
	case *querierpb.EvaluateQueryResponse_ScalarValue:
		w.responseStats.SeriesCount++
		w.responseStats.SamplesCount += uint64(len(m.ScalarValue.Values))
		w.responseStats.SamplesBytes += uint64(m.ScalarValue.Size())
	case *querierpb.EvaluateQueryResponse_StringValue:
		w.responseStats.SeriesCount++
		w.responseStats.SamplesCount++
		w.responseStats.SamplesBytes += uint64(m.StringValue.Size())
	}

	return nil
}

func (w *queryResponseWriter) WriteError(ctx context.Context, fallbackType apierror.Type, err error) {
	typ := errorTypeForError(err, fallbackType)
	errMsg := err.Error()

	if typ == mimirpb.QUERY_ERROR_TYPE_CANCELED {
		level.Debug(w.logger).Log("msg", "returning cancelled status", "type", typ.String(), "err", errMsg)
	} else {
		span := trace.SpanFromContext(ctx)
		span.SetStatus(codes.Error, errMsg)

		level.Warn(w.logger).Log("msg", "returning error", "type", typ.String(), "err", errMsg)
	}

	w.status = "ERROR_" + strings.TrimPrefix(typ.String(), "QUERY_ERROR_TYPE_")

	resp := &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_Error{
			Error: &querierpb.Error{
				Type:    typ,
				Message: errMsg,
			},
		},
	}

	if err := w.write(ctx, resp); err != nil {
		if grpcutil.IsCanceled(err) {
			level.Debug(w.logger).Log("msg", "failed to write error to query-frontend stream because the request was canceled", "writeErr", err, "originalErr", errMsg)
		} else {
			level.Warn(w.logger).Log("msg", "failed to write error to query-frontend stream", "writeErr", err, "originalErr", errMsg)
		}
	}
}

func (w *queryResponseWriter) write(ctx context.Context, resp *frontendv2pb.QueryResultStreamRequest) error {
	size := float64(resp.Size())
	w.querierResponseMessageBytes.Observe(size)
	w.serverResponseMessageBytes.Observe(size)

	return w.stream.Write(ctx, resp)
}

type evaluationObserver struct {
	w                       *queryResponseWriter
	nodeIndices             map[planning.Node]int64
	batchSize               uint64
	seriesMetadataBatchSize uint64
	sendPerNodeAnnotations  bool
	startTime               time.Time
	timeNow                 func() time.Time

	instantVectorSeriesDataBatches map[planning.Node]*instantVectorSeriesDataBatch

	originalExpression string
}

type instantVectorSeriesDataBatch struct {
	unsentSeries []types.InstantVectorSeriesData
	nodeIndex    int64
}

func (o *evaluationObserver) nodeToIndex(node planning.Node) (int64, error) {
	if idx, ok := o.nodeIndices[node]; ok {
		return idx, nil
	}

	return -1, fmt.Errorf("observer received data for unexpected node of type %[1]T: %[1]v", node)
}

func (o *evaluationObserver) SeriesMetadataEvaluated(ctx context.Context, evaluator *streamingpromql.Evaluator, node planning.Node, series []types.SeriesMetadata) error {
	defer types.SeriesMetadataSlicePool.Put(&series, evaluator.MemoryConsumptionTracker)

	nodeIndex, err := o.nodeToIndex(node)
	if err != nil {
		return err
	}

	batchSize := int(o.seriesMetadataBatchSize)
	if batchSize == 0 {
		// Frontend doesn't support batching metadata, so send everything in one batch.
		batchSize = len(series)
	}

	sentOne := false

	// Note the slightly unusual condition: we always send at least one message, even when there are no series.
	for startIdx := 0; startIdx < len(series) || (len(series) == 0 && !sentOne); startIdx += batchSize {
		endIdx := min(startIdx+batchSize, len(series))
		batch := series[startIdx:endIdx]
		protoSeries := querierpb.EncodeSeriesMetadataSlice(batch)

		if err := o.w.Write(ctx, querierpb.EvaluateQueryResponse{
			Message: &querierpb.EvaluateQueryResponse_SeriesMetadata{
				SeriesMetadata: &querierpb.EvaluateQueryResponseSeriesMetadata{
					NodeIndex:               nodeIndex,
					Series:                  protoSeries,
					TotalSeriesCountForNode: int64(len(series)),
				},
			},
		}); err != nil {
			return err
		}

		sentOne = true
	}

	return nil
}

func (o *evaluationObserver) InstantVectorSeriesDataEvaluated(ctx context.Context, evaluator *streamingpromql.Evaluator, node planning.Node, seriesIndex int, seriesCount int, seriesData types.InstantVectorSeriesData) error {
	if o.batchSize == 0 {
		return errZeroBatchSize
	}

	batch, ok := o.instantVectorSeriesDataBatches[node]
	if !ok {
		nodeIndex, err := o.nodeToIndex(node)
		if err != nil {
			return err
		}

		batch = &instantVectorSeriesDataBatch{
			unsentSeries: make([]types.InstantVectorSeriesData, 0, o.batchSize),
			nodeIndex:    nodeIndex,
		}

		o.instantVectorSeriesDataBatches[node] = batch
	}

	batch.unsentSeries = append(batch.unsentSeries, seriesData)
	isLastSeries := seriesIndex == seriesCount-1

	if len(batch.unsentSeries) < int(o.batchSize) && !isLastSeries {
		return nil
	}

	return o.sendInstantVectorSeriesDataBatch(ctx, evaluator, batch)
}

func (o *evaluationObserver) sendInstantVectorSeriesDataBatch(ctx context.Context, evaluator *streamingpromql.Evaluator, batch *instantVectorSeriesDataBatch) error {
	series := make([]querierpb.InstantVectorSeriesData, 0, len(batch.unsentSeries))

	for _, d := range batch.unsentSeries {
		// EncodeInstantVectorSeriesData does unsafe casts and does not copy the data from the slices, but this is OK as we're immediately
		// serializing the message and sending it before the deferred return to the pool occurs above.
		series = append(series, querierpb.EncodeInstantVectorSeriesData(d))
	}

	msg := querierpb.EvaluateQueryResponse{
		Message: &querierpb.EvaluateQueryResponse_InstantVectorSeriesData{
			InstantVectorSeriesData: &querierpb.EvaluateQueryResponseInstantVectorSeriesData{
				NodeIndex: batch.nodeIndex,
				Series:    series,
			},
		},
	}

	if err := o.w.Write(ctx, msg); err != nil {
		return err
	}

	for _, d := range batch.unsentSeries {
		types.PutInstantVectorSeriesData(d, evaluator.MemoryConsumptionTracker)
	}

	batch.unsentSeries = batch.unsentSeries[:0]
	return nil
}

func (o *evaluationObserver) RangeVectorStepSamplesEvaluated(ctx context.Context, evaluator *streamingpromql.Evaluator, node planning.Node, seriesIndex int, stepIndex int, stepData *types.RangeVectorStepData) error {
	// We do not need to return anything to the pool here: the ring buffers in stepData are reused for subsequent steps, or returned to the pool elsewhere if not needed.
	nodeIndex, err := o.nodeToIndex(node)
	if err != nil {
		return err
	}

	floatsHead, floatsTail := stepData.Floats.UnsafePoints()
	floats, cleanup, err := combineSlices(floatsHead, floatsTail, types.FPointSlicePool, evaluator.MemoryConsumptionTracker)
	if err != nil {
		return err
	}

	if cleanup != nil {
		defer cleanup()
	}

	histogramsHead, histogramsTail := stepData.Histograms.UnsafePoints()
	histograms, cleanup, err := combineSlices(histogramsHead, histogramsTail, types.HPointSlicePool, evaluator.MemoryConsumptionTracker)
	if err != nil {
		return err
	}

	if cleanup != nil {
		defer cleanup()
	}

	return o.w.Write(ctx, querierpb.EvaluateQueryResponse{
		Message: &querierpb.EvaluateQueryResponse_RangeVectorStepData{
			RangeVectorStepData: &querierpb.EvaluateQueryResponseRangeVectorStepData{
				NodeIndex:   nodeIndex,
				SeriesIndex: int64(seriesIndex),
				StepT:       stepData.StepT,
				RangeStart:  stepData.RangeStart,
				RangeEnd:    stepData.RangeEnd,

				// The methods below do unsafe casts and do not copy the data from the slices, but this is OK as we're immediately
				// serializing the message and sending it before returning (and therefore before anything else can modify the slices).
				Floats:     mimirpb.FromFPointsToFloatSamples(floats),
				Histograms: mimirpb.FromHPointsToHistograms(histograms),
			},
		},
	})
}

func combineSlices[T any](head, tail []T, pool *types.LimitingBucketedPool[[]T, T], memoryConsumptionTracker *limiter.MemoryConsumptionTracker) ([]T, func(), error) {
	if len(head) == 0 {
		return tail, nil, nil
	}

	if len(tail) == 0 {
		return head, nil, nil
	}

	// We can't mutate the head or tail slice, so create a new temporary slice with all points.
	combined, err := pool.Get(len(head)+len(tail), memoryConsumptionTracker)
	if err != nil {
		return nil, nil, err
	}

	combined = append(combined, head...)
	combined = append(combined, tail...)

	return combined, func() {
		pool.Put(&combined, memoryConsumptionTracker)
	}, nil
}

func (o *evaluationObserver) ScalarEvaluated(ctx context.Context, evaluator *streamingpromql.Evaluator, node planning.Node, data types.ScalarData) error {
	defer types.FPointSlicePool.Put(&data.Samples, evaluator.MemoryConsumptionTracker)

	nodeIndex, err := o.nodeToIndex(node)
	if err != nil {
		return err
	}

	return o.w.Write(ctx, querierpb.EvaluateQueryResponse{
		Message: &querierpb.EvaluateQueryResponse_ScalarValue{
			ScalarValue: &querierpb.EvaluateQueryResponseScalarValue{
				NodeIndex: nodeIndex,

				// The method below does an unsafe cast and does not copy the data from the slice, but this is OK as we're immediately
				// serializing the message and sending it before the deferred return to the pool occurs above.
				Values: mimirpb.FromFPointsToFloatSamples(data.Samples),
			},
		},
	})
}

func (o *evaluationObserver) StringEvaluated(ctx context.Context, evaluator *streamingpromql.Evaluator, node planning.Node, data string) error {
	nodeIndex, err := o.nodeToIndex(node)
	if err != nil {
		return err
	}

	return o.w.Write(ctx, querierpb.EvaluateQueryResponse{
		Message: &querierpb.EvaluateQueryResponse_StringValue{
			StringValue: &querierpb.EvaluateQueryResponseStringValue{
				NodeIndex: nodeIndex,
				Value:     data,
			},
		},
	})
}

func (o *evaluationObserver) EvaluationCompleted(ctx context.Context, evaluator *streamingpromql.Evaluator, nodeInfo map[planning.Node]streamingpromql.NodeCompletionInfo) error {
	for _, batch := range o.instantVectorSeriesDataBatches {
		if len(batch.unsentSeries) > 0 {
			// Send any outstanding data now.
			if err := o.sendInstantVectorSeriesDataBatch(ctx, evaluator, batch); err != nil {
				return err
			}
		}
	}

	// If the request came from a frontend that does not support per-node annotations, merge them into a single
	// set for backwards compatibility.
	var combinedAnnos annotations.Annotations

	encodedStats := make(map[int64]types.EncodedOperatorEvaluationStats, len(nodeInfo))
	encodedAnnotations := make(map[int64]querierpb.Annotations, len(nodeInfo))
	for node, s := range nodeInfo {
		nodeIndex, err := o.nodeToIndex(node)
		if err != nil {
			return err
		}

		encodedStats[nodeIndex] = s.Stats.Encode()

		if !o.sendPerNodeAnnotations {
			combinedAnnos = combinedAnnos.Merge(s.Annotations)
		} else if len(s.Annotations) > 0 {
			// Only bother populating the map if there are any annotations.
			encodedAnnotations[nodeIndex] = querierpb.EncodeAnnotations(s.Annotations, o.originalExpression)
		}
	}

	defer func() {
		// The EncodedOperatorEvaluationStats instances may share pooled memory with the original OperatorEvaluationStats
		// instances, so we can't close them until the message below is marshalled.
		for _, s := range nodeInfo {
			s.Stats.Close()
		}
	}()

	return o.w.Write(ctx, querierpb.EvaluateQueryResponse{
		Message: &querierpb.EvaluateQueryResponse_EvaluationCompleted{
			EvaluationCompleted: &querierpb.EvaluateQueryResponseEvaluationCompleted{
				Annotations:        querierpb.EncodeAnnotations(combinedAnnos, o.originalExpression),
				Stats:              o.populateStats(ctx, nodeInfo),
				PerNodeStats:       encodedStats,
				PerNodeAnnotations: encodedAnnotations,
			},
		},
	})
}

func (o *evaluationObserver) populateStats(ctx context.Context, nodeInfo map[planning.Node]streamingpromql.NodeCompletionInfo) querier_stats.Stats {
	querierStats := querier_stats.FromContext(ctx)
	if querierStats == nil {
		return querier_stats.Stats{}
	}

	querierStats.AddWallTime(o.timeNow().Sub(o.startTime))

	// Calculate the total number of samples processed, in case we're talking to an old query-frontend that doesn't read the per-node stats.
	// This can be removed once we're guaranteed to not be talking to old query-frontends (ie. all query-frontends have https://github.com/grafana/mimir/pull/15282).
	totalSamplesProcessed := int64(0)
	for _, info := range nodeInfo {
		totalSamplesProcessed += info.Stats.GetTotalSamplesProcessed()
	}

	querierStats.AddSamplesProcessed(uint64(totalSamplesProcessed))
	querierStats.AddRemoteResponseSeriesCount(o.w.responseStats.SeriesCount)
	querierStats.AddRemoteResponseSamplesCount(o.w.responseStats.SamplesCount)
	querierStats.AddRemoteResponseSeriesBytes(o.w.responseStats.SeriesBytes)
	querierStats.AddRemoteResponseSamplesBytes(o.w.responseStats.SamplesBytes)

	// Return a copy of the stats to avoid race conditions if anything is still modifying the
	// stats after we return them for serialization.
	return querierStats.Copy().Stats
}
