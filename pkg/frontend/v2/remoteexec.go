// SPDX-License-Identifier: AGPL-3.0-only

package v2

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/annotations"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/pool"
)

var errMultipleEagerLoadingNextCalls = errors.New("multiple pending calls to eagerLoadingResponseStream.Next()")
var errRequestAlreadySent = errors.New("can't call enqueueEvaluation() after the request was already sent")
var errRequestNotSent = errors.New("can't call getNextMessageForStream() before the request was sent")
var errUnexpectedEndOfStream = errors.New("expected EvaluateQueryResponse, got end of stream")

var _ remoteexec.GroupEvaluator = &RemoteExecutionGroupEvaluator{}

func RegisterRemoteExecutionMaterializers(engine *streamingpromql.Engine, frontend ProtobufFrontend, cfg Config) error {
	groupEvaluatorFactory := func(eagerLoad bool, queryParameters *planning.QueryParameters, logger log.Logger, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) remoteexec.GroupEvaluator {
		return NewRemoteExecutionGroupEvaluator(frontend, cfg, logger, eagerLoad, queryParameters, memoryConsumptionTracker)
	}

	if err := engine.RegisterNodeMaterializer(planning.NODE_TYPE_REMOTE_EXEC_GROUP, remoteexec.NewRemoteExecutionGroupMaterializer(groupEvaluatorFactory)); err != nil {
		return fmt.Errorf("unable to register remote execution group materializer: %w", err)
	}

	if err := engine.RegisterNodeMaterializer(planning.NODE_TYPE_REMOTE_EXEC_CONSUMER, remoteexec.NewRemoteExecutionConsumerMaterializer()); err != nil {
		return fmt.Errorf("unable to register remote execution consumer materializer: %w", err)
	}

	return nil
}

type ProtobufFrontend interface {
	DoProtobufRequest(ctx context.Context, req proto.Message, minT, maxT time.Time) (ResponseStream, error)
}

// A RemoteExecutionGroupEvaluator is responsible for evaluating a group of one or more query plan nodes.
//
// It receives the nodes to evaluate, prepares the request for the frontend to send to queriers, and buffers
// any received messages so they may be read by the corresponding remote execution operators in any order.
type RemoteExecutionGroupEvaluator struct {
	frontend                 ProtobufFrontend
	cfg                      Config
	logger                   log.Logger
	eagerLoad                bool
	queryParameters          *planning.QueryParameters
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker

	stream       ResponseStream
	nodeStreams  *remoteExecutionNodeStreamsCollection
	requestSent  bool
	perNodeStats map[int64]types.EncodedOperatorEvaluationStats

	// scopeMember is the registration of this group in the scope of its evaluation. It is nil when
	// the evaluation has no scope.
	scopeMember     *querymiddleware.RemoteExecutionEvaluationMember
	scopeRegistered bool

	// If this group is evaluated by a querier that does not support per-node annotations,
	// then it will send all annotations for all nodes in one annotations collection and combinedAnnotations will be populated.
	// Otherwise, combinedAnnotations will not be populated and any annotations for a node will be in perNodeAnnotations.
	combinedAnnotations annotations.Annotations
	perNodeAnnotations  map[int64]annotations.Annotations
}

type remoteExecutionNodeStreamState struct {
	node      planning.Node
	timeRange types.QueryTimeRange
	finished  bool
	buffer    *responseStreamBuffer

	// The following field is only populated once the request is sent:
	nodeIndex int64
}

// remoteExecutionNodeStreamIndex represents the index of a node stream in a group (ie. index into RemoteExecutionGroupEvaluator.nodeStreamState)
// We use a different type to make it harder to accidentally confuse it with a node index in the query plan.
type remoteExecutionNodeStreamIndex int

func NewRemoteExecutionGroupEvaluator(frontend ProtobufFrontend, cfg Config, logger log.Logger, eagerLoad bool, queryParameters *planning.QueryParameters, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *RemoteExecutionGroupEvaluator {
	return &RemoteExecutionGroupEvaluator{
		frontend:                 frontend,
		cfg:                      cfg,
		logger:                   logger,
		eagerLoad:                eagerLoad,
		queryParameters:          queryParameters,
		memoryConsumptionTracker: memoryConsumptionTracker,
		nodeStreams:              newRemoteExecutionNodeStreamsCollection(memoryConsumptionTracker),
	}
}

func (g *RemoteExecutionGroupEvaluator) enqueueEvaluation(ctx context.Context, node planning.Node, timeRange types.QueryTimeRange) (remoteExecutionNodeStreamIndex, error) {
	if g.requestSent {
		return -1, errRequestAlreadySent
	}

	if !g.scopeRegistered {
		if scope := querymiddleware.RemoteExecutionEvaluationScopeFromContext(ctx); scope != nil {
			member, err := scope.Register()
			if err != nil {
				return -1, err
			}
			g.scopeMember = member
		}
		g.scopeRegistered = true
	}

	return g.nodeStreams.addNodeStream(node, timeRange), nil
}

func (g *RemoteExecutionGroupEvaluator) CreateScalarExecution(ctx context.Context, node planning.Node, timeRange types.QueryTimeRange) (remoteexec.ScalarRemoteExecutionResponse, error) {
	streamIdx, err := g.enqueueEvaluation(ctx, node, timeRange)
	if err != nil {
		return nil, err
	}

	return newScalarExecutionResponse(g, streamIdx, g.memoryConsumptionTracker), nil
}

func (g *RemoteExecutionGroupEvaluator) CreateInstantVectorExecution(ctx context.Context, node planning.Node, timeRange types.QueryTimeRange) (remoteexec.InstantVectorRemoteExecutionResponse, error) {
	streamIdx, err := g.enqueueEvaluation(ctx, node, timeRange)
	if err != nil {
		return nil, err
	}

	return newInstantVectorExecutionResponse(g, streamIdx, g.memoryConsumptionTracker), nil
}

func (g *RemoteExecutionGroupEvaluator) CreateRangeVectorExecution(ctx context.Context, node planning.Node, timeRange types.QueryTimeRange) (remoteexec.RangeVectorRemoteExecutionResponse, error) {
	streamIdx, err := g.enqueueEvaluation(ctx, node, timeRange)
	if err != nil {
		return nil, err
	}

	return newRangeVectorExecutionResponse(g, streamIdx, g.memoryConsumptionTracker), nil
}

func (g *RemoteExecutionGroupEvaluator) sendRequest(ctx context.Context) (err error) {
	if g.requestSent {
		return nil
	}

	g.requestSent = true

	if g.scopeMember != nil {
		g.scopeMember.Seal()

		defer func() {
			// A group that does not send its request never receives a response, so it must not hold the latch open.
			if err != nil {
				g.reportStarted()
			}
		}()
	}

	if g.nodeStreams.allFinished() {
		// All nodes were closed already, nothing to do.
		g.reportStarted()
		return nil
	}

	nodes := make([]planning.Node, 0, len(g.nodeStreams.streams))
	version := planning.QueryPlanVersionZero
	for _, state := range g.nodeStreams.streams {
		nodes = append(nodes, state.node)
		nodeVersion, err := planning.MinimumRequiredPlanVersion(state.node, state.timeRange)
		if err != nil {
			return err
		}

		version = max(version, nodeVersion)
	}

	subsetPlan := &planning.QueryPlan{
		Parameters: g.queryParameters,
		Version:    version,
	}

	encodedPlan, nodeIndices, err := subsetPlan.ToEncodedPlan(planning.DefaultQueryPlanEncodingOptions(), nodes...)
	if err != nil {
		return err
	}

	req := &querierpb.EvaluateQueryRequest{
		Plan:                     *encodedPlan,
		Nodes:                    make([]querierpb.EvaluationNode, 0, len(nodeIndices)),
		BatchSize:                g.cfg.RemoteExecutionBatchSize,
		SeriesMetadataBatchSize:  g.cfg.RemoteExecutionSeriesMetadataBatchSize,
		EnablePerNodeAnnotations: true,
	}

	overallQueriedTimeRange := planning.NoDataQueried()
	g.nodeStreams.recordRequestNodeIndices(nodeIndices)

	for _, stream := range g.nodeStreams.streams {
		timeRange := stream.timeRange

		queriedTimeRange, err := stream.node.QueriedTimeRange(timeRange, g.cfg.LookBackDelta)
		if err != nil {
			return err
		}

		overallQueriedTimeRange = overallQueriedTimeRange.Union(queriedTimeRange)

		req.Nodes = append(req.Nodes, querierpb.EvaluationNode{NodeIndex: stream.nodeIndex, TimeRange: timeRange.Encode()})
	}

	stats := stats.FromContext(ctx)
	stats.AddRemoteExecutionRequests(1)

	requestContext := ctx
	if g.scopeMember != nil {
		requestContext = querymiddleware.ContextWithRemoteExecutionEvaluationMember(ctx, g.scopeMember)
	}

	g.stream, err = g.frontend.DoProtobufRequest(requestContext, req, overallQueriedTimeRange.MinT, overallQueriedTimeRange.MaxT)
	if err != nil {
		return err
	}

	if g.eagerLoad {
		var allStarted <-chan struct{}
		if g.cfg.RemoteExecutionStopEagerLoadingAfterStart && g.scopeMember != nil {
			allStarted = g.scopeMember.AllStarted()
		}

		g.stream = newEagerLoadingResponseStream(ctx, g.stream, g.memoryConsumptionTracker, allStarted)
	}

	return nil
}

// reportStarted records in the scope of the evaluation that this group has started, or that it never
// will. The query-frontend reports the start of a sent request, so the group reports only when it
// sends no request, or when none of its node streams remains open after it sent the request.
func (g *RemoteExecutionGroupEvaluator) reportStarted() {
	if g.scopeMember != nil {
		g.scopeMember.Started()
	}
}

type releaseMessageFunc func()

func (g *RemoteExecutionGroupEvaluator) getNextMessageForStream(ctx context.Context, nodeStreamIndex remoteExecutionNodeStreamIndex) (*querierpb.EvaluateQueryResponse, releaseMessageFunc, error) {
	if !g.requestSent {
		return nil, nil, errRequestNotSent
	}

	nodeStreamState := g.nodeStreams.streams[nodeStreamIndex]
	if nodeStreamState.finished {
		return nil, nil, fmt.Errorf("can't read next message for node stream at index %v, as it is already finished", nodeStreamState.nodeIndex)
	}

	if nodeStreamState.buffer.Any() {
		b := nodeStreamState.buffer.Pop()
		if b.err != nil {
			return nil, nil, b.err
		}

		resp := b.payload.GetEvaluateQueryResponse()
		if resp == nil {
			err := fmt.Errorf("expected EvaluateQueryResponse, got %T", b.payload.Data) // Create the error before we free the buffer below.
			b.payload.FreeBuffer()
			return nil, nil, err
		}

		return resp, b.payload.FreeBuffer, nil
	}

	for {
		payload, err := g.readNextMessage(ctx)
		if err != nil {
			return nil, nil, err
		}

		// We don't need to check for Error messages below, these are translated to Go errors in ProtobufResponseStream.
		resp := payload.GetEvaluateQueryResponse()
		if resp == nil {
			err := fmt.Errorf("expected EvaluateQueryResponse, got %T", payload.Data) // Create the error before we free the buffer below.
			payload.FreeBuffer()
			return nil, nil, err
		}

		respNodeState, err := g.getNodeStreamState(resp)
		if err != nil {
			payload.FreeBuffer()
			return nil, nil, err
		}

		if respNodeState == nodeStreamState {
			return resp, payload.FreeBuffer, nil
		}

		if respNodeState.finished {
			// Node stream is already finished, just free the message and continue to the next message in the stream.
			// Free the message now (rather than with a defer) given that we're in a loop and don't want to delay this
			// until the end of the loop.
			payload.FreeBuffer()
		} else {
			if err := respNodeState.buffer.Push(bufferedMessage{payload: payload}); err != nil {
				payload.FreeBuffer()
				return nil, nil, err
			}
		}
	}
}

func (g *RemoteExecutionGroupEvaluator) getNodeStreamState(resp *querierpb.EvaluateQueryResponse) (*remoteExecutionNodeStreamState, error) {
	var idx int64

	switch msg := resp.Message.(type) {
	case *querierpb.EvaluateQueryResponse_SeriesMetadata:
		idx = msg.SeriesMetadata.NodeIndex
	case *querierpb.EvaluateQueryResponse_StringValue:
		idx = msg.StringValue.NodeIndex
	case *querierpb.EvaluateQueryResponse_ScalarValue:
		idx = msg.ScalarValue.NodeIndex
	case *querierpb.EvaluateQueryResponse_InstantVectorSeriesData:
		idx = msg.InstantVectorSeriesData.NodeIndex
	case *querierpb.EvaluateQueryResponse_RangeVectorStepData:
		idx = msg.RangeVectorStepData.NodeIndex
	default:
		return nil, fmt.Errorf("getNodeStreamState: unexpected message type %T, this is a bug", msg)
	}

	if nodeState, ok := g.nodeStreams.nodeStreamForRequestNodeIndex(idx); ok {
		return nodeState, nil
	}

	return nil, fmt.Errorf("received message of type %T for node with index %v, expected nodes with indices %v", resp.Message, idx, g.nodeStreams.knownNodeIndices())
}

func (g *RemoteExecutionGroupEvaluator) readNextMessage(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	msg, err := g.stream.Next(ctx)
	if err != nil {
		return nil, translateReadError(err)
	}

	if msg == nil {
		return nil, errUnexpectedEndOfStream
	}

	return msg, nil
}

// translateReadError translates errors received from queriers so that they surface as the appropriate error to callers.
func translateReadError(err error) error {
	// A "not acceptable" error indicates that the querier received a query plan version it doesn't understand. This is a
	// bug or misconfiguration in the query-frontend rather than a problem with the request, so translate it to an internal
	// server error (HTTP 500) rather than propagating the "not acceptable" status (HTTP 406) back to the caller.
	var apiErr *apierror.APIError
	if errors.As(err, &apiErr) && apiErr.Type == apierror.TypeNotAcceptable {
		return apierror.New(apierror.TypeInternal, "querier rejected request as not acceptable: "+apiErr.Message)
	}

	return err
}

func (g *RemoteExecutionGroupEvaluator) finishedReadingStream(ctx context.Context, nodeStreamIndex remoteExecutionNodeStreamIndex) (stats.Stats, error) {
	nodeState := g.nodeStreams.streams[nodeStreamIndex]
	if nodeState.finished {
		return stats.Stats{}, fmt.Errorf("can't call FinishedReading for node stream index %v, as it is already finished", nodeState.nodeIndex)
	}

	g.markStreamAsFinished(nodeStreamIndex)
	if !g.nodeStreams.allFinished() {
		// We'll return the actual evaluation information when the last node calls FinishedReading().
		return stats.Stats{}, nil
	}

	defer g.onAllStreamsFinished()

	// Keep reading the stream until we get to an evaluation completed message, or reach the end of the stream.
	// If we reach the end of the stream, tryToReadEvaluationCompleted will return an error (because readNextMessage will return an error),
	// so we don't need to do anything special here to handle that case.
	for {
		ok, overallStats, err := g.tryToReadEvaluationCompleted(ctx)
		if err != nil {
			return stats.Stats{}, err
		}
		if ok {
			return overallStats, nil
		}
	}
}

func (g *RemoteExecutionGroupEvaluator) tryToReadEvaluationCompleted(ctx context.Context) (bool, stats.Stats, error) {
	msg, err := g.readNextMessage(ctx)
	if err != nil {
		return false, stats.Stats{}, err
	}
	defer msg.FreeBuffer()

	resp := msg.GetEvaluateQueryResponse()
	if resp == nil {
		return false, stats.Stats{}, fmt.Errorf("expected EvaluateQueryResponse, got %T", msg.Data)
	}

	completion := resp.GetEvaluationCompleted()
	if completion == nil {
		return false, stats.Stats{}, nil
	}

	combinedAnnotations, overallStats, perNodeStats, perNodeAnnotations := decodeEvaluationCompletedMessage(completion)
	g.combinedAnnotations = combinedAnnotations
	g.perNodeStats = perNodeStats
	g.perNodeAnnotations = perNodeAnnotations
	return true, overallStats, nil
}

func (g *RemoteExecutionGroupEvaluator) statsForStream(ctx context.Context, nodeStreamIndex remoteExecutionNodeStreamIndex) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	if !g.nodeStreams.allFinished() {
		return nil, nil, fmt.Errorf("attempted to get stats for node stream index %v, but one or more nodes are not finished", nodeStreamIndex)
	}

	nodeState := g.nodeStreams.streams[nodeStreamIndex]

	var annos annotations.Annotations
	if g.combinedAnnotations != nil {
		// If this group was evaluated by a querier that does not support per-node annotations, return all annotations for the group
		// to the first node that calls Finalize(), and then do not return them again for subsequent nodes.
		// combinedAnnotations and perNodeAnnotations will never both be set, so falling through to the else branch below for subsequent nodes is OK.
		if len(g.nodeStreams.streams) > 1 {
			level.Warn(g.logger).Log("msg", "RemoteExecutionGroupEvaluator received a combined set of annotations for a request with multiple nodes. This is expected during an upgrade from queriers without per-node annotation support, but a bug otherwise, and may lead to incorrect annotations being cached if this response is being cached.")
		}

		annos = g.combinedAnnotations
		g.combinedAnnotations = nil
	} else {
		annos = g.perNodeAnnotations[nodeState.nodeIndex]
	}

	if len(g.perNodeStats) == 0 {
		// We're talking to an old querier that doesn't support per-node evaluation stats. Log a warning and return an empty set of stats.
		level.Warn(g.logger).Log("msg", "RemoteExecutionGroupEvaluator expected node statistics, but none were present, so returning empty set of statistics. This is expected during an upgrade from queriers without stats support to those with stats support, but a bug otherwise.")
		stats, err := types.NewOperatorEvaluationStats(ctx, nodeState.timeRange, g.memoryConsumptionTracker, 0)
		if err != nil {
			return nil, nil, err
		}
		return stats, annos, nil
	}

	stats, ok := g.perNodeStats[nodeState.nodeIndex]
	if !ok {
		return nil, nil, fmt.Errorf("attempted to get stats for node %v, but the querier did not return any stats for that node", nodeState.nodeIndex)
	}

	decodedStats, err := stats.Decode(ctx, g.memoryConsumptionTracker)
	if err != nil {
		return nil, nil, err
	}
	return decodedStats, annos, nil
}

func (g *RemoteExecutionGroupEvaluator) closeStream(nodeStreamIndex remoteExecutionNodeStreamIndex) {
	g.markStreamAsFinished(nodeStreamIndex)

	if g.nodeStreams.allFinished() {
		g.onAllStreamsFinished()
	}
}

func (g *RemoteExecutionGroupEvaluator) markStreamAsFinished(nodeStreamIndex remoteExecutionNodeStreamIndex) {
	nodeState := g.nodeStreams.streams[nodeStreamIndex]
	if nodeState.finished {
		return
	}

	nodeState.finished = true
	nodeState.buffer.Close()
}

func (g *RemoteExecutionGroupEvaluator) onAllStreamsFinished() {
	// A group with no open node stream never reads a message, and the close of its stream releases
	// its querier, so it must not keep the other groups eagerly loading. Before the request is sent,
	// a later Create...Execution call can add a node stream, so sendRequest reports the start instead.
	if g.requestSent {
		g.reportStarted()
	}

	if g.stream != nil {
		g.stream.Close()
		g.stream = nil
	}
}

// remoteExecutionNodeStreamsCollection manages a set of nodes and their state in a single remote execution group.
//
// Note that there are two kinds of indices here:
//   - The stream indices reflect the order in which the Create...Execution methods, which call addNodeStream, are called (ie. the index into streams).
//   - The request node indices are a way to identify which node in the query plan was requested in the serialized (Protobuf) form of the
//     query plan (ie. the keys in requestNodeIndexToStreamState).
//
// For example, if the expression was sum(foo) + max(bar), and the group evaluates both the sum(foo) and the max(bar) nodes:
//
//   - When CreateInstantVectorExecution for sum(foo) is called, this would create a stream with index 0
//   - When CreateInstantVectorExecution for max(bar) is called, this would create a stream with index 1
//   - When sendRequest is called, the sum and max nodes and their children are serialized as Protobuf and ToEncodedPlan
//     returns the indices of the sum and max nodes in that encoded form. These are the values used by the querier to identify
//     which node the results are for when sending results back to the query-frontend.
type remoteExecutionNodeStreamsCollection struct {
	streams                       []*remoteExecutionNodeStreamState
	requestNodeIndexToStreamState map[int64]*remoteExecutionNodeStreamState
	memoryConsumptionTracker      *limiter.MemoryConsumptionTracker
}

func newRemoteExecutionNodeStreamsCollection(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *remoteExecutionNodeStreamsCollection {
	return &remoteExecutionNodeStreamsCollection{
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

func (s *remoteExecutionNodeStreamsCollection) addNodeStream(node planning.Node, timeRange types.QueryTimeRange) remoteExecutionNodeStreamIndex {
	idx := remoteExecutionNodeStreamIndex(len(s.streams))

	s.streams = append(s.streams, &remoteExecutionNodeStreamState{
		node:      node,
		timeRange: timeRange,
		buffer:    newResponseStreamBuffer(s.memoryConsumptionTracker),
	})

	return idx
}

func (s *remoteExecutionNodeStreamsCollection) recordRequestNodeIndices(nodeIndices []int64) {
	s.requestNodeIndexToStreamState = make(map[int64]*remoteExecutionNodeStreamState, len(s.streams))

	for streamIdx, nodeIdx := range nodeIndices {
		state := s.streams[streamIdx]
		state.nodeIndex = nodeIdx
		s.requestNodeIndexToStreamState[nodeIdx] = state
	}
}

func (s *remoteExecutionNodeStreamsCollection) nodeStreamForRequestNodeIndex(nodeIndex int64) (*remoteExecutionNodeStreamState, bool) {
	stream, ok := s.requestNodeIndexToStreamState[nodeIndex]

	return stream, ok
}

func (s *remoteExecutionNodeStreamsCollection) knownNodeIndices() []int64 {
	return slices.Collect(maps.Keys(s.requestNodeIndexToStreamState))
}

func (s *remoteExecutionNodeStreamsCollection) allFinished() bool {
	for _, state := range s.streams {
		if !state.finished {
			return false
		}
	}

	return true
}

type ResponseStream interface {
	// Next returns the next message in the stream, or an error if the stream has ended or failed.
	Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error)
	// Close closes the stream.
	Close()
}

type scalarExecutionResponse struct {
	group                    *RemoteExecutionGroupEvaluator
	nodeStreamIndex          remoteExecutionNodeStreamIndex
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	closed                   bool
}

func newScalarExecutionResponse(group *RemoteExecutionGroupEvaluator, nodeStreamIndex remoteExecutionNodeStreamIndex, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *scalarExecutionResponse {
	return &scalarExecutionResponse{
		group:                    group,
		nodeStreamIndex:          nodeStreamIndex,
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

func (r *scalarExecutionResponse) Start(ctx context.Context) error {
	return r.group.sendRequest(ctx)
}

func (r *scalarExecutionResponse) GetValues(ctx context.Context) (types.ScalarData, error) {
	resp, releaseMessage, err := r.group.getNextMessageForStream(ctx, r.nodeStreamIndex)
	if err != nil {
		return types.ScalarData{}, err
	}

	defer releaseMessage()

	scalar := resp.GetScalarValue()
	if scalar == nil {
		return types.ScalarData{}, fmt.Errorf("expected ScalarValue, got %T", resp.Message)
	}

	v := types.ScalarData{
		Samples: mimirpb.FromFloatSamplesToFPoints(scalar.Values),
	}

	if err := accountForFPointMemoryConsumption(v.Samples, r.memoryConsumptionTracker); err != nil {
		return types.ScalarData{}, err
	}

	if v.Samples, err = types.EnsureFPointSliceCapacityIsPowerOfTwo(v.Samples, r.memoryConsumptionTracker); err != nil {
		return types.ScalarData{}, err
	}

	return v, nil
}

func (r *scalarExecutionResponse) FinishedReading(ctx context.Context) (stats.Stats, error) {
	return r.group.finishedReadingStream(ctx, r.nodeStreamIndex)
}

func (r *scalarExecutionResponse) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return r.group.statsForStream(ctx, r.nodeStreamIndex)
}

func (r *scalarExecutionResponse) Close() {
	if r.closed {
		return
	}

	r.group.closeStream(r.nodeStreamIndex)
	r.closed = true
}

type instantVectorExecutionResponse struct {
	group                    *RemoteExecutionGroupEvaluator
	nodeStreamIndex          remoteExecutionNodeStreamIndex
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	currentBatch             []querierpb.InstantVectorSeriesData
	closed                   bool
}

func newInstantVectorExecutionResponse(group *RemoteExecutionGroupEvaluator, nodeStreamIndex remoteExecutionNodeStreamIndex, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *instantVectorExecutionResponse {
	return &instantVectorExecutionResponse{
		group:                    group,
		nodeStreamIndex:          nodeStreamIndex,
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

func (r *instantVectorExecutionResponse) Start(ctx context.Context) error {
	return r.group.sendRequest(ctx)
}

func (r *instantVectorExecutionResponse) GetSeriesMetadata(ctx context.Context) ([]types.SeriesMetadata, error) {
	return readSeriesMetadata(ctx, r.group, r.nodeStreamIndex, r.memoryConsumptionTracker)
}

func (r *instantVectorExecutionResponse) GetNextSeries(ctx context.Context) (types.InstantVectorSeriesData, error) {
	if len(r.currentBatch) == 0 {
		resp, releaseMessage, err := r.group.getNextMessageForStream(ctx, r.nodeStreamIndex)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}

		defer releaseMessage()

		data := resp.GetInstantVectorSeriesData()
		if data == nil {
			return types.InstantVectorSeriesData{}, fmt.Errorf("expected InstantVectorSeriesData, got %T", resp.Message)
		}

		r.currentBatch = data.Series

		for _, series := range r.currentBatch {
			// This isn't as expensive as it looks: FromFloatSamplesToFPoints and FromHistogramsToHPoints directly cast the slices,
			// they don't create new slices.
			if err := accountForFPointMemoryConsumption(mimirpb.FromFloatSamplesToFPoints(series.Floats), r.memoryConsumptionTracker); err != nil {
				return types.InstantVectorSeriesData{}, err
			}

			if err := accountForHPointMemoryConsumption(mimirpb.FromHistogramsToHPoints(series.Histograms), r.memoryConsumptionTracker); err != nil {
				return types.InstantVectorSeriesData{}, err
			}
		}
	}

	series := r.currentBatch[0]
	r.currentBatch = r.currentBatch[1:]
	mqeData := querierpb.DecodeInstantVectorSeriesData(series)

	var err error

	if mqeData.Floats, err = types.EnsureFPointSliceCapacityIsPowerOfTwo(mqeData.Floats, r.memoryConsumptionTracker); err != nil {
		return types.InstantVectorSeriesData{}, err
	}

	if mqeData.Histograms, err = types.EnsureHPointSliceCapacityIsPowerOfTwo(mqeData.Histograms, r.memoryConsumptionTracker); err != nil {
		return types.InstantVectorSeriesData{}, err
	}

	return mqeData, nil
}

func (r *instantVectorExecutionResponse) FinishedReading(ctx context.Context) (stats.Stats, error) {
	return r.group.finishedReadingStream(ctx, r.nodeStreamIndex)
}

func (r *instantVectorExecutionResponse) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return r.group.statsForStream(ctx, r.nodeStreamIndex)
}

func (r *instantVectorExecutionResponse) Close() {
	if r.closed {
		return
	}

	r.group.closeStream(r.nodeStreamIndex)
	r.currentBatch = nil
	r.closed = true
}

type rangeVectorExecutionResponse struct {
	group                    *RemoteExecutionGroupEvaluator
	nodeStreamIndex          remoteExecutionNodeStreamIndex
	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
	currentSeriesIndex       int64
	floats                   *types.FPointRingBuffer
	histograms               *types.HPointRingBuffer
	stepData                 *types.RangeVectorStepData
	closed                   bool
}

func newRangeVectorExecutionResponse(group *RemoteExecutionGroupEvaluator, nodeStreamIndex remoteExecutionNodeStreamIndex, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *rangeVectorExecutionResponse {
	return &rangeVectorExecutionResponse{
		group:                    group,
		nodeStreamIndex:          nodeStreamIndex,
		memoryConsumptionTracker: memoryConsumptionTracker,
		currentSeriesIndex:       -1,
		floats:                   types.NewFPointRingBuffer(memoryConsumptionTracker),
		histograms:               types.NewHPointRingBuffer(memoryConsumptionTracker),
		stepData:                 &types.RangeVectorStepData{},
	}
}

func (r *rangeVectorExecutionResponse) Start(ctx context.Context) error {
	return r.group.sendRequest(ctx)
}

func (r *rangeVectorExecutionResponse) GetSeriesMetadata(ctx context.Context) ([]types.SeriesMetadata, error) {
	return readSeriesMetadata(ctx, r.group, r.nodeStreamIndex, r.memoryConsumptionTracker)
}

func (r *rangeVectorExecutionResponse) AdvanceToNextSeries(ctx context.Context) error {
	r.currentSeriesIndex++
	return nil
}

func (r *rangeVectorExecutionResponse) GetNextStepSamples(ctx context.Context) (*types.RangeVectorStepData, error) {
	r.floats.Release()
	r.histograms.Release()

	resp, releaseMessage, err := r.group.getNextMessageForStream(ctx, r.nodeStreamIndex)
	if err != nil {
		return nil, err
	}

	defer releaseMessage()

	data := resp.GetRangeVectorStepData()
	if data == nil {
		return nil, fmt.Errorf("expected RangeVectorStepData, got %T", resp.Message)
	}

	if data.SeriesIndex != r.currentSeriesIndex {
		return nil, fmt.Errorf("expected data for series index %v, but got data for series index %v", r.currentSeriesIndex, data.SeriesIndex)
	}

	fPoints := mimirpb.FromFloatSamplesToFPoints(data.Floats)
	hPoints := mimirpb.FromHistogramsToHPoints(data.Histograms)

	if err := accountForFPointMemoryConsumption(fPoints, r.memoryConsumptionTracker); err != nil {
		return nil, err
	}

	if err := accountForHPointMemoryConsumption(hPoints, r.memoryConsumptionTracker); err != nil {
		return nil, err
	}

	if fPoints, err = types.EnsureFPointSliceCapacityIsPowerOfTwo(fPoints, r.memoryConsumptionTracker); err != nil {
		return nil, err
	}

	if hPoints, err = types.EnsureHPointSliceCapacityIsPowerOfTwo(hPoints, r.memoryConsumptionTracker); err != nil {
		return nil, err
	}

	if err := r.floats.Use(fPoints); err != nil {
		return nil, err
	}

	if err := r.histograms.Use(hPoints); err != nil {
		return nil, err
	}

	r.stepData.StepT = data.StepT
	r.stepData.RangeStart = data.RangeStart
	r.stepData.RangeEnd = data.RangeEnd
	r.stepData.Floats = r.floats.ViewUntilSearchingBackwards(data.RangeEnd, r.stepData.Floats)
	r.stepData.Histograms = r.histograms.ViewUntilSearchingBackwards(data.RangeEnd, r.stepData.Histograms)

	return r.stepData, nil
}

func (r *rangeVectorExecutionResponse) FinishedReading(ctx context.Context) (stats.Stats, error) {
	return r.group.finishedReadingStream(ctx, r.nodeStreamIndex)
}

func (r *rangeVectorExecutionResponse) Finalize(ctx context.Context) (*types.OperatorEvaluationStats, annotations.Annotations, error) {
	return r.group.statsForStream(ctx, r.nodeStreamIndex)
}

func (r *rangeVectorExecutionResponse) Close() {
	if r.closed {
		return
	}

	r.group.closeStream(r.nodeStreamIndex)
	r.floats.Close()
	r.histograms.Close()
	r.closed = true
}

func readSeriesMetadata(ctx context.Context, group *RemoteExecutionGroupEvaluator, nodeStreamIndex remoteExecutionNodeStreamIndex, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) ([]types.SeriesMetadata, error) {
	var combinedMetadata []types.SeriesMetadata

	readOne := func() (int64, error) {
		resp, releaseMessage, err := group.getNextMessageForStream(ctx, nodeStreamIndex)
		if err != nil {
			return -1, err
		}

		// The labels in the message contain references to the underlying buffer, so we can't release it immediately.
		// The value returned by FromLabelAdaptersToLabels does not retain a reference to the underlying buffer,
		// so we can release the buffer once that method returns.
		msg := resp.GetSeriesMetadata()
		defer releaseMessage()

		if msg == nil {
			return -1, fmt.Errorf("expected SeriesMetadata, got %T", resp.Message)
		}

		if combinedMetadata == nil {
			// First message, allocate the slice now.
			combinedMetadata, err = types.SeriesMetadataSlicePool.Get(max(len(msg.Series), int(msg.TotalSeriesCountForNode)), memoryConsumptionTracker)
			if err != nil {
				return -1, err
			}
		} else if len(combinedMetadata)+len(msg.Series) > cap(combinedMetadata) {
			return -1, fmt.Errorf("expected %d series metadata, but got at least %d", cap(combinedMetadata), len(combinedMetadata)+len(msg.Series))
		}

		for _, s := range msg.Series {
			combinedMetadata, err = types.AppendSeriesMetadata(memoryConsumptionTracker, combinedMetadata, querierpb.DecodeSeriesMetadata(s))
			if err != nil {
				return -1, err
			}
		}

		return msg.TotalSeriesCountForNode, nil
	}

	for {
		if totalSeriesCount, err := readOne(); err != nil {
			return nil, err
		} else if int64(len(combinedMetadata)) >= totalSeriesCount {
			// Either the querier doesn't support batching (TotalSeriesCountForNode == 0) and so there's only one message,
			// or we've received the last message.
			// We're done.
			return combinedMetadata, nil
		}
	}
}

func decodeEvaluationCompletedMessage(msg *querierpb.EvaluateQueryResponseEvaluationCompleted) (annotations.Annotations, stats.Stats, map[int64]types.EncodedOperatorEvaluationStats, map[int64]annotations.Annotations) {
	combinedAnnotations := msg.Annotations.Decode()
	perNodeAnnotations := make(map[int64]annotations.Annotations, len(msg.PerNodeAnnotations))
	for nodeIdx, a := range msg.PerNodeAnnotations {
		perNodeAnnotations[nodeIdx] = a.Decode()
	}

	return combinedAnnotations, msg.Stats, msg.PerNodeStats, perNodeAnnotations
}

func accountForFPointMemoryConsumption(points []promql.FPoint, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) error {
	if err := memoryConsumptionTracker.IncreaseMemoryConsumption(uint64(cap(points))*types.FPointSize, limiter.FPointSlices); err != nil {
		return err
	}

	return nil
}

func accountForHPointMemoryConsumption(points []promql.HPoint, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) error {
	if err := memoryConsumptionTracker.IncreaseMemoryConsumption(uint64(cap(points))*types.HPointSize, limiter.HPointSlices); err != nil {
		return err
	}

	return nil
}

type eagerLoadingResponseStream struct {
	inner       ResponseStream
	bufferedErr error

	// allStarted is closed when every group of the evaluation has started. It is nil when the stream
	// buffers the whole response.
	allStarted <-chan struct{}

	mtx              *sync.Mutex
	buffer           *responseStreamBuffer
	newDataAvailable chan struct{}

	// bufferingStopped is true when the buffering goroutine makes no more calls to inner.Next,
	// because every group of the evaluation has started. Next then reads from inner once the buffer
	// is empty.
	bufferingStopped bool

	// readingInner is true while Next reads from inner, so that a concurrent Next call fails.
	readingInner bool
}

func newEagerLoadingResponseStream(ctx context.Context, inner ResponseStream, memoryConsumptionTracker *limiter.MemoryConsumptionTracker, allStarted <-chan struct{}) *eagerLoadingResponseStream {
	stream := &eagerLoadingResponseStream{
		inner:      inner,
		allStarted: allStarted,
		mtx:        &sync.Mutex{},
		buffer:     newResponseStreamBuffer(memoryConsumptionTracker),
	}

	go stream.startBuffering(ctx)

	return stream
}

func (e *eagerLoadingResponseStream) startBuffering(ctx context.Context) {
	for {
		if !e.bufferOne(ctx) {
			return
		}

		// Check allStarted only between calls to inner.Next, so that Next never calls inner.Next
		// while this goroutine does: two readers of inner could receive its messages out of order.
		// A call to inner.Next that waits when every group starts still buffers its message.
		select {
		case <-e.allStarted:
			e.stopBuffering()
			return
		default:
		}
	}
}

// stopBuffering must only be called by the buffering goroutine, just before it exits.
func (e *eagerLoadingResponseStream) stopBuffering() {
	e.mtx.Lock()
	defer e.mtx.Unlock()

	e.bufferingStopped = true
	e.notifyNewDataAvailable()
}

func (e *eagerLoadingResponseStream) bufferOne(ctx context.Context) bool {
	msg, err := e.inner.Next(ctx)

	e.mtx.Lock()
	defer e.mtx.Unlock()
	defer e.notifyNewDataAvailable()

	if e.buffer == nil {
		// The stream has been closed, don't buffer any more data.
		return false
	}

	if err := e.buffer.Push(bufferedMessage{msg, err}); err != nil {
		if msg != nil {
			msg.FreeBuffer()
		}

		_ = e.buffer.Push(bufferedMessage{nil, err}) // nolint:errcheck // Push will always return nil if the payload is nil.
		return false
	}

	return err == nil
}

// notifyNewDataAvailable unblocks a pending Next() call.
// It must only be called with e.mtx locked.
func (e *eagerLoadingResponseStream) notifyNewDataAvailable() {
	if e.newDataAvailable == nil {
		return
	}

	close(e.newDataAvailable)
	e.newDataAvailable = nil
}

// Next must not be called concurrently. Only the goroutine that calls Next reads and writes
// bufferedErr.
func (e *eagerLoadingResponseStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	if e.bufferedErr != nil {
		return nil, e.bufferedErr
	}

	for {
		msg, newDataAvailable, readInner, err := e.takeBuffered()

		switch {
		case err != nil:
			return nil, err
		case readInner:
			return e.readInner(ctx)
		case newDataAvailable != nil:
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-newDataAvailable:
				// The buffering goroutine buffered a message, stopped or saw the close of the stream.
				continue
			}
		default:
			if msg.err != nil {
				e.bufferedErr = msg.err
			}

			return msg.payload, msg.err
		}
	}
}

// takeBuffered returns the next buffered message, if there is one. Otherwise, it returns readInner
// true when Next must read from inner, or a channel that is closed when there is new data.
func (e *eagerLoadingResponseStream) takeBuffered() (msg bufferedMessage, newDataAvailable chan struct{}, readInner bool, err error) {
	e.mtx.Lock()
	defer e.mtx.Unlock()

	switch {
	case e.newDataAvailable != nil || e.readingInner:
		return bufferedMessage{}, nil, false, errMultipleEagerLoadingNextCalls
	case e.buffer == nil:
		return bufferedMessage{}, nil, false, errStreamClosed
	case e.buffer.Any():
		return e.buffer.Pop(), nil, false, nil
	case e.bufferingStopped:
		e.readingInner = true
		return bufferedMessage{}, nil, true, nil
	default:
		// Next waits on the returned channel, because notifyNewDataAvailable clears e.newDataAvailable.
		e.newDataAvailable = make(chan struct{})
		return bufferedMessage{}, e.newDataAvailable, false, nil
	}
}

// readInner must only be called when takeBuffered returns readInner true.
func (e *eagerLoadingResponseStream) readInner(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	msg, err := e.inner.Next(ctx)

	e.mtx.Lock()
	e.readingInner = false
	e.mtx.Unlock()

	// A cancellation of ctx does not fail later calls: a later call with a live ctx reads from inner again.
	// inner does not return a terminal error again, so Next keeps every other error.
	cancelled := ctx.Err() != nil && errors.Is(err, context.Cause(ctx))
	if err != nil && !cancelled {
		e.bufferedErr = err
	}

	return msg, err
}

func (e *eagerLoadingResponseStream) Close() {
	e.inner.Close() // This is expected to release any pending Next() call in startBuffering(), so we don't need to do anything to terminate it here.

	e.mtx.Lock()
	defer e.mtx.Unlock()

	if e.buffer == nil {
		// Already closed, nothing more to do.
		return
	}

	e.buffer.Close()
	e.buffer = nil
}

type responseStreamBuffer struct {
	msgs       []bufferedMessage
	startIndex int
	length     int

	memoryConsumptionTracker *limiter.MemoryConsumptionTracker
}

type bufferedMessage struct {
	payload *frontendv2pb.QueryResultStreamRequest
	err     error
}

func newResponseStreamBuffer(memoryConsumptionTracker *limiter.MemoryConsumptionTracker) *responseStreamBuffer {
	return &responseStreamBuffer{
		memoryConsumptionTracker: memoryConsumptionTracker,
	}
}

// Push appends a message to this buffer.
// Push will always return nil if msg.payload is nil.
// Push will increase the memory consumption estimate for this query based on the size of msg.payload, if it is not nil.
func (b *responseStreamBuffer) Push(msg bufferedMessage) error {
	if msg.payload != nil {
		if err := b.memoryConsumptionTracker.IncreaseMemoryConsumption(uint64(msg.payload.Size()), limiter.BufferedQuerierResponses); err != nil {
			return err
		}
	}

	if b.length == cap(b.msgs) {
		newCap := max(cap(b.msgs)*2, 1)
		newMsgs := responseMessageSlicePool.Get(newCap)
		newMsgs = newMsgs[:newCap]
		headSize := cap(b.msgs) - b.startIndex
		copy(newMsgs[0:headSize], b.msgs[b.startIndex:])
		copy(newMsgs[headSize:newCap], b.msgs[0:b.startIndex])

		clear(b.msgs)
		responseMessageSlicePool.Put(b.msgs)
		b.msgs = newMsgs
		b.startIndex = 0
	}

	newIndex := (b.startIndex + b.length) % len(b.msgs)
	b.msgs[newIndex] = msg
	b.length++

	return nil
}

// Pop removes the earliest message from this buffer.
// Pop will decrease the memory consumption estimate for this query based on the size of msg.payload, if it is not nil.
func (b *responseStreamBuffer) Pop() bufferedMessage {
	msg := b.msgs[b.startIndex]
	b.msgs[b.startIndex] = bufferedMessage{} // Release the message, because a later Push may never overwrite this slot.
	b.length--

	if b.length == 0 {
		b.startIndex = 0
	} else {
		b.startIndex = (b.startIndex + 1) % len(b.msgs)
	}

	if msg.payload != nil {
		b.memoryConsumptionTracker.DecreaseMemoryConsumption(uint64(msg.payload.Size()), limiter.BufferedQuerierResponses)
	}

	return msg
}

func (b *responseStreamBuffer) Any() bool {
	return b.length > 0
}

func (b *responseStreamBuffer) Close() {
	for b.Any() {
		msg := b.Pop()

		if msg.payload != nil {
			msg.payload.FreeBuffer()
		}
	}

	clear(b.msgs)
	responseMessageSlicePool.Put(b.msgs)
	b.msgs = nil
}

// Why types.MaxExpectedSeriesPerResult as the slice size limit?
// The vast majority of these slices will be used for instant vector results, which
// will have 2 + num_series messages in the worst case. So we use our estimate of the
// maximum number of series per result to limit the size of slices in the pool.
var responseMessageSlicePool = pool.NewBucketedPool(types.MaxExpectedSeriesPerResult, func(size int) []bufferedMessage {
	return make([]bufferedMessage, 0, size)
})
