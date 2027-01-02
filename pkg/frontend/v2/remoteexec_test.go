// SPDX-License-Identifier: AGPL-3.0-only

package v2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	prototypes "github.com/gogo/protobuf/types"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	frontendsubqueryspinoff "github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff"
	"github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/scheduler/schedulerpb"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
	"github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
	"github.com/grafana/mimir/pkg/util/test"
)

func TestScalarExecutionResponse(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newScalarValue(
					mimirpb.FloatSample{TimestampMs: 1000, Value: 1.01},
					mimirpb.FloatSample{TimestampMs: 2000, Value: 2.01},
					mimirpb.FloatSample{TimestampMs: 3000, Value: 3.01},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	d, err := response.GetValues(ctx)
	require.NoError(t, err)

	expected := types.ScalarData{
		Samples: []promql.FPoint{
			{T: 1000, F: 1.01},
			{T: 2000, F: 2.01},
			{T: 3000, F: 3.01},
		},
	}
	require.Equal(t, expected, d)
	require.Equal(t, 4, cap(d.Samples), "should expand slice capacity to nearest power of two")

	require.NotZero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	types.FPointSlicePool.Put(&d.Samples, memoryConsumptionTracker)
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	response.Close()
	require.True(t, stream.closed.Load())
}

func TestInstantVectorExecutionResponse(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					false,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
			{
				msg: newInstantVectorSeriesData(0, generateFPoints(1000, 2, 0), generateHPoints(3000, 2, 0)),
			},
			{
				msg: newInstantVectorSeriesData(0, generateFPoints(1000, 2, 1), generateHPoints(3000, 2, 1)),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	data, err := response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData := types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 2, 0),
		Histograms: generateHPoints(3000, 2, 0),
	}
	require.Equal(t, expectedData, data)
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	data, err = response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData = types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 2, 1),
		Histograms: generateHPoints(3000, 2, 1),
	}
	require.Equal(t, expectedData, data)
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestInstantVectorExecutionResponse_Batching(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					false,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
			{
				msg: newBatchedInstantVectorSeriesData(
					querierpb.InstantVectorSeriesData{
						Floats:     mimirpb.FromFPointsToFloatSamples(generateFPoints(1000, 2, 0)),
						Histograms: mimirpb.FromHPointsToHistograms(generateHPoints(3000, 2, 0)),
					},
					querierpb.InstantVectorSeriesData{
						Floats:     mimirpb.FromFPointsToFloatSamples(generateFPoints(1000, 2, 1)),
						Histograms: mimirpb.FromHPointsToHistograms(generateHPoints(3000, 2, 1)),
					},
				),
			},
			{
				msg: newBatchedInstantVectorSeriesData(
					querierpb.InstantVectorSeriesData{
						Floats:     mimirpb.FromFPointsToFloatSamples(generateFPoints(1000, 2, 2)),
						Histograms: mimirpb.FromHPointsToHistograms(generateHPoints(3000, 2, 2)),
					},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	data, err := response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData := types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 2, 0),
		Histograms: generateHPoints(3000, 2, 0),
	}
	require.Equal(t, expectedData, data)
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	data, err = response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData = types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 2, 1),
		Histograms: generateHPoints(3000, 2, 1),
	}
	require.Equal(t, expectedData, data)
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	data, err = response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData = types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 2, 2),
		Histograms: generateHPoints(3000, 2, 2),
	}
	require.Equal(t, expectedData, data)
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestInstantVectorExecutionResponse_BatchedSeriesMetadata(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{msg: newSeriesMetadataBatch(0, false, 4, labels.FromStrings("series", "1"))},
			{msg: newSeriesMetadataBatch(0, false, 4, labels.FromStrings("series", "2"), labels.FromStrings("series", "3"))},
			{msg: newSeriesMetadataBatch(0, false, 4, labels.FromStrings("series", "4"))},
			{msg: newInstantVectorSeriesData(0, generateFPoints(1000, 1, 0), nil)},
			{msg: newInstantVectorSeriesData(0, generateFPoints(1000, 1, 1), nil)},
			{msg: newInstantVectorSeriesData(0, generateFPoints(1000, 1, 2), nil)},
			{msg: newInstantVectorSeriesData(0, generateFPoints(1000, 1, 3), nil)},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
		{Labels: labels.FromStrings("series", "3")},
		{Labels: labels.FromStrings("series", "4")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestRangeVectorExecutionResponse_BatchedSeriesMetadata(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{msg: newSeriesMetadataBatch(0, false, 2, labels.FromStrings("series", "1"))},
			{msg: newSeriesMetadataBatch(0, false, 2, labels.FromStrings("series", "2"))},
			{msg: newRangeVectorStepData(0, 0, -10_000, 0, generateFPoints(1000, 1, 0), nil)},
			{msg: newRangeVectorStepData(1, 0, -10_000, 0, generateFPoints(1000, 1, 1), nil)},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestInstantVectorExecutionResponse_DelayedNameRemoval(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					true,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1"), DropName: true},
		{Labels: labels.FromStrings("series", "2"), DropName: true},
	}
	require.Equal(t, expectedSeries, series)
	require.NotZero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestInstantVectorExecutionResponse_PointSliceLengthNotAPowerOfTwo(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newInstantVectorSeriesData(0, generateFPoints(1000, 3, 0), generateHPoints(4000, 9, 0)),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	data, err := response.GetNextSeries(ctx)
	require.NoError(t, err)

	expectedData := types.InstantVectorSeriesData{
		Floats:     generateFPoints(1000, 3, 0),
		Histograms: generateHPoints(4000, 9, 0),
	}
	require.Equal(t, expectedData, data)
	require.Equal(t, 4, cap(data.Floats), "should expand slice capacity to nearest power of two")
	require.Equal(t, 16, cap(data.Histograms), "should expand slice capacity to nearest power of two")
	types.PutInstantVectorSeriesData(data, memoryConsumptionTracker)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestRangeVectorExecutionResponse(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					false,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
			{
				msg: newRangeVectorStepData(
					0,
					1000,
					500,
					4000,
					generateFPoints(1000, 2, 0),
					generateHPoints(3000, 2, 0),
				),
			},
			{
				msg: newRangeVectorStepData(
					0,
					2000,
					1500,
					5000,
					generateFPoints(1000, 2, 1),
					generateHPoints(3000, 2, 1),
				),
			},
			{
				msg: newRangeVectorStepData(
					1,
					1000,
					500,
					4000,
					generateFPoints(1000, 2, 2),
					generateHPoints(3000, 2, 2),
				),
			},
			{
				msg: newRangeVectorStepData(
					1,
					2000,
					1500,
					5000,
					generateFPoints(1000, 2, 3),
					generateHPoints(3000, 2, 3),
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	require.NoError(t, response.AdvanceToNextSeries(ctx))
	data, err := response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1000), data.StepT)
	require.Equal(t, int64(500), data.RangeStart)
	require.Equal(t, int64(4000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 2, 0))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(3000, 2, 0))

	data, err = response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2000), data.StepT)
	require.Equal(t, int64(1500), data.RangeStart)
	require.Equal(t, int64(5000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 2, 1))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(3000, 2, 1))

	require.NoError(t, response.AdvanceToNextSeries(ctx))
	data, err = response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1000), data.StepT)
	require.Equal(t, int64(500), data.RangeStart)
	require.Equal(t, int64(4000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 2, 2))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(3000, 2, 2))

	data, err = response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2000), data.StepT)
	require.Equal(t, int64(1500), data.RangeStart)
	require.Equal(t, int64(5000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 2, 3))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(3000, 2, 3))

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestRangeVectorExecutionResponse_DelayedNameRemoval(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					true,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1"), DropName: true},
		{Labels: labels.FromStrings("series", "2"), DropName: true},
	}
	require.Equal(t, expectedSeries, series)
	require.NotZero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestRangeVectorExecutionResponse_ExpectedSeriesMismatch(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(
					0,
					false,
					labels.FromStrings("series", "1"),
					labels.FromStrings("series", "2"),
				),
			},
			{
				msg: newRangeVectorStepData(
					0,
					1000,
					500,
					4000,
					generateFPoints(1000, 2, 0),
					generateHPoints(3000, 2, 0),
				),
			},
			{
				msg: newRangeVectorStepData(
					0,
					2000,
					1500,
					5000,
					generateFPoints(1000, 2, 1),
					generateHPoints(3000, 2, 1),
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
		{Labels: labels.FromStrings("series", "2")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	require.NoError(t, response.AdvanceToNextSeries(ctx))
	data, err := response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1000), data.StepT)
	require.Equal(t, int64(500), data.RangeStart)
	require.Equal(t, int64(4000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 2, 0))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(3000, 2, 0))

	// Advance to the next series early. We should get an error when reading the next step.
	require.NoError(t, response.AdvanceToNextSeries(ctx))
	data, err = response.GetNextStepSamples(ctx)
	require.EqualError(t, err, "expected data for series index 1, but got data for series index 0")
	require.Nil(t, data)

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestRangeVectorExecutionResponse_PointSliceLengthNotAPowerOfTwo(t *testing.T) {
	ctx := context.Background()
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newRangeVectorStepData(
					0,
					1000,
					500,
					6000,
					generateFPoints(1000, 3, 0),
					generateHPoints(4000, 3, 0),
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	response, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	require.NoError(t, response.Start(ctx))
	series, err := response.GetSeriesMetadata(ctx)
	require.NoError(t, err)

	expectedSeries := []types.SeriesMetadata{
		{Labels: labels.FromStrings("series", "1")},
	}
	require.Equal(t, expectedSeries, series)
	types.SeriesMetadataSlicePool.Put(&series, memoryConsumptionTracker)

	require.NoError(t, response.AdvanceToNextSeries(ctx))
	data, err := response.GetNextStepSamples(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1000), data.StepT)
	require.Equal(t, int64(500), data.RangeStart)
	require.Equal(t, int64(6000), data.RangeEnd)
	requireEqualFPointRingBuffer(t, data.Floats, generateFPoints(1000, 3, 0))
	requireEqualHPointRingBuffer(t, data.Histograms, generateHPoints(4000, 3, 0))

	response.Close()
	require.True(t, stream.closed.Load())
	require.Zerof(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes(), "buffers should be released when closing response, have: %v", memoryConsumptionTracker.DescribeCurrentMemoryConsumption())
}

func TestExecutionResponses_FinishedReadingAndFinalize(t *testing.T) {
	timeRange := types.NewInstantQueryTimeRange(time.Now())

	responseCreators := map[string]func(t *testing.T, ctx context.Context, stream ResponseStream, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) remoteexec.RemoteExecutionResponse{
		"scalar": func(t *testing.T, ctx context.Context, stream ResponseStream, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) remoteexec.RemoteExecutionResponse {
			frontend := &mockFrontend{stream: stream}
			group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
			resp, err := group.CreateScalarExecution(ctx, createDummyNode(), timeRange)
			require.NoError(t, err)
			require.NoError(t, resp.Start(ctx))

			return resp
		},
		"instant vector": func(t *testing.T, ctx context.Context, stream ResponseStream, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) remoteexec.RemoteExecutionResponse {
			frontend := &mockFrontend{stream: stream}
			group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
			resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), timeRange)
			require.NoError(t, err)
			require.NoError(t, resp.Start(ctx))

			return resp
		},
		"range vector": func(t *testing.T, ctx context.Context, stream ResponseStream, memoryConsumptionTracker *limiter.MemoryConsumptionTracker) remoteexec.RemoteExecutionResponse {
			frontend := &mockFrontend{stream: stream}
			group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
			resp, err := group.CreateRangeVectorExecution(ctx, createDummyNode(), timeRange)
			require.NoError(t, err)
			require.NoError(t, resp.Start(ctx))

			return resp
		},
	}

	expectedError := apierror.New(apierror.TypeUnavailable, "something went wrong")
	expectedTotalSamples := uint64(1234)
	expectedWarnings := []string{"warning #1", "warning #2"}
	expectedInfos := []string{"info #1", "info #2"}
	expectedNodeStats := map[int64]types.EncodedOperatorEvaluationStats{
		0: {
			TimeRange: timeRange.Encode(),
			AllSeries: types.EncodedSubsetStats{
				SamplesProcessedPerStep:     []int64{123},
				SamplesReadIfSubsequentStep: []int64{123},
				SamplesReadIfFirstStep:      []int64{123},
			},
		},
	}

	runScenario := func(t *testing.T, expectSuccess bool, expectPerNodeStats bool, responses ...mockResponse) {
		for name, responseCreator := range responseCreators {
			t.Run(name, func(t *testing.T) {
				stream := &mockResponseStream{
					responses: responses,
				}

				ctx := context.Background()
				memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
				response := responseCreator(t, ctx, stream, memoryConsumptionTracker)

				overallStats, err := response.FinishedReading(ctx)
				if !expectSuccess {
					require.Equal(t, expectedError, err)
					return
				}

				require.NoError(t, err)
				require.Equal(t, expectedTotalSamples, overallStats.SamplesProcessed)

				expectedOperatorStats, err := types.NewOperatorEvaluationStats(ctx, timeRange, memoryConsumptionTracker, 0)
				require.NoError(t, err)

				// If the query-frontend is talking to a querier that sends per-node stats, we expect to receive them.
				// If the query-frontend is talking to a querier that is too old to send per-node stats, we expect to receive an empty set of stats for the node's time range.
				if expectPerNodeStats {
					require.NoError(t, expectedOperatorStats.TrackSampleForInstantVectorSelector(timeRange.StartT, 123, nil, 0))
				}

				operatorStats, annos, err := response.Finalize(ctx)
				require.NoError(t, err)
				require.Equal(t, expectedOperatorStats, operatorStats)

				warnings, infos := annos.AsStrings("", 0, 0)
				require.ElementsMatch(t, expectedWarnings, warnings)
				require.ElementsMatch(t, expectedInfos, infos)

				// TODO: test per-node annotations
			})
		}
	}

	t.Run("next message to read is an error", func(t *testing.T) {
		runScenario(t, false, false, mockResponse{err: expectedError})
	})

	t.Run("next message to read is EvaluationCompleted, and contains per-node stats", func(t *testing.T) {
		runScenario(t, true, true, mockResponse{msg: newEvaluationCompletedWithPerNodeStats(expectedTotalSamples, expectedWarnings, expectedInfos, expectedNodeStats)})
	})

	t.Run("next message to read is EvaluationCompleted, and does not contain per-node stats", func(t *testing.T) {
		runScenario(t, true, false, mockResponse{msg: newEvaluationCompleted(expectedTotalSamples, expectedWarnings, expectedInfos)})
	})

	t.Run("next message to read is not EvaluationCompleted, eventually stream returns EvaluationCompleted with per-node stats", func(t *testing.T) {
		runScenario(
			t,
			true,
			true,
			mockResponse{msg: newScalarValue(mimirpb.FloatSample{TimestampMs: 1000, Value: 2})},
			mockResponse{msg: newScalarValue(mimirpb.FloatSample{TimestampMs: 4000, Value: 2})},
			mockResponse{msg: newEvaluationCompletedWithPerNodeStats(expectedTotalSamples, expectedWarnings, expectedInfos, expectedNodeStats)},
		)
	})

	t.Run("next message to read is not EvaluationCompleted, eventually stream returns error", func(t *testing.T) {
		runScenario(
			t,
			false,
			false,
			mockResponse{msg: newScalarValue(mimirpb.FloatSample{TimestampMs: 1000, Value: 2})},
			mockResponse{msg: newScalarValue(mimirpb.FloatSample{TimestampMs: 4000, Value: 2})},
			mockResponse{err: expectedError},
		)
	})
}

func TestRemoteExecutionGroupEvaluator_TranslatesNotAcceptableErrorToInternal(t *testing.T) {
	testCases := map[string]func(ctx context.Context, resp remoteexec.ScalarRemoteExecutionResponse) error{
		"while reading messages": func(ctx context.Context, resp remoteexec.ScalarRemoteExecutionResponse) error {
			_, err := resp.GetValues(ctx)
			return err
		},
		"while finishing reading a stream": func(ctx context.Context, resp remoteexec.ScalarRemoteExecutionResponse) error {
			_, err := resp.FinishedReading(ctx)
			return err
		},
	}

	notAcceptableErr := apierror.New(apierror.TypeNotAcceptable, "query plan has version 123, but the maximum supported query plan version is 1")
	expectedError := apierror.New(apierror.TypeInternal, "querier rejected request as not acceptable: query plan has version 123, but the maximum supported query plan version is 1")

	for name, fn := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
			stream := &mockResponseStream{responses: []mockResponse{{err: notAcceptableErr}}}
			frontend := &mockFrontend{stream: stream}
			group := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)
			response, err := group.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
			require.NoError(t, err)
			require.NoError(t, response.Start(ctx))

			err = fn(ctx, response)
			require.Equal(t, expectedError, err)
		})
	}
}

type mockResponseStream struct {
	release   chan struct{}
	responses []mockResponse
	closed    atomic.Bool
}

func (m *mockResponseStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	if m.release != nil {
		<-m.release
	}

	if m.closed.Load() {
		return nil, errors.New("mock response stream is closed")
	}

	if len(m.responses) == 0 {
		return nil, errors.New("exhausted mock response stream")
	}

	resp := m.responses[0]
	m.responses = m.responses[1:]

	return resp.msg, resp.err
}

func (m *mockResponseStream) Close() {
	m.closed.Store(true)
}

type mockResponse struct {
	msg *frontendv2pb.QueryResultStreamRequest
	err error
}

func TestDecodeEvaluationCompletedMessage(t *testing.T) {
	msg := &querierpb.EvaluateQueryResponseEvaluationCompleted{
		Annotations: querierpb.Annotations{
			Warnings: []string{
				"warning: something isn't quite right",
				"warning: something else isn't quite right",
			},
			Infos: []string{
				"info: you should know about this",
				"info: you should know about this too",
			},
		},
		Stats: stats.Stats{
			SamplesProcessed: 1234,
		},
		PerNodeStats: map[int64]types.EncodedOperatorEvaluationStats{
			123: {
				AllSeries: types.EncodedSubsetStats{
					SamplesProcessedPerStep:     []int64{100},
					SamplesReadIfSubsequentStep: []int64{200},
					SamplesReadIfFirstStep:      []int64{300},
				},
			},
		},
	}

	annos, overallStats, perNodeStats, perNodeAnnotations := decodeEvaluationCompletedMessage(msg)
	require.Equal(t, msg.Stats, overallStats)
	require.Equal(t, msg.PerNodeStats, perNodeStats)

	// If these tests fail, then the errors we're adding to the set of annotations likely
	// don't wrap PromQLInfo / PromQLWarning correctly.
	warnings, infos := annos.AsStrings("", 0, 0)
	require.ElementsMatch(t, []string{"warning: something isn't quite right", "warning: something else isn't quite right"}, warnings)
	require.ElementsMatch(t, []string{"info: you should know about this", "info: you should know about this too"}, infos)

	require.Empty(t, perNodeAnnotations)
}

func newScalarValue(samples ...mimirpb.FloatSample) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_ScalarValue{
					ScalarValue: &querierpb.EvaluateQueryResponseScalarValue{
						Values: samples,
					},
				},
			},
		},
	}
}

func newSeriesMetadata(nodeIndex int64, dropName bool, series ...labels.Labels) *frontendv2pb.QueryResultStreamRequest {
	return newSeriesMetadataBatch(nodeIndex, dropName, 0, series...)
}

func newSeriesMetadataBatch(nodeIndex int64, dropName bool, totalSeriesCount int64, series ...labels.Labels) *frontendv2pb.QueryResultStreamRequest {
	protoSeries := make([]querierpb.SeriesMetadata, 0, len(series))
	for _, series := range series {
		protoSeries = append(protoSeries, querierpb.SeriesMetadata{
			Labels:   mimirpb.FromLabelsToLabelAdapters(series),
			DropName: dropName,
		})
	}

	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_SeriesMetadata{
					SeriesMetadata: &querierpb.EvaluateQueryResponseSeriesMetadata{
						NodeIndex:               nodeIndex,
						Series:                  protoSeries,
						TotalSeriesCountForNode: totalSeriesCount,
					},
				},
			},
		},
	}
}

func newInstantVectorSeriesData(nodeIndex int64, floats []promql.FPoint, histograms []promql.HPoint) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_InstantVectorSeriesData{
					InstantVectorSeriesData: &querierpb.EvaluateQueryResponseInstantVectorSeriesData{
						NodeIndex: nodeIndex,
						Series: []querierpb.InstantVectorSeriesData{
							{
								Floats:     mimirpb.FromFPointsToFloatSamples(floats),
								Histograms: mimirpb.FromHPointsToHistograms(histograms),
							},
						},
					},
				},
			},
		},
	}
}

func newBatchedInstantVectorSeriesData(series ...querierpb.InstantVectorSeriesData) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_InstantVectorSeriesData{
					InstantVectorSeriesData: &querierpb.EvaluateQueryResponseInstantVectorSeriesData{
						Series: series,
					},
				},
			},
		},
	}
}

func newRangeVectorStepData(seriesIndex int64, stepT int64, rangeStart int64, rangeEnd int64, floats []promql.FPoint, histograms []promql.HPoint) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_RangeVectorStepData{
					RangeVectorStepData: &querierpb.EvaluateQueryResponseRangeVectorStepData{
						SeriesIndex: seriesIndex,
						StepT:       stepT,
						RangeStart:  rangeStart,
						RangeEnd:    rangeEnd,
						Floats:      mimirpb.FromFPointsToFloatSamples(floats),
						Histograms:  mimirpb.FromHPointsToHistograms(histograms),
					},
				},
			},
		},
	}
}

func newEvaluationCompleted(totalSamples uint64, warnings []string, infos []string) *frontendv2pb.QueryResultStreamRequest {
	return newEvaluationCompletedWithPerNodeStats(totalSamples, warnings, infos, nil)
}

func newEvaluationCompletedWithPerNodeStats(totalSamples uint64, warnings []string, infos []string, perNodeStats map[int64]types.EncodedOperatorEvaluationStats) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_EvaluationCompleted{
					EvaluationCompleted: &querierpb.EvaluateQueryResponseEvaluationCompleted{
						Annotations: querierpb.Annotations{
							Warnings: warnings,
							Infos:    infos,
						},
						Stats: stats.Stats{
							SamplesProcessed: totalSamples,
						},
						PerNodeStats: perNodeStats,
					},
				},
			},
		},
	}
}

func newEvaluationCompletedWithPerNodeAnnotations(totalSamples uint64, perNodeAnnotations map[int64]querierpb.Annotations) *frontendv2pb.QueryResultStreamRequest {
	return &frontendv2pb.QueryResultStreamRequest{
		Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
			EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
				Message: &querierpb.EvaluateQueryResponse_EvaluationCompleted{
					EvaluationCompleted: &querierpb.EvaluateQueryResponseEvaluationCompleted{
						Stats: stats.Stats{
							SamplesProcessed: totalSamples,
						},
						PerNodeAnnotations: perNodeAnnotations,
					},
				},
			},
		},
	}
}

func generateFPoints(baseT int64, count int, offset float64) []promql.FPoint {
	points := make([]promql.FPoint, 0, count)
	for i := range count {
		points = append(points, promql.FPoint{
			T: baseT + (1000 * int64(i)),
			F: 1 + float64(i) + offset,
		})
	}

	return points
}

func generateHPoints(baseT int64, count int, offset float64) []promql.HPoint {
	points := make([]promql.HPoint, 0, count)
	for i := range count {
		points = append(points, promql.HPoint{
			T: baseT + (1000 * int64(i)),
			H: &histogram.FloatHistogram{Count: offset + float64(i)},
		})
	}

	return points
}

func requireEqualFPointRingBuffer(t *testing.T, buffer *types.FPointRingBufferView, expected []promql.FPoint) {
	require.Equal(t, len(expected), buffer.Count())

	for i := range expected {
		require.Equalf(t, buffer.PointAt(i), expected[i], "expected points at index %v to be equal", i)
	}
}

func requireEqualHPointRingBuffer(t *testing.T, buffer *types.HPointRingBufferView, expected []promql.HPoint) {
	require.Equal(t, len(expected), buffer.Count())

	for i := range expected {
		require.Equalf(t, buffer.PointAt(i), expected[i], "expected points at index %v to be equal", i)
	}
}

func TestRemoteExecutionGroupEvaluator_ReadingMessagesInReturnedOrder(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "2")),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	resp2, err := evaluator.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the data in order, confirm nothing is buffered.
	series, err := resp1.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "1")}), series)
	requireNoBufferedDataForAllNodes(t, evaluator)

	data, err := resp1.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData := types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	returnedStats, err := resp1.FinishedReading(ctx)
	require.NoError(t, err)
	require.Equal(t, stats.Stats{}, returnedStats, "should not return statistics for first node, these should be returned when the second node calls FinishedReading")
	requireNoBufferedDataForAllNodes(t, evaluator)

	_, err = resp1.GetNextSeries(ctx)
	require.EqualError(t, err, "can't read next message for node stream at index 0, as it is already finished")

	series, err = resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "2")}), series)
	requireNoBufferedDataForAllNodes(t, evaluator)

	data, err = resp2.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData = types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	returnedStats, err = resp2.FinishedReading(ctx)
	require.NoError(t, err)
	expectedStats := stats.Stats{SamplesProcessed: 1234}
	require.Equal(t, expectedStats, returnedStats)
	requireNoBufferedDataForAllNodes(t, evaluator)

	_, annos, err := resp1.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos := annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation"))
	require.Equal(t, expectedAnnos, annos)

	_, annos, err = resp2.Finalize(ctx)
	require.NoError(t, err)
	require.Empty(t, annos, "should not return annotations for second node, these should be returned when the first node calls Finalize")

	_, err = resp2.GetNextSeries(ctx)
	require.EqualError(t, err, "can't read next message for node stream at index 1, as it is already finished")

	require.True(t, stream.closed.Load(), "stream should be closed after calling FinishedReading on last node")
}

func TestRemoteExecutionGroupEvaluator_ReadingMessagesOutOfOrder(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1"), labels.FromStrings("series", "2")),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "3"), labels.FromStrings("series", "4")),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 41}, {T: 2000, F: 42}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message from the second node, confirm that the message for the first node is buffered.
	series, err := resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "3"), labels.FromStrings("series", "4")}), series)
	requireBufferedDataForNode(t, evaluator, node1, 1)
	requireNoBufferedDataForNode(t, evaluator, node2)

	// Read the second message from the second node, message for first node should still be buffered.
	data, err := resp2.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData := types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}}}
	require.Equal(t, expectedData, data)
	requireBufferedDataForNode(t, evaluator, node1, 1)
	requireNoBufferedDataForNode(t, evaluator, node2)

	// Now go and read the cached message for the first node, one more message for the first node.
	series, err = resp1.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "1"), labels.FromStrings("series", "2")}), series)
	requireNoBufferedDataForAllNodes(t, evaluator)

	data, err = resp1.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData = types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Read the evaluation completed message for the first node, which should cause no buffering as we'll
	// read the results when we are done with the second node.
	returnedStats, err := resp1.FinishedReading(ctx)
	require.NoError(t, err)
	require.Equal(t, stats.Stats{}, returnedStats, "should not return statistics for first node, these should be returned when the second node calls FinishedReading")
	requireNoBufferedDataForAllNodes(t, evaluator)

	returnedStats, err = resp2.FinishedReading(ctx)
	require.NoError(t, err)
	expectedStats := stats.Stats{SamplesProcessed: 1234}
	require.Equal(t, expectedStats, returnedStats)
	requireNoBufferedDataForAllNodes(t, evaluator) // The messages we skipped over should not be buffered.

	require.True(t, stream.closed.Load(), "stream should be closed after calling FinishedReading on last node")

	_, annos, err := resp1.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos := annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation"))
	require.Equal(t, expectedAnnos, annos)

	_, annos, err = resp2.Finalize(ctx)
	require.NoError(t, err)
	require.Empty(t, annos, "should not return annotations for second node, these should be returned when the first node calls Finalize")
}

func TestRemoteExecutionGroupEvaluator_PerStepAnnotations(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false),
			},
			{
				msg: newSeriesMetadata(1, false),
			},
			{
				msg: newEvaluationCompletedWithPerNodeAnnotations(
					1234,
					map[int64]querierpb.Annotations{
						0: {
							Infos:    []string{"an info annotation for node index 0"},
							Warnings: []string{"a warning annotation for node index 0"},
						},
						1: {
							Infos:    []string{"an info annotation for node index 1"},
							Warnings: []string{"a warning annotation for node index 1"},
						},
					},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message for the first node.
	series, err := resp1.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Empty(t, series)

	// Now go and read the cached message for the first node, one more message for the first node.
	series, err = resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Empty(t, series)

	// Read the evaluation completed message for the first node.
	returnedStats, err := resp1.FinishedReading(ctx)
	require.NoError(t, err)
	require.Equal(t, stats.Stats{}, returnedStats, "should not return statistics for first node, these should be returned when the second node calls Finalize")
	requireNoBufferedDataForAllNodes(t, evaluator)

	returnedStats, err = resp2.FinishedReading(ctx)
	require.NoError(t, err)
	expectedStats := stats.Stats{SamplesProcessed: 1234}
	require.Equal(t, expectedStats, returnedStats)

	require.True(t, stream.closed.Load(), "stream should be closed after calling FinishedReading on last node")

	_, annos, err := resp1.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos := annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation for node index 0"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation for node index 0"))
	require.Equal(t, expectedAnnos, annos)

	_, annos, err = resp2.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos = annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation for node index 1"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation for node index 1"))
	require.Equal(t, expectedAnnos, annos)
}

func requireNoBufferedDataForAllNodes(t *testing.T, evaluator *RemoteExecutionGroupEvaluator) {
	for idx, nodeState := range evaluator.nodeStreams.streams {
		require.Falsef(t, nodeState.buffer.Any(), "expected node at index %v to have nothing buffered, but it has %v buffered messages", idx, nodeState.buffer.length)
	}
}

func requireNoBufferedDataForNode(t *testing.T, evaluator *RemoteExecutionGroupEvaluator, node planning.Node) {
	nodeIndex := findNode(t, evaluator, node)
	nodeState := evaluator.nodeStreams.streams[nodeIndex]
	require.Falsef(t, nodeState.buffer.Any(), "expected node at index %v to have nothing buffered, but it has %v buffered messages", nodeIndex, nodeState.buffer.length)
}

func requireBufferedDataForNode(t *testing.T, evaluator *RemoteExecutionGroupEvaluator, node planning.Node, expectedLength int) {
	nodeIndex := findNode(t, evaluator, node)
	nodeState := evaluator.nodeStreams.streams[nodeIndex]
	require.Equalf(t, expectedLength, nodeState.buffer.length, "expected node at index %v to have nothing buffered, but it has %v buffered messages", nodeIndex, nodeState.buffer.length)
}

func findNode(t *testing.T, evaluator *RemoteExecutionGroupEvaluator, node planning.Node) remoteExecutionNodeStreamIndex {
	for idx, nodeState := range evaluator.nodeStreams.streams {
		if nodeState.node == node {
			return remoteExecutionNodeStreamIndex(idx)
		}
	}
	require.Failf(t, "cannot find node in evaluator", "expected to find node %v in evaluator", node)
	panic("should never reach here")
}

func TestRemoteExecutionGroupEvaluator_ReceiveMessageForUnexpectedNode(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(10, false, labels.FromStrings("series", "1"), labels.FromStrings("series", "2")),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	node := createDummyNode()
	resp, err := evaluator.CreateInstantVectorExecution(ctx, node, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)
	require.NoError(t, resp.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	series, err := resp.GetSeriesMetadata(ctx)
	require.EqualError(t, err, "received message of type *querierpb.EvaluateQueryResponse_SeriesMetadata for node with index 10, expected nodes with indices [0]")
	require.Empty(t, series)
}

func TestRemoteExecutionGroupEvaluator_ReceiveUnexpectedMessageWithoutNodeIndex(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	node := createDummyNode()
	resp, err := evaluator.CreateInstantVectorExecution(ctx, node, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)
	require.NoError(t, resp.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	series, err := resp.GetSeriesMetadata(ctx)
	require.EqualError(t, err, "getNodeStreamState: unexpected message type *querierpb.EvaluateQueryResponse_EvaluationCompleted, this is a bug")
	require.Empty(t, series)
}

func TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithFinishedReading(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "2"), labels.FromStrings("series", "3")),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message from the second node, confirm that the message for the first node is buffered.
	series, err := resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "2"), labels.FromStrings("series", "3")}), series)
	requireBufferedDataForNode(t, evaluator, node1, 1)
	requireNoBufferedDataForNode(t, evaluator, node2)

	// Call FinishedReading on the first node, confirm the buffered message is dropped.
	returnedStats, err := resp1.FinishedReading(ctx)
	require.NoError(t, err)
	require.Equal(t, stats.Stats{}, returnedStats, "should not return statistics for first node, these should be returned when the second node calls FinishedReading")
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Read the second message from the second node, confirm nothing is buffered for the first node.
	data, err := resp2.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData := types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Call FinishedReading on the second node, skipping over the remaining message, confirm the remaining message is not buffered and the underlying stream is closed.
	returnedStats, err = resp2.FinishedReading(ctx)
	require.NoError(t, err)
	expectedStats := stats.Stats{SamplesProcessed: 1234}
	require.Equal(t, expectedStats, returnedStats)
	requireNoBufferedDataForAllNodes(t, evaluator) // The messages we skipped over should not be buffered.

	require.True(t, stream.closed.Load(), "stream should be closed after calling FinishedReading on last node")

	_, annos, err := resp1.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos := annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation"))
	require.Equal(t, expectedAnnos, annos)

	_, annos, err = resp2.Finalize(ctx)
	require.NoError(t, err)
	require.Empty(t, annos, "should not return annotations for second node, these should be returned when the first node calls Finalize")
}

func TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithEarlyCloseOfOneNode(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "2"), labels.FromStrings("series", "3")),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message from the second node, confirm that the message for the first node is buffered.
	series, err := resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "2"), labels.FromStrings("series", "3")}), series)
	requireBufferedDataForNode(t, evaluator, node1, 1)
	requireNoBufferedDataForNode(t, evaluator, node2)

	// Close the first node, confirm the buffered message is dropped.
	resp1.Close()
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Read the second message from the second node, confirm nothing is buffered for the first node.
	data, err := resp2.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData := types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Call FinishedReading on the second node, skipping over the remaining message, confirm the remaining message is not buffered and the underlying stream is closed.
	returnedStats, err := resp2.FinishedReading(ctx)
	require.NoError(t, err)
	expectedStats := stats.Stats{SamplesProcessed: 1234}
	require.Equal(t, expectedStats, returnedStats)
	requireNoBufferedDataForAllNodes(t, evaluator) // The messages we skipped over should not be buffered.

	require.True(t, stream.closed.Load(), "stream should be closed after calling FinishedReading on last node")

	_, annos, err := resp2.Finalize(ctx)
	require.NoError(t, err)
	expectedAnnos := annotations.Annotations{}
	expectedAnnos.Add(querierpb.NewInfoAnnotation("an info annotation"))
	expectedAnnos.Add(querierpb.NewWarningAnnotation("a warning annotation"))
	require.Equal(t, expectedAnnos, annos)
}

func TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithCloseCalls(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "2"), labels.FromStrings("series", "3")),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message from the second node, confirm that the message for the first node is buffered.
	series, err := resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "2"), labels.FromStrings("series", "3")}), series)
	requireBufferedDataForNode(t, evaluator, node1, 1)
	requireNoBufferedDataForNode(t, evaluator, node2)

	// Close the first node, confirm the buffered message is dropped.
	resp1.Close()
	requireNoBufferedDataForAllNodes(t, evaluator)

	resp1.Close() // Closing it again shouldn't matter.

	// Read the second message from the second node, confirm nothing is buffered for the first node.
	data, err := resp2.GetNextSeries(ctx)
	require.NoError(t, err)
	expectedData := types.InstantVectorSeriesData{Floats: []promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}}}
	require.Equal(t, expectedData, data)
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Close the second node, skipping over the remaining message, confirm the remaining message is not buffered and the underlying stream is closed.
	resp2.Close()
	requireNoBufferedDataForAllNodes(t, evaluator) // The messages we skipped over should not be buffered.

	require.True(t, stream.closed.Load(), "stream should be closed after closing last node")

	resp2.Close() // Closing it again shouldn't matter.
}

func TestRemoteExecutionGroupEvaluator_AllNodesClosedBeforeRequestSent(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newErrorMessage(mimirpb.QUERY_ERROR_TYPE_INTERNAL, "this should never be read"),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Close both nodes.
	resp1.Close()
	resp2.Close()

	// Start the request - neither Start() call should initiate the request.
	require.NoError(t, resp1.Start(ctx))
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 0, frontend.requestCount)
}

func TestRemoteExecutionGroupEvaluator_SomeNodesClosedBeforeRequestSent(t *testing.T) {
	ctx := context.Background()

	stream := &mockResponseStream{
		responses: []mockResponse{
			{
				msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1")),
			},
			{
				msg: newSeriesMetadata(1, false, labels.FromStrings("series", "2"), labels.FromStrings("series", "3")),
			},
			{
				msg: newInstantVectorSeriesData(
					0,
					[]promql.FPoint{{T: 1000, F: 11}, {T: 2000, F: 12}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 21}, {T: 2000, F: 22}},
					nil,
				),
			},
			{
				msg: newInstantVectorSeriesData(
					1,
					[]promql.FPoint{{T: 1000, F: 31}, {T: 2000, F: 32}},
					nil,
				),
			},
			{
				msg: newEvaluationCompleted(
					1234,
					[]string{"a warning annotation"},
					[]string{"an info annotation"},
				),
			},
		},
	}

	frontend := &mockFrontend{stream: stream}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	node1 := createDummyNode()
	resp1, err := evaluator.CreateInstantVectorExecution(ctx, node1, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	node2 := createDummyNode()
	resp2, err := evaluator.CreateInstantVectorExecution(ctx, node2, types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Close the first node, and then start the second.
	resp1.Close()
	require.Equal(t, 0, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Read the first message from the second node, confirm that the message for the first node is not buffered.
	series, err := resp2.GetSeriesMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, testutils.LabelsToSeriesMetadata([]labels.Labels{labels.FromStrings("series", "2"), labels.FromStrings("series", "3")}), series)
	requireNoBufferedDataForAllNodes(t, evaluator)

	// Close the second node, skipping over the remaining messages, confirm the remaining messages are not buffered and the underlying stream is closed.
	resp2.Close()
	requireNoBufferedDataForAllNodes(t, evaluator) // The messages we skipped over should not be buffered.

	require.True(t, stream.closed.Load(), "stream should be closed after closing last node")
	resp2.Close() // Closing it again shouldn't matter.
}

func TestRemoteExecutionGroupEvaluator_AddingNodesAfterRequestSent(t *testing.T) {
	ctx := context.Background()
	frontend := &mockFrontend{}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(ctx, 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontend, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	// Queue up evaluation of two nodes.
	resp1, err := evaluator.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	resp2, err := evaluator.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.NoError(t, err)

	// Start the request - the first Start() call should send the request, and the second should be a no-op.
	require.NoError(t, resp1.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)
	require.NoError(t, resp2.Start(ctx))
	require.Equal(t, 1, frontend.requestCount)

	// Try to queue up evaluation of further nodes, which should fail.
	_, err = evaluator.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.Equal(t, err, errRequestAlreadySent)

	_, err = evaluator.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.Equal(t, err, errRequestAlreadySent)

	_, err = evaluator.CreateRangeVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.Equal(t, err, errRequestAlreadySent)
}

func TestRemoteExecutionGroupEvaluator_CorrectlyPassesQueriedTimeRangeAndUpdatesQueryStats(t *testing.T) {
	frontendMock := &timeRangeCapturingFrontend{}
	cfg := Config{LookBackDelta: 7 * time.Minute}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(context.Background(), 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontendMock, cfg, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	stats, ctx := stats.ContextWithEmptyStats(context.Background())
	stats.AddRemoteExecutionRequests(12)

	endT := time.Now().Truncate(time.Minute).UTC()
	startT := endT.Add(-time.Hour)
	timeRange1 := types.NewRangeQueryTimeRange(startT, startT.Add(5*time.Minute), time.Minute)
	timeRange2 := types.NewRangeQueryTimeRange(endT.Add(-10*time.Minute), endT, time.Minute)

	node := &core.VectorSelector{VectorSelectorDetails: &core.VectorSelectorDetails{}}
	_, err := evaluator.CreateInstantVectorExecution(ctx, node, timeRange1)
	require.NoError(t, err)
	resp, err := evaluator.CreateInstantVectorExecution(ctx, node, timeRange2)
	require.NoError(t, err)
	require.NoError(t, resp.Start(ctx)) // It doesn't matter which response we call Start on.

	require.Equal(t, startT.Add(-cfg.LookBackDelta+time.Millisecond), frontendMock.minT)
	require.Equal(t, endT, frontendMock.maxT)
	require.Equal(t, uint32(13), stats.LoadRemoteExecutionRequestCount())
}

type timeRangeCapturingFrontend struct {
	minT time.Time
	maxT time.Time
}

func (m *timeRangeCapturingFrontend) DoProtobufRequest(ctx context.Context, req proto.Message, minT, maxT time.Time) (ResponseStream, error) {
	m.minT = minT
	m.maxT = maxT
	return nil, nil
}

func TestRemoteExecutionGroupEvaluator_SendsQueryPlanVersion(t *testing.T) {
	frontendMock := &requestCapturingFrontendMock{}
	memoryConsumptionTracker := limiter.NewMemoryConsumptionTracker(context.Background(), 0, nil, "")
	evaluator := NewRemoteExecutionGroupEvaluator(frontendMock, Config{}, log.NewNopLogger(), false, &planning.QueryParameters{}, memoryConsumptionTracker)

	ctx := context.Background()
	timeRange := types.NewInstantQueryTimeRange(time.Now())

	node1 := &nodeWithOverriddenVersion{
		child: &nodeWithOverriddenVersion{
			child:   &core.NumberLiteral{NumberLiteralDetails: &core.NumberLiteralDetails{Value: 1234}},
			version: 55,
		},
		version: 44,
	}

	node2 := &nodeWithOverriddenVersion{
		child: &nodeWithOverriddenVersion{
			child:   &core.NumberLiteral{NumberLiteralDetails: &core.NumberLiteralDetails{Value: 1234}},
			version: 56,
		},
		version: 43,
	}

	_, err := evaluator.CreateInstantVectorExecution(ctx, node1, timeRange)
	require.NoError(t, err)
	resp, err := evaluator.CreateInstantVectorExecution(ctx, node2, timeRange)
	require.NoError(t, err)
	require.NoError(t, resp.Start(ctx)) // It doesn't matter which response we call Start on.

	require.NotNil(t, frontendMock.request)
	require.IsType(t, &querierpb.EvaluateQueryRequest{}, frontendMock.request)
	request := frontendMock.request.(*querierpb.EvaluateQueryRequest)
	require.Equal(t, planning.QueryPlanVersion(56), request.Plan.Version, "should set request plan version to match the highest version required by all nodes and their children")
}

type nodeWithOverriddenVersion struct {
	core.NodeIdentifier
	version planning.QueryPlanVersion
	child   planning.Node
}

func (n *nodeWithOverriddenVersion) MinimumRequiredPlanVersion(types.QueryTimeRange) (planning.QueryPlanVersion, error) {
	return n.version, nil
}

func (n *nodeWithOverriddenVersion) Details() proto.Message {
	return &core.StringLiteralDetails{Value: "nodeWithOverriddenVersion dummy value"}
}

func (n *nodeWithOverriddenVersion) NodeType() planning.NodeType {
	return planning.NODE_TYPE_TEST
}

func (n *nodeWithOverriddenVersion) Child(idx int) planning.Node {
	if idx != 0 {
		panic("invalid child index")
	}

	return n.child
}

func (n *nodeWithOverriddenVersion) ChildCount() int {
	return 1
}

func (n *nodeWithOverriddenVersion) SetChildren(children []planning.Node) error {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) ReplaceChild(idx int, child planning.Node) error {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) EquivalentToIgnoringHintsAndChildren(other planning.Node) bool {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) MergeHints(other planning.Node) error {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) Describe() string {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) ChildrenLabels() []string {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) ChildrenTimeRange(timeRange types.QueryTimeRange) types.QueryTimeRange {
	return n.child.ChildrenTimeRange(timeRange)
}

func (n *nodeWithOverriddenVersion) ResultType() (parser.ValueType, error) {
	panic("not supported")
}

func (n *nodeWithOverriddenVersion) QueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) (planning.QueriedTimeRange, error) {
	return n.child.QueriedTimeRange(queryTimeRange, lookbackDelta)
}

func (n *nodeWithOverriddenVersion) ExpressionPosition() (posrange.PositionRange, error) {
	panic("not supported")
}

type requestCapturingFrontendMock struct {
	request proto.Message
}

func (m *requestCapturingFrontendMock) DoProtobufRequest(ctx context.Context, req proto.Message, minT, maxT time.Time) (ResponseStream, error) {
	m.request = req
	return nil, nil
}

func TestEagerLoadingResponseStream_ShouldBufferAllMessagesEvenIfNoNextCallWaiting(t *testing.T) {
	msg1 := newStringMessage("first message")
	msg2 := newStringMessage("second message")
	msg3 := newStringMessage("third message")
	inner := &mockResponseStream{
		responses: []mockResponse{
			{msg: msg1},
			{msg: msg2},
			{msg: msg3},
		},
	}

	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)

	require.Eventually(t, func() bool {
		stream.mtx.Lock()
		defer stream.mtx.Unlock()

		return stream.buffer.length >= 3
	}, 100*time.Millisecond, 10*time.Millisecond, "buffer should be populated even if no Next() call waiting")

	receivedMessage, err := stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg1, receivedMessage)

	receivedMessage, err = stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg2, receivedMessage)

	receivedMessage, err = stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg3, receivedMessage)
}

func TestEagerLoadingResponseStream_ShouldWaitForDataIfBufferEmpty(t *testing.T) {
	msg1 := newStringMessage("first message")
	msg2 := newStringMessage("second message")
	msg3 := newStringMessage("third message")
	release := make(chan struct{})
	inner := &mockResponseStream{
		release: release, // Don't return any messages until we've had a chance to call Next() below.
		responses: []mockResponse{
			{msg: msg1},
			{msg: msg2},
			{msg: msg3},
		},
	}

	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)
	go func() {
		<-time.After(100 * time.Millisecond)
		close(release)
	}()

	receivedMessage, err := stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg1, receivedMessage)

	receivedMessage, err = stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg2, receivedMessage)

	receivedMessage, err = stream.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, msg3, receivedMessage)
}

func TestEagerLoadingResponseStream_ErrorReturnedByInnerStream(t *testing.T) {
	inner := &mockResponseStream{
		responses: []mockResponse{
			{err: errors.New("something went wrong")},
		},
	}
	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)

	msg, err := stream.Next(context.Background())
	require.EqualError(t, err, "something went wrong")
	require.Nil(t, msg)

	msg, err = stream.Next(context.Background())
	require.EqualError(t, err, "something went wrong", "error should be returned on subsequent Next() calls")
	require.Nil(t, msg)
}

func TestEagerLoadingResponseStream_AbortsNextCallOnContextCancellation(t *testing.T) {
	inner := &mockResponseStreamThatNeverReturns{release: make(chan struct{})}
	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)

	ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Millisecond, errors.New("something has timed out"))
	defer cancel()

	msg, err := stream.Next(ctx)
	require.EqualError(t, err, "something has timed out")
	require.Nil(t, msg)

	inner.Close()
}

type mockResponseStreamThatNeverReturns struct {
	release    chan struct{}
	nextCalled chan struct{}
}

func (m *mockResponseStreamThatNeverReturns) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	if m.nextCalled != nil {
		close(m.nextCalled)
	}

	<-m.release
	return nil, errors.New("mock response stream closed")
}

func (m *mockResponseStreamThatNeverReturns) Close() {
	close(m.release)
}

func TestEagerLoadingResponseStream_ClosesInnerStreamWhenClosed(t *testing.T) {
	inner := &mockResponseStream{}
	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)
	stream.Close()
	require.True(t, inner.closed.Load())
}

func TestEagerLoadingResponseStream_ClosedWhileBuffering(t *testing.T) {
	inner := &mockResponseStreamThatNeverReturns{
		release:    make(chan struct{}),
		nextCalled: make(chan struct{}),
	}

	ctx := context.Background()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), nil)

	// Wait for the stream to start buffering.
	<-inner.nextCalled

	// Close the stream to trigger the inner Next() call returning.
	stream.Close()

	// Make sure the buffering goroutine has exited.
	test.VerifyNoLeak(t)

	// Make sure calling Next() fails with a sensible error.
	msg, err := stream.Next(context.Background())
	require.Nil(t, msg)
	require.ErrorContains(t, err, "stream closed")
}

type channelResponseStream struct {
	responses chan mockResponse
	nextCalls atomic.Int64
	closed    chan struct{}
	closeOnce sync.Once
}

func newChannelResponseStream() *channelResponseStream {
	return &channelResponseStream{
		responses: make(chan mockResponse, 10),
		closed:    make(chan struct{}),
	}
}

func (m *channelResponseStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	m.nextCalls.Inc()

	select {
	case resp := <-m.responses:
		return resp.msg, resp.err
	case <-m.closed:
		return nil, errors.New("mock response stream is closed")
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func (m *channelResponseStream) Close() {
	m.closeOnce.Do(func() { close(m.closed) })
}

func newSealedEvaluationMembers(t *testing.T, count int) []*querymiddleware.RemoteExecutionEvaluationMember {
	scope := querymiddleware.NewRemoteExecutionEvaluationScope()
	members := make([]*querymiddleware.RemoteExecutionEvaluationMember, 0, count)

	for range count {
		member, err := scope.Register()
		require.NoError(t, err)
		members = append(members, member)
	}

	members[0].Seal()
	return members
}

func requireAllGroupsStarted(t *testing.T, member *querymiddleware.RemoteExecutionEvaluationMember, expected bool) {
	t.Helper()

	select {
	case <-member.AllStarted():
		require.True(t, expected, "every group has started, but expected a group to be pending")
	default:
		require.False(t, expected, "a group is pending, but expected every group to have started")
	}
}

func TestEagerLoadingResponseStream_StopsBufferingWhenEveryGroupHasStarted(t *testing.T) {
	ctx := t.Context()
	members := newSealedEvaluationMembers(t, 2)
	inner := newChannelResponseStream()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), members[0].AllStarted())
	t.Cleanup(stream.Close)

	msgs := []*frontendv2pb.QueryResultStreamRequest{
		newStringMessage("first message"),
		newStringMessage("second message"),
		newStringMessage("third message"),
		newStringMessage("fourth message"),
	}

	// The other group has not started, so the stream buffers every message.
	inner.responses <- mockResponse{msg: msgs[0]}
	inner.responses <- mockResponse{msg: msgs[1]}
	require.Eventually(t, func() bool { return inner.nextCalls.Load() == 3 }, time.Second, time.Millisecond, "buffering goroutine should wait for the third message")
	members[0].Started()
	requireAllGroupsStarted(t, members[0], false)

	// The buffering goroutine waits in inner.Next, so it buffers the third message before it observes the latch.
	members[1].Started()
	requireAllGroupsStarted(t, members[0], true)
	inner.responses <- mockResponse{msg: msgs[2]}

	require.Eventually(t, func() bool {
		stream.mtx.Lock()
		defer stream.mtx.Unlock()

		return stream.bufferingStopped
	}, time.Second, time.Millisecond, "buffering goroutine should stop once every group has started")

	stream.mtx.Lock()
	require.Equal(t, 3, stream.buffer.length)
	stream.mtx.Unlock()

	inner.responses <- mockResponse{msg: msgs[3]}
	require.Equal(t, int64(3), inner.nextCalls.Load(), "the stream should not read from the inner stream until the buffer is empty")

	for _, expected := range msgs {
		msg, err := stream.Next(ctx)
		require.NoError(t, err)
		require.Same(t, expected, msg)
	}

	require.Empty(t, inner.responses)
}

func TestEagerLoadingResponseStream_PendingNextCallReadsInnerStreamWhenBufferingStops(t *testing.T) {
	ctx := t.Context()
	inner := newChannelResponseStream()
	t.Cleanup(inner.Close)

	// Create the stream without its buffering goroutine, so that the test can stop buffering while a Next call waits.
	stream := &eagerLoadingResponseStream{
		inner:  inner,
		mtx:    &sync.Mutex{},
		buffer: newResponseStreamBuffer(limiter.NewUnlimitedMemoryConsumptionTracker(ctx)),
	}

	expected := newStringMessage("first message")
	inner.responses <- mockResponse{msg: expected}

	type result struct {
		msg *frontendv2pb.QueryResultStreamRequest
		err error
	}

	results := make(chan result, 1)
	go func() {
		msg, err := stream.Next(ctx)
		results <- result{msg, err}
	}()

	require.Eventually(t, func() bool {
		stream.mtx.Lock()
		defer stream.mtx.Unlock()

		return stream.newDataAvailable != nil
	}, time.Second, time.Millisecond, "Next call should wait for data")

	stream.stopBuffering()

	r := <-results
	require.NoError(t, r.err)
	require.Same(t, expected, r.msg)
}

// newStoppedEagerLoadingResponseStream returns a stream with no buffering goroutine, in the state
// after the buffering goroutine stopped with an empty buffer.
func newStoppedEagerLoadingResponseStream(t *testing.T, inner ResponseStream) *eagerLoadingResponseStream {
	return &eagerLoadingResponseStream{
		inner:            inner,
		mtx:              &sync.Mutex{},
		buffer:           newResponseStreamBuffer(limiter.NewUnlimitedMemoryConsumptionTracker(t.Context())),
		bufferingStopped: true,
	}
}

func TestEagerLoadingResponseStream_ConcurrentNextCallFailsWhileReadingInnerStream(t *testing.T) {
	ctx := t.Context()
	inner := newChannelResponseStream()
	t.Cleanup(inner.Close)
	stream := newStoppedEagerLoadingResponseStream(t, inner)

	type result struct {
		msg *frontendv2pb.QueryResultStreamRequest
		err error
	}

	results := make(chan result, 1)
	go func() {
		msg, err := stream.Next(ctx)
		results <- result{msg, err}
	}()

	require.Eventually(t, func() bool { return inner.nextCalls.Load() == 1 }, time.Second, time.Millisecond, "Next call should read from the inner stream")

	// Without the guard, this call would wait in inner.Next until its deadline.
	concurrentCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	msg, err := stream.Next(concurrentCtx)
	require.ErrorIs(t, err, errMultipleEagerLoadingNextCalls)
	require.Nil(t, msg)

	first := newStringMessage("first message")
	inner.responses <- mockResponse{msg: first}
	r := <-results
	require.NoError(t, r.err)
	require.Same(t, first, r.msg)

	second := newStringMessage("second message")
	inner.responses <- mockResponse{msg: second}
	msg, err = stream.Next(ctx)
	require.NoError(t, err)
	require.Same(t, second, msg, "Next call should read from the inner stream after the earlier read returned")
}

func TestEagerLoadingResponseStream_CancelledReadOfInnerStreamDoesNotFailLaterCalls(t *testing.T) {
	inner := newChannelResponseStream()
	t.Cleanup(inner.Close)
	stream := newStoppedEagerLoadingResponseStream(t, inner)

	cancelledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	msg, err := stream.Next(cancelledCtx)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, msg)

	expected := newStringMessage("first message")
	inner.responses <- mockResponse{msg: expected}
	msg, err = stream.Next(t.Context())
	require.NoError(t, err)
	require.Same(t, expected, msg)
}

// cancellingResponseStream cancels the context of the caller, and then fails with err.
type cancellingResponseStream struct {
	cancel    context.CancelFunc
	err       error
	nextCalls int
}

func (s *cancellingResponseStream) Next(context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	s.nextCalls++
	s.cancel()
	return nil, s.err
}

func (s *cancellingResponseStream) Close() {}

func TestEagerLoadingResponseStream_ErrorFromInnerStreamDuringCancellationFailsLaterCalls(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	inner := &cancellingResponseStream{cancel: cancel, err: errors.New("something went wrong")}
	stream := newStoppedEagerLoadingResponseStream(t, inner)

	msg, err := stream.Next(ctx)
	require.EqualError(t, err, "something went wrong")
	require.Nil(t, msg)
	require.ErrorIs(t, ctx.Err(), context.Canceled)

	msg, err = stream.Next(t.Context())
	require.EqualError(t, err, "something went wrong", "a later call should return the error of the inner stream")
	require.Nil(t, msg)
	require.Equal(t, 1, inner.nextCalls, "a later call should not read from the inner stream again")
}

func TestEagerLoadingResponseStream_ErrorFromInnerStreamAfterBufferingStopped(t *testing.T) {
	ctx := t.Context()
	members := newSealedEvaluationMembers(t, 1)
	inner := newChannelResponseStream()
	stream := newEagerLoadingResponseStream(ctx, inner, limiter.NewUnlimitedMemoryConsumptionTracker(ctx), members[0].AllStarted())
	t.Cleanup(stream.Close)

	// The query-frontend reports the start of the group before the stream returns the first message.
	members[0].Started()
	first := newStringMessage("first message")
	inner.responses <- mockResponse{msg: first}

	msg, err := stream.Next(ctx)
	require.NoError(t, err)
	require.Same(t, first, msg)

	require.Eventually(t, func() bool {
		stream.mtx.Lock()
		defer stream.mtx.Unlock()

		return stream.bufferingStopped
	}, time.Second, time.Millisecond, "buffering goroutine should stop once the only group has started")

	inner.responses <- mockResponse{err: errors.New("something went wrong")}
	inner.responses <- mockResponse{msg: newStringMessage("message after the error")}

	msg, err = stream.Next(ctx)
	require.EqualError(t, err, "something went wrong")
	require.Nil(t, msg)

	msg, err = stream.Next(ctx)
	require.EqualError(t, err, "something went wrong", "error should be returned on subsequent Next() calls")
	require.Nil(t, msg)
}

type failingFrontendMock struct{}

func (m *failingFrontendMock) DoProtobufRequest(context.Context, proto.Message, time.Time, time.Time) (ResponseStream, error) {
	return nil, errors.New("failed to send request")
}

func TestRemoteExecutionGroupEvaluator_StopEagerLoadingAfterStart(t *testing.T) {
	enabled := Config{RemoteExecutionStopEagerLoadingAfterStart: true}

	newContextWithScope := func(t *testing.T) (context.Context, *querymiddleware.RemoteExecutionEvaluationMember) {
		scope := querymiddleware.NewRemoteExecutionEvaluationScope()
		ctx := querymiddleware.ContextWithRemoteExecutionEvaluationScope(t.Context(), scope)

		// Register another group that has already started, so that only the group under test can keep a group pending.
		other, err := scope.Register()
		require.NoError(t, err)
		other.Started()

		return ctx, other
	}

	t.Run("disabled", func(t *testing.T) {
		ctx, _ := newContextWithScope(t)
		stream := newChannelResponseStream()
		group := NewRemoteExecutionGroupEvaluator(&mockFrontend{stream: stream}, Config{}, log.NewNopLogger(), true, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)
		t.Cleanup(resp.Close)

		require.NoError(t, resp.Start(ctx))
		require.Nil(t, group.stream.(*eagerLoadingResponseStream).allStarted, "the stream should buffer the whole response")
	})

	t.Run("no scope in context", func(t *testing.T) {
		ctx := t.Context()
		group := NewRemoteExecutionGroupEvaluator(&mockFrontend{}, enabled, log.NewNopLogger(), true, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		_, err := group.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)
		require.Nil(t, group.scopeMember)
	})

	t.Run("all nodes closed before the request is sent", func(t *testing.T) {
		ctx, other := newContextWithScope(t)
		frontend := &mockFrontend{}
		group := NewRemoteExecutionGroupEvaluator(frontend, enabled, log.NewNopLogger(), true, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)

		resp.Close()
		requireAllGroupsStarted(t, other, false)
		require.NoError(t, resp.Start(ctx))
		require.Equal(t, 0, frontend.requestCount)
		requireAllGroupsStarted(t, other, true)
	})

	t.Run("all nodes closed before the request is sent, then a node added", func(t *testing.T) {
		ctx, other := newContextWithScope(t)
		stream := &mockResponseStream{
			responses: []mockResponse{
				{msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1"))},
			},
		}
		frontend := &mockFrontend{stream: stream}
		group := NewRemoteExecutionGroupEvaluator(frontend, enabled, log.NewNopLogger(), false, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		first, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)
		first.Close()

		second, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)
		t.Cleanup(second.Close)

		require.NoError(t, second.Start(ctx))
		require.Equal(t, 1, frontend.requestCount)
		requireAllGroupsStarted(t, other, false)
	})

	t.Run("all nodes closed after the request is sent and before the first read", func(t *testing.T) {
		ctx, other := newContextWithScope(t)
		stream := &mockResponseStream{
			responses: []mockResponse{
				{msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1"))},
			},
		}
		group := NewRemoteExecutionGroupEvaluator(&mockFrontend{stream: stream}, enabled, log.NewNopLogger(), false, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)

		require.NoError(t, resp.Start(ctx))
		requireAllGroupsStarted(t, other, false)

		resp.Close()
		requireAllGroupsStarted(t, other, true)
	})

	t.Run("request fails", func(t *testing.T) {
		ctx, other := newContextWithScope(t)
		group := NewRemoteExecutionGroupEvaluator(&failingFrontendMock{}, enabled, log.NewNopLogger(), true, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.NoError(t, err)

		requireAllGroupsStarted(t, other, false)
		require.EqualError(t, resp.Start(ctx), "failed to send request")
		requireAllGroupsStarted(t, other, true)
	})

	for _, eagerLoad := range []bool{false, true} {
		t.Run(fmt.Sprintf("group leaves the start report to the query-frontend, eager load=%v", eagerLoad), func(t *testing.T) {
			ctx, other := newContextWithScope(t)
			stream := &mockResponseStream{
				responses: []mockResponse{
					{msg: newSeriesMetadata(0, false, labels.FromStrings("series", "1"))},
				},
			}
			frontend := &mockFrontend{stream: stream}
			group := NewRemoteExecutionGroupEvaluator(frontend, enabled, log.NewNopLogger(), eagerLoad, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
			resp, err := group.CreateInstantVectorExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
			require.NoError(t, err)
			t.Cleanup(resp.Close)

			require.NoError(t, resp.Start(ctx))
			require.Same(t, group.scopeMember, frontend.requestMember, "the request context should carry the registration of the group")

			_, err = resp.GetSeriesMetadata(ctx)
			require.NoError(t, err)
			requireAllGroupsStarted(t, other, false)
		})
	}

	t.Run("register after seal fails", func(t *testing.T) {
		scope := querymiddleware.NewRemoteExecutionEvaluationScope()
		ctx := querymiddleware.ContextWithRemoteExecutionEvaluationScope(t.Context(), scope)
		member, err := scope.Register()
		require.NoError(t, err)
		member.Seal()

		group := NewRemoteExecutionGroupEvaluator(&mockFrontend{}, enabled, log.NewNopLogger(), true, &planning.QueryParameters{}, limiter.NewUnlimitedMemoryConsumptionTracker(ctx))
		_, err = group.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
		require.EqualError(t, err, "remote execution group registered after the evaluation scope was sealed")
	})
}

func TestResponseStreamBuffer(t *testing.T) {
	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(context.Background())
	buf := newResponseStreamBuffer(memoryConsumptionTracker)
	require.False(t, buf.Any())

	msg1 := bufferedMessage{newStringMessage("first message"), nil}
	require.NoError(t, buf.Push(msg1))
	require.True(t, buf.Any())
	require.Equal(t, uint64(msg1.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	require.Equal(t, msg1, buf.Pop())
	require.False(t, buf.Any())
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, bufferedMessage{}, buf.msgs[0], "Pop should release the message")

	// Make sure the internal state has been reset correctly, so that the tests below exercise the expected behaviour.
	require.Zero(t, buf.startIndex)
	require.Zero(t, buf.length)
	require.Equal(t, 1, cap(buf.msgs))

	msg2 := bufferedMessage{newStringMessage("second message"), nil}
	msg3 := bufferedMessage{newStringMessage("third message"), nil}
	require.NoError(t, buf.Push(msg1))
	require.NoError(t, buf.Push(msg2))
	require.NoError(t, buf.Push(msg3))
	require.True(t, buf.Any())
	require.Equal(t, uint64(msg1.payload.Size()+msg2.payload.Size()+msg3.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	require.Equal(t, msg1, buf.Pop())
	require.Equal(t, msg2, buf.Pop())
	require.Equal(t, msg3, buf.Pop())
	require.False(t, buf.Any())
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	// Make sure the internal state has been reset correctly, so that the tests below exercise the expected behaviour.
	require.Zero(t, buf.startIndex)
	require.Zero(t, buf.length)
	require.Equal(t, 4, cap(buf.msgs))

	// Test that appending to the buffer when the first item is not in the first index of the underlying slice behaves correctly.
	msg4 := bufferedMessage{newStringMessage("fourth message"), nil}
	require.NoError(t, buf.Push(msg1))
	require.NoError(t, buf.Push(msg2))
	require.NoError(t, buf.Push(msg3))
	require.NoError(t, buf.Push(msg4))
	require.Equal(t, 4, cap(buf.msgs))
	require.Equal(t, uint64(msg1.payload.Size()+msg2.payload.Size()+msg3.payload.Size()+msg4.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	require.Equal(t, msg1, buf.Pop())
	require.Equal(t, uint64(msg2.payload.Size()+msg3.payload.Size()+msg4.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	msg5 := bufferedMessage{newStringMessage("fifth message"), nil}
	require.NoError(t, buf.Push(msg5))
	require.Equal(t, 4, cap(buf.msgs), "buffer should have wrapped around inside slice")
	require.Equal(t, 1, buf.startIndex, "buffer should not have shifted elements in slice")
	require.Equal(t, uint64(msg2.payload.Size()+msg3.payload.Size()+msg4.payload.Size()+msg5.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	msg6 := bufferedMessage{newStringMessage("sixth message"), nil}
	require.NoError(t, buf.Push(msg6))
	require.Equal(t, 8, cap(buf.msgs), "slice should have been expanded")
	require.Equal(t, 0, buf.startIndex, "buffer should have shifted elements in slice")
	require.Equal(t, uint64(msg2.payload.Size()+msg3.payload.Size()+msg4.payload.Size()+msg5.payload.Size()+msg6.payload.Size()), memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.BufferedQuerierResponses))

	require.Equal(t, msg2, buf.Pop())
	require.Equal(t, msg3, buf.Pop())
	require.Equal(t, msg4, buf.Pop())
	require.Equal(t, msg5, buf.Pop())
	require.Equal(t, msg6, buf.Pop())
	require.Zero(t, memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
	require.Equal(t, make([]bufferedMessage, len(buf.msgs)), buf.msgs, "Pop should release every message")
}

func TestMaxQueryParallelismWithRemoteExecution(t *testing.T) {
	for _, stopEagerLoadingAfterStart := range []bool{false, true} {
		t.Run(fmt.Sprintf("stop eager loading after start=%v", stopEagerLoadingAfterStart), func(t *testing.T) {
			t.Run("with sharding running outside MQE", func(t *testing.T) {
				runQueryParallelismTestCase(t, false, stopEagerLoadingAfterStart)
			})

			t.Run("with sharding running inside MQE", func(t *testing.T) {
				runQueryParallelismTestCase(t, true, stopEagerLoadingAfterStart)
			})
		})
	}
}

func runQueryParallelismTestCase(t *testing.T, enableMQESharding bool, stopEagerLoadingAfterStart bool) {
	const maxQueryParallelism = int64(2)
	count := atomic.NewInt64(0)
	maxMtx := &sync.Mutex{}
	maxConcurrent := int64(0)
	ctx := user.InjectOrgID(context.Background(), "the-user")
	ctx, cancel := context.WithTimeoutCause(ctx, 20*time.Second, errors.New("parallelism test timed out: this may indicate a deadlock somewhere"))
	defer cancel()
	codec := newTestCodec()
	logger := log.NewNopLogger()
	limits := &mockLimitedParallelismLimits{maxQueryParallelism: int(maxQueryParallelism)}

	opts := streamingpromql.NewTestEngineOpts()
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

	if enableMQESharding {
		planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(limits, 0, nil, nil, logger))
	}

	engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	frontend, _ := setupFrontend(t, nil, func(f *Frontend, msg *schedulerpb.FrontendToScheduler) *schedulerpb.SchedulerToFrontend {
		if msg.Type != schedulerpb.ENQUEUE {
			return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.ERROR, Error: fmt.Sprintf("scheduler received unexpected message type: %v", msg.Type)}
		}

		go func() {
			current := count.Inc()
			maxMtx.Lock()
			maxConcurrent = max(current, maxConcurrent)
			maxMtx.Unlock()

			beforeLastMessageSent := func() {
				// Ideally we'd decrement the count the moment the last message is received by the frontend, but that's not possible.
				// If we decrement it later than that, the test might incorrectly fail because the frontend might have already received the last message,
				// so the frontend sending another request is OK.
				// If we decrement it slightly early like this, there's a small risk we won't catch a case where the frontend sends too many requests
				// in parallel.
				count.Dec()
			}

			nodeIdx := requestedNodeIndex(t, msg)

			// Simulate doing some work, then send an empty response.
			time.Sleep(20 * time.Millisecond)
			err := sendStreamingResponseWithErrorCapture(f, msg.UserID, msg.QueryID, beforeLastMessageSent, newSeriesMetadata(nodeIdx, false), newEvaluationCompleted(0, nil, nil))
			require.NoError(t, err)
		}()

		return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
	})

	cfg := Config{LookBackDelta: 7 * time.Minute, RemoteExecutionStopEagerLoadingAfterStart: stopEagerLoadingAfterStart}
	require.NoError(t, RegisterRemoteExecutionMaterializers(engine, frontend, cfg))

	expr, err := promqlext.NewPromQLParser().ParseExpr("sum(foo)")
	require.NoError(t, err)
	request := querymiddleware.NewPrometheusRangeQueryRequest("/api/v1/query_range", nil, timestamp.FromTime(time.Now().Add(-time.Hour)), timestamp.FromTime(time.Now()), time.Second.Milliseconds(), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
	httpRequest, err := codec.EncodeMetricsQueryRequest(ctx, request)
	require.NoError(t, err)

	middleware := querymiddleware.MetricsQueryMiddlewareFunc(func(next querymiddleware.MetricsQueryHandler) querymiddleware.MetricsQueryHandler {
		return querymiddleware.HandlerFunc(func(c context.Context, _ querymiddleware.MetricsQueryRequest) (querymiddleware.Response, error) {
			wg := &errgroup.Group{}

			// Simulate many parts of the request being split and evaluated in parallel.
			for range maxQueryParallelism + 10 {
				wg.Go(func() error {
					_, err := next.Do(c, request)
					return err
				})
			}

			err := wg.Wait()
			return querymiddleware.NewEmptyPrometheusResponse(), err
		})
	})

	handler := querymiddleware.NewEngineQueryRequestRoundTripperHandler(engine, codec, querymiddleware.RemoteExecutionOptions{StopEagerLoadingAfterStart: stopEagerLoadingAfterStart}, logger)
	resp, err := querymiddleware.NewLimitedParallelismRoundTripper(handler, codec, limits, true, middleware).RoundTrip(httpRequest)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	require.NotZero(t, maxConcurrent, "expected at least one query to be executed")
	require.LessOrEqualf(t, maxConcurrent, maxQueryParallelism, "max query parallelism %v went over the configured limit of %v", maxConcurrent, maxQueryParallelism)
}

func requestedNodeIndex(t *testing.T, msg *schedulerpb.FrontendToScheduler) int64 {
	request := querierpb.EvaluateQueryRequest{}
	require.NoError(t, prototypes.UnmarshalAny(msg.GetProtobufRequest().Payload, &request))
	require.Len(t, request.Nodes, 1)

	return request.Nodes[0].NodeIndex
}

type mockLimitedParallelismLimits struct {
	maxQueryParallelism int
}

func (m mockLimitedParallelismLimits) QueryShardingTotalShards(_ string) int {
	return m.maxQueryParallelism * 3
}

func (m mockLimitedParallelismLimits) QueryShardingMaxRegexpSizeBytes(_ string) int {
	return 0
}

func (m mockLimitedParallelismLimits) QueryShardingSubsetLabelsEnabled(_ string) bool {
	return false
}

func (m mockLimitedParallelismLimits) QueryShardingMaxShardedQueries(_ string) int {
	return 0
}

func (m mockLimitedParallelismLimits) CardinalityShardingMaxShardedQueries(_ string) int {
	return 0
}

func (m mockLimitedParallelismLimits) CompactorSplitAndMergeShards(_ string) int {
	return 4
}

func (m mockLimitedParallelismLimits) MaxQueryParallelism(_ string) int {
	return m.maxQueryParallelism
}

func BenchmarkProtobufResponses(b *testing.B) {
	const batchSize = 256

	for _, seriesCount := range []int{1, 2, 10, 100, 1000, 5000} {
		b.Run(fmt.Sprintf("series count=%v", seriesCount), func(b *testing.B) {
			for _, pointCount := range []int{0, 1, 10, 100} {
				b.Run(fmt.Sprintf("point count=%v", pointCount), func(b *testing.B) {
					runProtobufResponseBenchmark(b, seriesCount, pointCount, batchSize)
				})
			}
		})
	}
}

func runProtobufResponseBenchmark(b *testing.B, seriesCount int, pointCount int, batchSize int) {
	messages := generateBenchmarkResponse(seriesCount, pointCount, batchSize)
	encodedMessages := encode(b, messages)

	scheduler := func(f *Frontend, msg *schedulerpb.FrontendToScheduler) *schedulerpb.SchedulerToFrontend {
		if msg.Type != schedulerpb.ENQUEUE {
			return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.ERROR, Error: fmt.Sprintf("scheduler received unexpected message type: %v", msg.Type)}
		}

		go sendStreamingResponseFromEncodedMessages(b, f, msg.UserID, msg.QueryID, encodedMessages...)

		return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
	}

	frontend, _ := setupFrontendWithConcurrencyAndServerOptions(b, nil, scheduler, testFrontendWorkerConcurrency, log.NewNopLogger(), nil)

	ctx := user.InjectOrgID(context.Background(), "the-user")
	ctx = querymiddleware.ContextWithParallelismLimiter(ctx, querymiddleware.NewParallelismLimiter(math.MaxInt))
	req := &querierpb.EvaluateQueryRequest{}
	minT := time.Now().Add(-time.Hour)
	maxT := time.Now()

	for b.Loop() {
		resp, err := frontend.DoProtobufRequest(ctx, req, minT, maxT)
		if err != nil {
			require.NoError(b, err)
		}

		for range messages {
			_, err := resp.Next(ctx)
			if err != nil {
				require.NoError(b, err)
			}
		}

		resp.Close()
	}
}

func generateBenchmarkResponse(seriesCount int, pointCount int, batchSize int) []*frontendv2pb.QueryResultStreamRequest {
	msgs := make([]*frontendv2pb.QueryResultStreamRequest, 0, seriesCount+2)

	series := make([]labels.Labels, 0, seriesCount)
	for i := range seriesCount {
		series = append(series, labels.FromStrings(model.MetricNameLabel, "my_metric", "idx", strconv.Itoa(i)))
	}

	msgs = append(msgs, newSeriesMetadata(0, false, series...))

	pendingSeriesData := make([]querierpb.InstantVectorSeriesData, 0, batchSize)
	appendSeriesDataMessage := func() {
		msgs = append(msgs, &frontendv2pb.QueryResultStreamRequest{
			Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
				EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
					Message: &querierpb.EvaluateQueryResponse_InstantVectorSeriesData{
						InstantVectorSeriesData: &querierpb.EvaluateQueryResponseInstantVectorSeriesData{
							Series: pendingSeriesData,
						},
					},
				},
			},
		})

		pendingSeriesData = make([]querierpb.InstantVectorSeriesData, 0, batchSize)
	}

	for seriesIdx := range seriesCount {
		floats := make([]mimirpb.FloatSample, 0, pointCount)

		for pointIdx := range pointCount {
			floats = append(floats, mimirpb.FloatSample{
				TimestampMs: int64(pointIdx),
				Value:       float64(seriesIdx*100000 + pointIdx),
			})
		}

		pendingSeriesData = append(pendingSeriesData, querierpb.InstantVectorSeriesData{
			Floats: floats,
		})

		if len(pendingSeriesData) == batchSize {
			appendSeriesDataMessage()
		}
	}

	if len(pendingSeriesData) > 0 {
		appendSeriesDataMessage()
	}

	msgs = append(msgs, newEvaluationCompleted(uint64(seriesCount*pointCount), nil, nil))

	return msgs
}

func encode(t testing.TB, msgs []*frontendv2pb.QueryResultStreamRequest) [][]byte {
	encoded := make([][]byte, 0, len(msgs))

	for _, msg := range msgs {
		b, err := msg.Marshal()
		require.NoError(t, err)

		encoded = append(encoded, b)
	}

	return encoded
}

type mockFrontend struct {
	requestCount  int
	requestMember *querymiddleware.RemoteExecutionEvaluationMember
	stream        ResponseStream
}

func (m *mockFrontend) DoProtobufRequest(ctx context.Context, req proto.Message, minT, maxT time.Time) (ResponseStream, error) {
	m.requestCount++
	m.requestMember = querymiddleware.RemoteExecutionEvaluationMemberFromContext(ctx)
	return m.stream, nil
}

func createDummyNode() planning.Node {
	return &core.NumberLiteral{
		NumberLiteralDetails: &core.NumberLiteralDetails{},
	}
}

func TestMQEFannedOutQuerySharesOneRootQueryID(t *testing.T) {
	const rootQueryID = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10"

	const queryRange = 72 * time.Hour
	const splitInterval = 24 * time.Hour

	subRequestCounts := map[string]int{}

	for name, testCase := range map[string]struct {
		expr string
		// instant selects an instant query. Splitting applies per evaluation root, so an instant
		// query with a spun-off subquery exercises splitting too.
		instant        bool
		splitEnabled   bool
		spinOffEnabled bool
	}{
		"sharding only": {
			expr: "sum(foo)",
		},
		"sharding and splitting": {
			expr:         "sum(foo)",
			splitEnabled: true,
		},
		"sharding and subquery spin-off": {
			// The spun-off subquery contains a shardable aggregation, so spin-off and sharding both
			// contribute legs.
			expr:           "max_over_time(sum(rate(metric_a[1m]))[48h:1m])",
			instant:        true,
			spinOffEnabled: true,
		},
		"sharding, subquery spin-off and splitting": {
			// Splitting applies beneath each spun-off subquery's evaluation root, so an instant query
			// does exercise splitting. The 48h subquery range spans more than the split interval, so
			// this adds legs on top of spin-off and sharding.
			expr:           "max_over_time(sum(rate(metric_a[1m]))[48h:1m])",
			instant:        true,
			spinOffEnabled: true,
			splitEnabled:   true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := user.InjectOrgID(context.Background(), "the-user")
			ctx = rootqueryid.ContextWithID(ctx, rootQueryID)
			ctx = querymiddleware.ContextWithParallelismLimiter(ctx, querymiddleware.NewParallelismLimiter(256))
			ctx, cancel := context.WithTimeoutCause(ctx, 60*time.Second, errors.New("test timed out: this may indicate a deadlock somewhere"))
			defer cancel()

			codec := newTestCodec()
			logger := log.NewNopLogger()
			limits := &mockLimitedParallelismLimits{maxQueryParallelism: 4}
			reg := prometheus.NewPedanticRegistry()

			opts := streamingpromql.NewTestEngineOpts()
			opts.RangeQuerySplittingAndCaching.SplitEnabled = testCase.splitEnabled

			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)

			// Registration order matters, and mirrors pkg/mimir/modules.go. Spin-off runs before
			// sharding so each spun-off subquery is sharded independently. Split-and-cache is a plan
			// pass registered before remote execution.
			if testCase.spinOffEnabled {
				planner.RegisterASTOptimizationPass(subqueryspinoff.NewOptimizationPass(mockSubquerySpinOffLimits{}, func(int64) int64 { return 1000 }, frontendsubqueryspinoff.Options{}, reg, logger))
			}
			planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(limits, 0, nil, nil, logger))

			if testCase.splitEnabled {
				planner.RegisterQueryPlanOptimizationPass(splitandcache.NewOptimizationPass(true, splitInterval, false, streamingpromql.NewStaticQueryLimitsProvider(), nil, logger))
			}
			planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

			engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			var (
				enqueuedMx  sync.Mutex
				enqueuedIDs []string
			)

			frontend, _ := setupFrontend(t, nil, func(f *Frontend, msg *schedulerpb.FrontendToScheduler) *schedulerpb.SchedulerToFrontend {
				if msg.Type != schedulerpb.ENQUEUE {
					return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.ERROR, Error: fmt.Sprintf("scheduler received unexpected message type: %v", msg.Type)}
				}

				enqueuedMx.Lock()
				enqueuedIDs = append(enqueuedIDs, msg.RootQueryID)
				enqueuedMx.Unlock()

				nodeIdx := requestedNodeIndex(t, msg)

				go func() {
					err := sendStreamingResponseWithErrorCapture(f, msg.UserID, msg.QueryID, nil, newSeriesMetadata(nodeIdx, false), newEvaluationCompleted(0, nil, nil))
					require.NoError(t, err)
				}()

				return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
			})

			cfg := Config{LookBackDelta: 7 * time.Minute}
			require.NoError(t, RegisterRemoteExecutionMaterializers(engine, frontend, cfg))

			expr, err := promqlext.NewPromQLParser().ParseExpr(testCase.expr)
			require.NoError(t, err)

			end := time.Now()
			var request querymiddleware.MetricsQueryRequest
			if testCase.instant {
				request = querymiddleware.NewPrometheusInstantQueryRequest("/api/v1/query", nil, timestamp.FromTime(end), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
			} else {
				request = querymiddleware.NewPrometheusRangeQueryRequest("/api/v1/query_range", nil, timestamp.FromTime(end.Add(-queryRange)), timestamp.FromTime(end), time.Hour.Milliseconds(), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
			}

			// Do is called with ctx directly, so the root query ID reaches the engine the same way it
			// does in production, where the transport handler puts it in the request context.
			handler := querymiddleware.NewEngineQueryRequestRoundTripperHandler(engine, codec, querymiddleware.RemoteExecutionOptions{}, logger)
			_, err = handler.Do(ctx, request)
			require.NoError(t, err)

			if testCase.spinOffEnabled {
				// Guards against the expression silently ceasing to qualify for spin-off, which would
				// leave this case testing sharding alone.
				require.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
					# HELP cortex_frontend_subquery_spinoff_successes_total Total number of queries the query-frontend successfully spun off subqueries from.
					# TYPE cortex_frontend_subquery_spinoff_successes_total counter
					cortex_frontend_subquery_spinoff_successes_total 1
				`), "cortex_frontend_subquery_spinoff_successes_total"))
			}

			enqueuedMx.Lock()
			defer enqueuedMx.Unlock()

			t.Logf("MQE fanned the query out into %d sub-requests", len(enqueuedIDs))
			require.Greater(t, len(enqueuedIDs), 1, "expected MQE to fan the query out into more than one sub-request, otherwise this test proves nothing")
			for i, id := range enqueuedIDs {
				require.Equal(t, rootQueryID, id, "sub-request %d of %d reported a different root query ID", i+1, len(enqueuedIDs))
			}

			subRequestCounts[name] = len(enqueuedIDs)
		})
	}

	// Guards against splitting being configured but inert: if the split pass stopped taking effect,
	// the paired cases would produce the same legs and still agree on the ID.
	require.Greater(t, subRequestCounts["sharding and splitting"], subRequestCounts["sharding only"],
		"splitting should add sub-requests on top of sharding (got %v)", subRequestCounts)
	require.Greater(t, subRequestCounts["sharding, subquery spin-off and splitting"], subRequestCounts["sharding and subquery spin-off"],
		"splitting should add sub-requests on top of spin-off and sharding (got %v)", subRequestCounts)
}

func TestMQEQueueReservation_OneReservationPerEvaluation(t *testing.T) {
	const queryRange = 72 * time.Hour
	const splitInterval = 24 * time.Hour

	for name, testCase := range map[string]struct {
		expr           string
		instant        bool
		spinOffEnabled bool
		querierError   bool
		oneGroup       bool
	}{
		"sharding and splitting": {
			expr: "sum(foo)",
		},
		"sharding, subquery spin-off and splitting": {
			expr:           "max_over_time(sum(rate(metric_a[1m]))[48h:1m])",
			instant:        true,
			spinOffEnabled: true,
		},
		"evaluation fails": {
			expr:         "sum(foo)",
			querierError: true,
		},
		"one group": {
			expr:     "foo",
			instant:  true,
			oneGroup: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			const maxParallelism = 2
			ctx := user.InjectOrgID(t.Context(), "the-user")
			ctx = querymiddleware.ContextWithParallelismLimiter(ctx, querymiddleware.NewParallelismLimiter(maxParallelism))
			ctx, cancel := context.WithTimeoutCause(ctx, 60*time.Second, errors.New("test timed out: this may indicate a deadlock somewhere"))
			defer cancel()

			codec := newTestCodec()
			logger := log.NewNopLogger()
			limits := &mockLimitedParallelismLimits{maxQueryParallelism: 4}
			reg := prometheus.NewPedanticRegistry()

			opts := streamingpromql.NewTestEngineOpts()
			opts.RangeQuerySplittingAndCaching.SplitEnabled = true

			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			if testCase.spinOffEnabled {
				planner.RegisterASTOptimizationPass(subqueryspinoff.NewOptimizationPass(mockSubquerySpinOffLimits{}, func(int64) int64 { return 1000 }, frontendsubqueryspinoff.Options{}, reg, logger))
			}
			planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(limits, 0, nil, nil, logger))
			planner.RegisterQueryPlanOptimizationPass(splitandcache.NewOptimizationPass(true, splitInterval, false, streamingpromql.NewStaticQueryLimitsProvider(), nil, logger))
			planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

			engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			scheduler := newReservationTestScheduler(t, true, nil)
			scheduler.replyFunc = func(f *Frontend, msg *schedulerpb.FrontendToScheduler) *schedulerpb.SchedulerToFrontend {
				if msg.Type == schedulerpb.ENQUEUE {
					nodeIdx := requestedNodeIndex(t, msg)
					resp := []*frontendv2pb.QueryResultStreamRequest{newSeriesMetadata(nodeIdx, false), newEvaluationCompleted(0, nil, nil)}
					if testCase.querierError {
						resp = []*frontendv2pb.QueryResultStreamRequest{newErrorMessage(mimirpb.QUERY_ERROR_TYPE_INTERNAL, "querier failed")}
					}
					go func() {
						err := sendStreamingResponseWithErrorCapture(f, msg.UserID, msg.QueryID, nil, resp...)
						// After the evaluation fails, the frontend can stop reading the other sub-requests.
						if !testCase.querierError {
							assert.NoError(t, err)
						}
					}()
				}
				return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
			}
			frontend := setupReservationFrontend(t, nil, nil, scheduler)

			cfg := Config{LookBackDelta: 7 * time.Minute, QueueReservationEnabled: true}
			require.NoError(t, RegisterRemoteExecutionMaterializers(engine, frontend, cfg))

			expr, err := promqlext.NewPromQLParser().ParseExpr(testCase.expr)
			require.NoError(t, err)

			end := time.Now()
			var request querymiddleware.MetricsQueryRequest
			if testCase.instant {
				request = querymiddleware.NewPrometheusInstantQueryRequest("/api/v1/query", nil, timestamp.FromTime(end), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
			} else {
				request = querymiddleware.NewPrometheusRangeQueryRequest("/api/v1/query_range", nil, timestamp.FromTime(end.Add(-queryRange)), timestamp.FromTime(end), time.Hour.Milliseconds(), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
			}

			handler := querymiddleware.NewEngineQueryRequestRoundTripperHandler(engine, codec, querymiddleware.RemoteExecutionOptions{QueueReservationEnabled: true}, logger)
			_, err = handler.Do(ctx, request)
			if testCase.oneGroup {
				require.NoError(t, err)
				enqueues := scheduler.messages(schedulerpb.ENQUEUE)
				require.Len(t, enqueues, 1)
				require.Empty(t, enqueues[0].ReservationID, "an evaluation with one group must use the plain path")
				require.Empty(t, scheduler.messages(schedulerpb.RESERVE))
				require.Empty(t, scheduler.completes())
				require.Empty(t, scheduler.aborts())
				return
			}

			reserves := scheduler.messages(schedulerpb.RESERVE)
			require.Len(t, reserves, 1, "one MQE evaluation must send one reservation")
			for _, m := range scheduler.messages(schedulerpb.ENQUEUE) {
				require.Equal(t, reserves[0].ReservationID, m.ReservationID)
			}

			if testCase.querierError {
				require.ErrorContains(t, err, "querier failed")
				require.Eventually(t, func() bool {
					return slices.Equal([]string{reserves[0].ReservationID}, scheduler.aborts())
				}, time.Second, 10*time.Millisecond)
				require.Empty(t, scheduler.completes(), "the evaluation failed, so the reservation must abort and not complete")
				return
			}

			require.NoError(t, err)
			enqueues := scheduler.messages(schedulerpb.ENQUEUE)
			require.Greater(t, len(enqueues), 1, "expected MQE to fan the query out into more than one sub-request, otherwise this test proves nothing")
			require.Equal(t, uint64(min(maxParallelism, len(enqueues))), reserves[0].Slots)
			require.Eventually(t, func() bool {
				return slices.Equal([]string{reserves[0].ReservationID}, scheduler.completes())
			}, time.Second, 10*time.Millisecond)
			require.Empty(t, scheduler.aborts(), "the evaluation succeeded, so the reservation must complete and not abort")
		})
	}
}

type mockSubquerySpinOffLimits struct{}

func (mockSubquerySpinOffLimits) SubquerySpinOffEnabled(string) bool { return true }

// A query-scheduler that stops cancels all the sub-requests that it dispatched for a root query.
// The replies arrive at different times, on different connections, and in any order.
// The error of the first shard that MQE reads fails the root query, once.
// The retry middleware then runs the whole root query again, once for all the failures.
// newRetryMiddleware is not exported, so the test runs the root query a second time in its place.
func TestRemoteExecution_ManyQuerierFailuresFailRootQueryOnce(t *testing.T) {
	const (
		maxQueryParallelism = 8
		// The mock limits give 3 x 8 = 24 shards, and sharding rounds that up to the next power of two.
		subRequestsPerRun   = 32
		querierCancelled    = "context canceled: querier worker context cancelled"
		querierDisconnected = "failed to receive response from querier 'querier-1': querier disconnected ungracefully"
		rewrittenCancel     = "query cancelled in the querier, although the caller did not cancel it: " + querierCancelled
		rootQueryID         = "8d0f5c2e-3b7a-4c1d-9e6f-2a4b7c9d1e3f"
	)

	cancel := func(int64) []*frontendv2pb.QueryResultStreamRequest {
		return []*frontendv2pb.QueryResultStreamRequest{newErrorMessage(mimirpb.QUERY_ERROR_TYPE_CANCELED, querierCancelled)}
	}
	// The query-scheduler forwards this error when the stream to a querier fails.
	disconnected := func(int64) []*frontendv2pb.QueryResultStreamRequest {
		return []*frontendv2pb.QueryResultStreamRequest{newErrorMessage(mimirpb.QUERY_ERROR_TYPE_INTERNAL, querierDisconnected)}
	}
	succeed := func(nodeIdx int64) []*frontendv2pb.QueryResultStreamRequest {
		return []*frontendv2pb.QueryResultStreamRequest{newSeriesMetadata(nodeIdx, false), newEvaluationCompleted(0, nil, nil)}
	}

	// Each first-run reply waits until maxQueryParallelism sub-requests are in flight, then waits its delay.
	// i counts the sub-requests of the first run from 1, in enqueue order.
	testCases := map[string]struct {
		firstRunReply func(i int64) (reply func(nodeIdx int64) []*frontendv2pb.QueryResultStreamRequest, delay time.Duration)
		expectedErrs  []string
	}{
		"all in-flight sub-requests cancelled at once": {
			firstRunReply: func(int64) (func(int64) []*frontendv2pb.QueryResultStreamRequest, time.Duration) {
				return cancel, 0
			},
			expectedErrs: []string{rewrittenCancel},
		},
		"cancellations spread over time, latest sub-request first": {
			firstRunReply: func(i int64) (func(int64) []*frontendv2pb.QueryResultStreamRequest, time.Duration) {
				return cancel, time.Duration(max(maxQueryParallelism-i, 0)) * 2 * time.Millisecond
			},
			expectedErrs: []string{rewrittenCancel},
		},
		"some sub-requests succeed before the cancellations": {
			firstRunReply: func(i int64) (func(int64) []*frontendv2pb.QueryResultStreamRequest, time.Duration) {
				if i%2 == 1 {
					return succeed, 0
				}
				return cancel, 5 * time.Millisecond
			},
			expectedErrs: []string{rewrittenCancel},
		},
		// This case describes the behaviour.
		// It does not test the fix, because the query-scheduler error is already retryable.
		"query-scheduler error first, then cancellations": {
			firstRunReply: func(i int64) (func(int64) []*frontendv2pb.QueryResultStreamRequest, time.Duration) {
				if i%2 == 1 {
					return disconnected, 0
				}
				return cancel, 5 * time.Millisecond
			},
			// MQE reads the shards in order.
			// The root query fails with the error of the first shard that MQE reads.
			// That is not always the error that arrives first.
			expectedErrs: []string{querierDisconnected, rewrittenCancel},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := user.InjectOrgID(t.Context(), "the-user")
			ctx = rootqueryid.ContextWithID(ctx, rootQueryID)
			ctx = querymiddleware.ContextWithParallelismLimiter(ctx, querymiddleware.NewParallelismLimiter(maxQueryParallelism))
			ctx, cancelCtx := context.WithTimeoutCause(ctx, 20*time.Second, errors.New("test timed out: this may indicate a deadlock somewhere"))
			defer cancelCtx()

			logger := log.NewNopLogger()
			limits := &mockLimitedParallelismLimits{maxQueryParallelism: maxQueryParallelism}

			opts := streamingpromql.NewTestEngineOpts()
			planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(limits, 0, nil, nil, logger))
			planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())

			engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			var (
				firstRun         = atomic.NewBool(true)
				enqueued         = atomic.NewInt64(0)
				allInFlight      = make(chan struct{})
				closeAllInFlight sync.Once
				sends            sync.WaitGroup
				sendErrs         = make(chan error, 1000)
				firstRunSends    sync.WaitGroup
				firstRunSendErrs = make(chan error, 1000)

				idsMx        sync.Mutex
				queryIDs     = map[bool][]uint64{} // By first run.
				rootQueryIDs []string
			)

			frontend, _ := setupFrontend(t, nil, func(f *Frontend, msg *schedulerpb.FrontendToScheduler) *schedulerpb.SchedulerToFrontend {
				if msg.Type != schedulerpb.ENQUEUE {
					// After the root query fails, the query-frontend cancels the other sub-requests.
					return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
				}

				i := enqueued.Inc()
				nodeIdx := requestedNodeIndex(t, msg)
				isFirstRun := firstRun.Load()

				idsMx.Lock()
				queryIDs[isFirstRun] = append(queryIDs[isFirstRun], msg.QueryID)
				rootQueryIDs = append(rootQueryIDs, msg.RootQueryID)
				idsMx.Unlock()

				if !isFirstRun {
					sends.Go(func() {
						sendErrs <- sendStreamingResponseWithErrorCapture(f, msg.UserID, msg.QueryID, nil, succeed(nodeIdx)...)
					})
					return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
				}

				if i == maxQueryParallelism {
					closeAllInFlight.Do(func() { close(allInFlight) })
				}
				reply, delay := testCase.firstRunReply(i)
				firstRunSends.Go(func() {
					select {
					case <-allInFlight:
					case <-ctx.Done():
						return
					}
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						return
					}
					// After the root query fails, the query-frontend drops the other sub-requests.
					// A reply for a dropped sub-request then fails.
					// It gets FailedPrecondition when the request is gone, or Canceled when the query-frontend closes the stream during the reply.
					// The test does not need those replies.
					err := sendStreamingResponseWithErrorCapture(f, msg.UserID, msg.QueryID, nil, reply(nodeIdx)...)
					if code := status.Code(err); code != codes.FailedPrecondition && code != codes.Canceled {
						firstRunSendErrs <- err
					}
				})
				return &schedulerpb.SchedulerToFrontend{Status: schedulerpb.OK}
			})

			require.NoError(t, RegisterRemoteExecutionMaterializers(engine, frontend, Config{LookBackDelta: 7 * time.Minute}))

			expr, err := promqlext.NewPromQLParser().ParseExpr("sum(foo)")
			require.NoError(t, err)
			request := querymiddleware.NewPrometheusInstantQueryRequest("/api/v1/query", nil, timestamp.FromTime(time.Now()), 5*time.Minute, expr, requestoptions.Options{}, nil, "", nil)
			handler := querymiddleware.NewEngineQueryRequestRoundTripperHandler(engine, newTestCodec(), querymiddleware.RemoteExecutionOptions{}, logger)

			_, err = handler.Do(ctx, request)
			require.Error(t, err)
			require.Contains(t, testCase.expectedErrs, err.Error())
			var apiErr *apierror.APIError
			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, apierror.TypeInternal, apiErr.Type)
			// The retry middleware retries an error only if it is a retryable API error and not a cancellation.
			require.True(t, apierror.IsRetryableAPIError(err))
			require.NotErrorIs(t, err, context.Canceled)
			require.GreaterOrEqual(t, enqueued.Load(), int64(maxQueryParallelism))

			// Wait until the sub-requests of the first run end, so that the second run counts only its own.
			require.Eventually(t, func() bool {
				return promtest.ToFloat64(frontend.inflightRequestCount) == 0
			}, 5*time.Second, 10*time.Millisecond)
			firstRunSends.Wait()
			close(firstRunSendErrs)
			for err := range firstRunSendErrs {
				require.NoError(t, err)
			}

			// In place of the retry middleware, run the whole root query again.
			firstRun.Store(false)
			enqueued.Store(0)
			_, err = handler.Do(ctx, request)
			require.NoError(t, err)
			sends.Wait()
			close(sendErrs)
			for err := range sendErrs {
				require.NoError(t, err)
			}
			require.Equal(t, int64(subRequestsPerRun), enqueued.Load())

			idsMx.Lock()
			defer idsMx.Unlock()
			// The retry middleware passes the same context to each attempt, as this test does.
			// So each sub-request of the second run keeps the root query ID.
			for _, id := range rootQueryIDs {
				require.Equal(t, rootQueryID, id)
			}
			// Each sub-request of the second run gets a new query ID.
			// So a late reply from the first run cannot reach a sub-request of the second run.
			require.Len(t, queryIDs[false], subRequestsPerRun)
			for _, id := range queryIDs[false] {
				require.NotContains(t, queryIDs[true], id)
			}
		})
	}
}

func TestRemoteExecutionGroupEvaluator_RegisterAfterSealFails(t *testing.T) {
	ctx := t.Context()
	scope := querymiddleware.NewRemoteExecutionEvaluationScope()
	defer scope.Close(false)
	ctx = querymiddleware.ContextWithRemoteExecutionEvaluationScope(ctx, scope)

	member, err := scope.Register()
	require.NoError(t, err)
	member.SealAndReserve(func(int) querymiddleware.RemoteExecutionReservation { return nil })

	memoryConsumptionTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	group := NewRemoteExecutionGroupEvaluator(&mockFrontend{}, Config{QueueReservationEnabled: true}, log.NewNopLogger(), true, &planning.QueryParameters{}, memoryConsumptionTracker)
	_, err = group.CreateScalarExecution(ctx, createDummyNode(), types.NewInstantQueryTimeRange(time.Now()))
	require.EqualError(t, err, "remote execution group registered after the evaluation scope was sealed")
}

// newShardResponseMessages returns the response of one shard of sum(foo): seriesPerShard series
// with the value 1, then the completion of the evaluation.
func newShardResponseMessages(evaluateRequest *querierpb.EvaluateQueryRequest, seriesPerShard int, timestamp int64) ([]*frontendv2pb.QueryResultStreamRequest, error) {
	if len(evaluateRequest.Nodes) != 1 {
		return nil, fmt.Errorf("expected one node in the request, got %d", len(evaluateRequest.Nodes))
	}
	nodeIndex := evaluateRequest.Nodes[0].NodeIndex

	series := make([]labels.Labels, 0, seriesPerShard)
	msgs := make([]*frontendv2pb.QueryResultStreamRequest, 0, seriesPerShard+2)
	for i := range seriesPerShard {
		series = append(series, labels.FromStrings("node", strconv.FormatInt(nodeIndex, 10), "series", strconv.Itoa(i)))
	}
	msgs = append(msgs, newSeriesMetadata(nodeIndex, false, series...))
	for range seriesPerShard {
		msgs = append(msgs, newInstantVectorSeriesData(nodeIndex, []promql.FPoint{{T: timestamp, F: 1}}, nil))
	}
	msgs = append(msgs, newEvaluationCompleted(0, nil, nil))

	return msgs, nil
}

// newShardingTestEngine returns an engine that shards sum(foo), and sends each shard to frontend.
func newShardingTestEngine(t *testing.T, frontend ProtobufFrontend, cfg Config, maxQueryParallelism int) *streamingpromql.Engine {
	limits := &mockLimitedParallelismLimits{maxQueryParallelism: maxQueryParallelism}
	opts := streamingpromql.NewTestEngineOpts()
	planner, err := streamingpromql.NewQueryPlannerWithoutOptimizationPasses(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	planner.RegisterQueryPlanOptimizationPass(remoteexec.NewOptimizationPass())
	planner.RegisterASTOptimizationPass(sharding.NewOptimizationPass(limits, 0, nil, nil, log.NewNopLogger()))

	engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)
	require.NoError(t, RegisterRemoteExecutionMaterializers(engine, frontend, cfg))

	return engine
}

// slotLimitedFrontend models queriers with a fixed number of slots, and no buffering between the
// querier and the query-frontend: a sub-request holds its slot until the query-frontend has read
// the last message of its response.
type slotLimitedFrontend struct {
	slots        chan struct{}
	seriesPerLeg int
	timestamp    int64
	requestCount atomic.Int64
}

func (f *slotLimitedFrontend) DoProtobufRequest(ctx context.Context, req proto.Message, _, _ time.Time) (ResponseStream, error) {
	msgs, err := newShardResponseMessages(req.(*querierpb.EvaluateQueryRequest), f.seriesPerLeg, f.timestamp)
	if err != nil {
		return nil, err
	}
	f.requestCount.Inc()

	stream := &slotLimitedResponseStream{frontend: f, msgs: msgs, acquired: make(chan struct{}), closed: make(chan struct{})}
	member := querymiddleware.RemoteExecutionEvaluationMemberFromContext(ctx)
	go func() {
		// Like the query-frontend, report the start when a querier takes the request, or when the
		// request ends before a querier takes it.
		if member != nil {
			defer member.Started()
		}

		select {
		case f.slots <- struct{}{}:
			close(stream.acquired)
		case <-stream.closed:
		case <-ctx.Done():
		}
	}()

	return stream, nil
}

type slotLimitedResponseStream struct {
	frontend    *slotLimitedFrontend
	msgs        []*frontendv2pb.QueryResultStreamRequest
	acquired    chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
	releaseOnce sync.Once
}

func (s *slotLimitedResponseStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	select {
	case <-s.acquired:
	case <-s.closed:
		return nil, errStreamClosed
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}

	if len(s.msgs) == 0 {
		return nil, errEndOfStream
	}

	msg := s.msgs[0]
	s.msgs = s.msgs[1:]

	if len(s.msgs) == 0 {
		s.release()
	}

	return msg, nil
}

func (s *slotLimitedResponseStream) release() {
	s.releaseOnce.Do(func() { <-s.frontend.slots })
}

func (s *slotLimitedResponseStream) Close() {
	s.closeOnce.Do(func() { close(s.closed) })

	select {
	case <-s.acquired:
		s.release()
	default:
	}
}

func TestRemoteExecution_ShardedQueryWithMoreShardsThanQuerierSlots(t *testing.T) {
	const querierSlots = 2
	const seriesPerLeg = 4

	for _, stopEagerLoadingAfterStart := range []bool{false, true} {
		t.Run(fmt.Sprintf("stop eager loading after start=%v", stopEagerLoadingAfterStart), func(t *testing.T) {
			ts := time.Now().Truncate(time.Second)
			frontend := &slotLimitedFrontend{slots: make(chan struct{}, querierSlots), seriesPerLeg: seriesPerLeg, timestamp: timestamp.FromTime(ts)}
			cfg := Config{LookBackDelta: 7 * time.Minute, RemoteExecutionStopEagerLoadingAfterStart: stopEagerLoadingAfterStart}
			engine := newShardingTestEngine(t, frontend, cfg, querierSlots)

			ctx := user.InjectOrgID(t.Context(), "the-user")
			ctx, cancel := context.WithTimeoutCause(ctx, 20*time.Second, errors.New("test timed out: this may indicate a deadlock somewhere"))
			defer cancel()
			ctx = querymiddleware.ContextWithRemoteExecutionEvaluationScope(ctx, querymiddleware.NewRemoteExecutionEvaluationScope())

			q, err := engine.NewInstantQuery(ctx, nil, nil, "sum(foo)", ts)
			require.NoError(t, err)
			defer q.Close()

			res := q.Exec(ctx)
			require.NoError(t, res.Err)

			vector, err := res.Vector()
			require.NoError(t, err)
			require.Len(t, vector, 1)

			// Every shard of sum(foo) returns seriesPerLeg series with the value 1.
			shards := frontend.requestCount.Load()
			require.Greater(t, shards, int64(querierSlots), "the query must have more shards than querier slots to exercise the deadlock")
			require.Equal(t, float64(shards*seriesPerLeg), vector[0].F)
		})
	}
}

// startGatedFrontend returns the first message of each response at once. It returns the second
// message only when every group of the evaluation has started, and the later messages only when
// the test closes release. It counts the calls to Next that wait for release.
type startGatedFrontend struct {
	allStarted     <-chan struct{}
	release        chan struct{}
	seriesPerShard int
	timestamp      int64
	requestCount   atomic.Int64
	heldReads      atomic.Int64
}

func (f *startGatedFrontend) DoProtobufRequest(ctx context.Context, req proto.Message, _, _ time.Time) (ResponseStream, error) {
	msgs, err := newShardResponseMessages(req.(*querierpb.EvaluateQueryRequest), f.seriesPerShard, f.timestamp)
	if err != nil {
		return nil, err
	}
	f.requestCount.Inc()

	// A querier takes every request at once, so the request reports its start, as the query-frontend does.
	if member := querymiddleware.RemoteExecutionEvaluationMemberFromContext(ctx); member != nil {
		member.Started()
	}

	return &startGatedResponseStream{frontend: f, msgs: msgs, closed: make(chan struct{})}, nil
}

type startGatedResponseStream struct {
	frontend  *startGatedFrontend
	msgs      []*frontendv2pb.QueryResultStreamRequest
	read      int
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *startGatedResponseStream) Next(ctx context.Context) (*frontendv2pb.QueryResultStreamRequest, error) {
	var gate <-chan struct{}
	switch {
	case s.read == 1:
		gate = s.frontend.allStarted
	case s.read >= 2:
		gate = s.frontend.release
		select {
		case <-gate:
		default:
			s.frontend.heldReads.Inc()
		}
	}

	if gate != nil {
		select {
		case <-gate:
		case <-s.closed:
			return nil, errStreamClosed
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}

	if s.read >= len(s.msgs) {
		return nil, errEndOfStream
	}

	msg := s.msgs[s.read]
	s.read++
	return msg, nil
}

func (s *startGatedResponseStream) Close() {
	s.closeOnce.Do(func() { close(s.closed) })
}

func TestRemoteExecution_ShardedQueryStopsEagerLoadingWhenEveryShardHasStarted(t *testing.T) {
	const maxQueryParallelism = 4
	const seriesPerShard = 4

	ctx := user.InjectOrgID(t.Context(), "the-user")
	ctx, cancel := context.WithTimeoutCause(ctx, 20*time.Second, errors.New("test timed out: this may indicate a deadlock somewhere"))
	defer cancel()

	// The test registers its own group, which has already started, to observe when every shard has started.
	scope := querymiddleware.NewRemoteExecutionEvaluationScope()
	observer, err := scope.Register()
	require.NoError(t, err)
	observer.Started()
	ctx = querymiddleware.ContextWithRemoteExecutionEvaluationScope(ctx, scope)

	ts := time.Now().Truncate(time.Second)
	frontend := &startGatedFrontend{allStarted: observer.AllStarted(), release: make(chan struct{}), seriesPerShard: seriesPerShard, timestamp: timestamp.FromTime(ts)}
	cfg := Config{LookBackDelta: 7 * time.Minute, RemoteExecutionStopEagerLoadingAfterStart: true}
	engine := newShardingTestEngine(t, frontend, cfg, maxQueryParallelism)

	q, err := engine.NewInstantQuery(ctx, nil, nil, "sum(foo)", ts)
	require.NoError(t, err)
	defer q.Close()

	results := make(chan *promql.Result, 1)
	go func() { results <- q.Exec(ctx) }()

	// The evaluation reads the shards one after the other, so it waits for release in the first shard
	// that it reads. A shard that still eagerly loads its response also waits for release.
	require.Eventually(t, func() bool { return frontend.heldReads.Load() >= 1 }, 10*time.Second, time.Millisecond, "the evaluation should wait for the third message of a shard")
	require.Never(t, func() bool { return frontend.heldReads.Load() > 1 }, 100*time.Millisecond, time.Millisecond, "only the evaluation should read a shard after every shard has started")
	close(frontend.release)

	res := <-results
	require.NoError(t, res.Err)
	vector, err := res.Vector()
	require.NoError(t, err)
	require.Len(t, vector, 1)

	shards := frontend.requestCount.Load()
	require.Greater(t, shards, int64(1), "the query must have more than one shard to have more than one eagerly loaded group")
	require.Equal(t, float64(shards*seriesPerShard), vector[0].F)
}
