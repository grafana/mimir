// SPDX-License-Identifier: AGPL-3.0-only

package cost

import (
	"context"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/test"
)

func TestSamplingRequestMatchers(t *testing.T) {
	in := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "up"),
		labels.MustNewMatcher(labels.MatchNotEqual, "instance", "a"),
		labels.MustNewMatcher(labels.MatchRegexp, "job", "a|b"),
		labels.MustNewMatcher(labels.MatchNotRegexp, "cluster", "c.*"),
	}
	req, err := NewRequest(100, 200, true, in)
	require.NoError(t, err)
	require.Equal(t, &SamplingRequest{
		Start: 100, End: 200, SkipHistogramBuckets: true,
		Matchers: []Matcher{
			{Type: EQUAL, Name: "__name__", Value: "up"},
			{Type: NOT_EQUAL, Name: "instance", Value: "a"},
			{Type: REGEX_MATCH, Name: "job", Value: "a|b"},
			{Type: REGEX_NO_MATCH, Name: "cluster", Value: "c.*"},
		},
	}, req)

	data, err := req.Marshal()
	require.NoError(t, err)
	var decoded SamplingRequest
	require.NoError(t, decoded.Unmarshal(data))
	out, err := decoded.Validate()
	require.NoError(t, err)
	require.Len(t, out, len(in))
	for i := range in {
		require.Equal(t, in[i].String(), out[i].String())
	}
}

func TestSamplingRequestValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		req     *SamplingRequest
		wantErr string
	}{
		"nil":                 {req: nil, wantErr: "invalid sampling time range"},
		"reversed time range": {req: &SamplingRequest{Start: 2, End: 1, Matchers: []Matcher{{Name: "a"}}}, wantErr: "invalid sampling time range"},
		"no matchers":         {req: &SamplingRequest{End: 1}, wantErr: "sampling requires at least one matcher"},
		"unknown type":        {req: &SamplingRequest{Matchers: []Matcher{{Type: 99, Name: "a"}}}, wantErr: "invalid sampling matcher type 99"},
		"invalid regexp":      {req: &SamplingRequest{Matchers: []Matcher{{Type: REGEX_MATCH, Name: "a", Value: "("}}}, wantErr: "invalid sampling matcher: error parsing regexp: missing closing ): `(`"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := tc.req.Validate()
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func floatChunk(t *testing.T, step int64, values ...float64) chunkenc.Chunk {
	t.Helper()
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	require.NoError(t, err)
	for i, v := range values {
		app.Append(0, int64(i)*step, v)
	}
	return c
}

func TestSamplingObserveFloat(t *testing.T) {
	c := floatChunk(t, 15000, 1, 2, 3, 4, 5)
	res := &SamplingResponse{}
	ok, err := res.Observe(t.Context(), chunks.Meta{MinTime: 0, MaxTime: 60000, Chunk: c}, &SamplingRequest{Start: 0, End: 60000})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, &SamplingResponse{
		Intervals: 4, IntervalMilliseconds: 60000,
		Points: 1, PointCost: 1,
		ChunksExamined: 1, ChunkBytes: uint64(len(c.Bytes())),
	}, res)
}

func TestSamplingObserveOutsideWindowOrStale(t *testing.T) {
	for name, tc := range map[string]struct {
		chunk chunkenc.Chunk
		req   *SamplingRequest
	}{
		"after window":  {chunk: floatChunk(t, 15000, 1, 2), req: &SamplingRequest{Start: 30000, End: 60000}},
		"before window": {chunk: floatChunk(t, 15000, 1, 2), req: &SamplingRequest{Start: -10, End: -1}},
		"stale marker":  {chunk: floatChunk(t, 15000, math.Float64frombits(value.StaleNaN), 2), req: &SamplingRequest{End: 60000}},
	} {
		t.Run(name, func(t *testing.T) {
			res := &SamplingResponse{}
			ok, err := res.Observe(t.Context(), chunks.Meta{MaxTime: 15000, Chunk: tc.chunk}, tc.req)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, uint64(1), res.ChunksExamined, "reading the chunk still counts against the budget")
			require.Zero(t, res.Points)
			require.Zero(t, res.Intervals)
		})
	}
}

func TestSamplingObserveHistogram(t *testing.T) {
	h := test.GenerateTestFloatHistogram(20)
	c := chunkenc.NewFloatHistogramChunk()
	app, err := c.Appender()
	require.NoError(t, err)
	_, _, _, err = app.AppendFloatHistogram(nil, 0, 0, h, false)
	require.NoError(t, err)

	full := &SamplingResponse{}
	ok, err := full.Observe(t.Context(), chunks.Meta{Chunk: c}, &SamplingRequest{End: 60000})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, float64((h.Size()+8)/16), full.PointCost)

	stats := &SamplingResponse{}
	ok, err = stats.Observe(t.Context(), chunks.Meta{Chunk: c}, &SamplingRequest{End: 60000, SkipHistogramBuckets: true})
	require.NoError(t, err)
	require.True(t, ok)
	require.Positive(t, stats.PointCost)
	require.Less(t, stats.PointCost, full.PointCost)
}

type samplingUndecodableChunk struct {
	chunkenc.Chunk
	data []byte
}

func (c *samplingUndecodableChunk) Bytes() []byte { return c.data }

func TestSamplingObserveBudgets(t *testing.T) {
	t.Run("oversized chunk", func(t *testing.T) {
		res := &SamplingResponse{ChunkBytes: MaxChunkBytes - 10}
		ok, err := res.Observe(t.Context(), chunks.Meta{Chunk: &samplingUndecodableChunk{data: make([]byte, 11)}}, &SamplingRequest{})
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, &SamplingResponse{ChunkBytes: MaxChunkBytes - 10}, res, "a rejected chunk must not be decoded or counted")
	})
	t.Run("chunk count", func(t *testing.T) {
		res := &SamplingResponse{ChunksExamined: MaxChunks}
		require.False(t, res.HasBudget())
		ok, err := res.Observe(t.Context(), chunks.Meta{Chunk: floatChunk(t, 1, 1)}, &SamplingRequest{End: 1})
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, uint64(MaxChunks), res.ChunksExamined)
	})
	t.Run("bytes exhausted", func(t *testing.T) {
		require.False(t, (&SamplingResponse{ChunkBytes: MaxChunkBytes}).HasBudget())
		require.True(t, (&SamplingResponse{ChunkBytes: MaxChunkBytes - 1, ChunksExamined: MaxChunks - 1}).HasBudget())
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		res := &SamplingResponse{}
		_, err := res.Observe(ctx, chunks.Meta{Chunk: floatChunk(t, 1, 1)}, &SamplingRequest{End: 1})
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, res.ChunksExamined)
	})
}

func TestSamplingResponseValidateMergeStatistics(t *testing.T) {
	for name, invalid := range map[string]*SamplingResponse{
		"nil":                     nil,
		"too many series":         {SeriesExamined: MaxSeries + 1},
		"too many chunks":         {ChunksExamined: MaxChunks + 1},
		"too many chunk bytes":    {ChunkBytes: MaxChunkBytes + 1},
		"points exceed chunks":    {ChunksExamined: 1, Points: 2, PointCost: 2},
		"NaN point cost":          {ChunksExamined: 1, Points: 1, PointCost: math.NaN()},
		"Inf interval":            {Intervals: 1, IntervalMilliseconds: math.Inf(1)},
		"negative point cost":     {ChunksExamined: 1, Points: 1, PointCost: -1},
		"negative interval":       {Intervals: 1, IntervalMilliseconds: -1},
		"cost without points":     {PointCost: 1},
		"interval without counts": {IntervalMilliseconds: 1000},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, invalid.Validate())
		})
	}

	res := &SamplingResponse{
		Intervals: 2, IntervalMilliseconds: 30000,
		Points: 2, PointCost: 4,
		SeriesExamined: 2, ChunksExamined: 2, ChunkBytes: 128,
		Warnings:        []string{"w1"},
		AvailableBlocks: []string{"b1"},
	}
	require.NoError(t, res.Validate())
	res.Merge(nil)
	res.Merge(&SamplingResponse{
		Intervals: 1, IntervalMilliseconds: 30000,
		Points: 1, PointCost: 2,
		SeriesExamined: 1, ChunksExamined: 1, ChunkBytes: 64,
		Warnings:        []string{"w2"},
		AvailableBlocks: []string{"b2"},
	})
	stats, warnings, err := res.Statistics()
	require.NoError(t, err)
	require.Equal(t, storage.CostSamplingStats{IntervalMilliseconds: 20000, AveragePointCost: 2}, stats)
	warnStrings, _ := warnings.AsStrings("", 0, 0)
	require.Equal(t, []string{"w1", "w2"}, warnStrings)
	require.Equal(t, []string{"b1", "b2"}, res.AvailableBlocks)

	res.Merge(&SamplingResponse{Unsupported: true})
	_, warnings, err = res.Statistics()
	require.ErrorIs(t, err, storage.ErrCostSamplingUnsupported)
	warnStrings, _ = warnings.AsStrings("", 0, 0)
	require.Equal(t, []string{"w1", "w2"}, warnStrings)

	emptyStats, emptyWarnings, err := (*SamplingResponse)(nil).Statistics()
	require.NoError(t, err)
	require.Empty(t, emptyWarnings)
	require.Equal(t, storage.CostSamplingStats{}, emptyStats)
}
