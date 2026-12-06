// SPDX-License-Identifier: AGPL-3.0-only

package functions

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	model_timestamp "github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestFilterInfoInnerMatchers(t *testing.T) {
	matchers := types.Matchers{
		{Type: labels.MatchRegexp, Name: model.MetricNameLabel, Value: "metric_total"},
		{Type: labels.MatchRegexp, Name: "cluster", Value: "one"},
		{Type: labels.MatchRegexp, Name: "data", Value: "info"},
	}

	testCases := map[string]struct {
		dataLabelMatchers types.Matchers
		expected          types.Matchers
	}{
		"unconstrained data labels": {
			dataLabelMatchers: types.Matchers{{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"}},
			expected:          nil,
		},
		"explicit data label": {
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
				{Type: labels.MatchRegexp, Name: "data", Value: ".+"},
			},
			expected: types.Matchers{
				{Type: labels.MatchRegexp, Name: model.MetricNameLabel, Value: "metric_total"},
				{Type: labels.MatchRegexp, Name: "cluster", Value: "one"},
			},
		},
		"multiple explicit data labels": {
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchRegexp, Name: "cluster", Value: ".+"},
				{Type: labels.MatchRegexp, Name: "data", Value: ".+"},
			},
			expected: types.Matchers{{Type: labels.MatchRegexp, Name: model.MetricNameLabel, Value: "metric_total"}},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, testCase.expected, filterInfoInnerMatchers(matchers, testCase.dataLabelMatchers))
		})
	}
}

func TestInfoFunction_SignatureKey(t *testing.T) {
	testCases := map[string]struct {
		input    labels.Labels
		expected labels.Labels
	}{
		"metric name and other labels are not included": {
			input:    labels.FromStrings("__name__", "metric", "env", "prod", "instance", "a", "job", "1", "zone", "z"),
			expected: labels.FromStrings("instance", "a", "job", "1"),
		},
		"only instance": {
			input:    labels.FromStrings("__name__", "metric", "instance", "a"),
			expected: labels.FromStrings("instance", "a"),
		},
		"only job": {
			input:    labels.FromStrings("__name__", "metric", "job", "1"),
			expected: labels.FromStrings("job", "1"),
		},
		"no identifying labels": {
			input:    labels.FromStrings("__name__", "metric", "env", "prod"),
			expected: labels.EmptyLabels(),
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			f := &InfoFunction{sigBuf: make([]byte, 0, types.LabelBytesBufferSize)}
			// Signatures are used as map keys, so compare them as strings.
			require.Equal(t, string(testCase.expected.Bytes(nil)), string(f.signatureKey(testCase.input)))
		})
	}
}

func TestInfoGroupWalker(t *testing.T) {
	targetInfo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod")
	updatedTargetInfo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "staging")
	buildInfo := labels.FromStrings("__name__", "build_info", "instance", "a", "job", "1", "version", "1")

	// samples returns info series samples at the given timestamps, with original sample timestamps (in seconds, as
	// returned by the info selector) of t/1000 - lag.
	samples := func(lag int64, ts ...int64) []promql.FPoint {
		points := make([]promql.FPoint, 0, len(ts))
		for _, t := range ts {
			points = append(points, promql.FPoint{T: t, F: float64(t/1000 - lag)})
		}
		return points
	}

	type step struct {
		t         int64
		changed   bool
		labelSets []labels.Labels // Only checked if changed.
	}

	testCases := map[string]struct {
		series        []infoSeries
		metricCount   int
		expectedSteps []step
		expectedError string
	}{
		"one series": {
			series:      []infoSeries{{labels: targetInfo, metricIndex: 0, floats: samples(0, 1000, 2000, 3000)}},
			metricCount: 1,
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfo}},
				{t: 2000},
				{t: 3000},
			},
		},
		"one series with a gap": {
			series:      []infoSeries{{labels: targetInfo, metricIndex: 0, floats: samples(0, 1000, 5000)}},
			metricCount: 1,
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfo}},
				{t: 5000},
			},
		},
		"series of the same info metric at the same timestamps: newest original timestamp is used": {
			series: []infoSeries{
				{labels: targetInfo, metricIndex: 0, floats: samples(1, 1000, 2000, 3000)},
				{labels: updatedTargetInfo, metricIndex: 0, floats: samples(0, 2000, 3000, 4000)},
			},
			metricCount: 1,
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfo}},
				{t: 2000, changed: true, labelSets: []labels.Labels{updatedTargetInfo}},
				{t: 3000},
				{t: 4000},
			},
		},
		"series of the same info metric with the same original timestamp": {
			series: []infoSeries{
				{labels: targetInfo, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: updatedTargetInfo, metricIndex: 0, floats: samples(0, 2000)},
			},
			metricCount: 1,
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfo}},
			},
			expectedError: `found duplicate series for info metric: existing {__name__="target_info", env="prod", instance="a", job="1"}, new {__name__="target_info", env="staging", instance="a", job="1"}, @ 2000 (1970-01-01T00:00:02Z)`,
		},
		"series of different info metrics are used together": {
			series: []infoSeries{
				{labels: targetInfo, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: buildInfo, metricIndex: 1, floats: samples(0, 2000, 3000)},
			},
			metricCount: 2,
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfo}},
				{t: 2000, changed: true, labelSets: []labels.Labels{targetInfo, buildInfo}},
				{t: 3000, changed: true, labelSets: []labels.Labels{buildInfo}},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			var walker infoGroupWalker
			walker.reset(&infoSignature{series: testCase.series}, testCase.metricCount)

			var actualSteps []step
			for {
				ts, changed, ok, err := walker.next()
				if err != nil {
					require.EqualError(t, err, testCase.expectedError)
					break
				}
				if !ok {
					require.Empty(t, testCase.expectedError)
					break
				}

				s := step{t: ts, changed: changed}
				if changed {
					s.labelSets = slices.Clone(walker.labelSets)
					require.Equal(t, makeLabelSetsHash(s.labelSets), walker.hash)
				}
				actualSteps = append(actualSteps, s)
			}

			require.Equal(t, testCase.expectedSteps, actualSteps)
		})
	}
}

func TestInfoSignature_CompleteAndInfoGroupLookup(t *testing.T) {
	targetInfo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod")
	updatedTargetInfo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "staging")
	buildInfo := labels.FromStrings("__name__", "build_info", "instance", "a", "job", "1", "version", "1")

	type series struct {
		labels      labels.Labels
		metricIndex infoMetricIndex
		lag         int64 // Original sample timestamps are t/1000 - lag seconds.
		timestamps  []int64
	}

	testCases := map[string]struct {
		series      []series
		metricCount int
		// expected is the group at each step of the query, from 0 to 6000: nil if inner series are not enriched.
		expected map[int64][]labels.Labels
	}{
		"no info series with samples": {
			metricCount: 1,
			expected:    map[int64][]labels.Labels{},
		},
		"one series present at consecutive steps": {
			series:      []series{{labels: targetInfo, timestamps: []int64{1000, 2000, 3000}}},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {targetInfo},
				3000: {targetInfo},
			},
		},
		"one series with a gap": {
			series:      []series{{labels: targetInfo, timestamps: []int64{1000, 2000, 5000}}},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {targetInfo},
				5000: {targetInfo},
			},
		},
		"series of the same info metric replacing each other": {
			series: []series{
				{labels: targetInfo, lag: 1, timestamps: []int64{1000, 2000}},
				{labels: updatedTargetInfo, timestamps: []int64{2000, 3000}},
			},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {updatedTargetInfo},
				3000: {updatedTargetInfo},
			},
		},
		"series of different info metrics": {
			series: []series{
				{labels: targetInfo, timestamps: []int64{1000, 2000, 3000}},
				{labels: buildInfo, metricIndex: 1, timestamps: []int64{2000, 4000}},
			},
			metricCount: 2,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {targetInfo, buildInfo},
				3000: {targetInfo},
				4000: {buildInfo},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			tracker := limiter.NewMemoryConsumptionTracker(context.Background(), 0, nil, "")
			signature := &infoSignature{}
			for _, s := range testCase.series {
				floats, err := types.FPointSlicePool.Get(len(s.timestamps), tracker)
				require.NoError(t, err)
				for _, ts := range s.timestamps {
					floats = append(floats, promql.FPoint{T: ts, F: float64(ts/1000 - s.lag)})
				}
				signature.series = append(signature.series, infoSeries{labels: s.labels, metricIndex: s.metricIndex, floats: floats})
			}

			hashIDs := map[string]labelSetsHashID{innerSeriesKey: innerSeriesHashID}
			var walker infoGroupWalker
			// The query has a step of one second.
			require.NoError(t, signature.complete(&walker, testCase.metricCount, time.Second.Milliseconds(), hashIDs, tracker))

			// The samples are not needed after the transitions have been found.
			require.Nil(t, signature.series)
			require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())

			expectedHashID := func(ts int64) labelSetsHashID {
				group, exists := testCase.expected[ts]
				if !exists {
					return innerSeriesHashID
				}
				hashID, exists := hashIDs[makeLabelSetsHash(group)]
				require.True(t, exists, "group at timestamp %d not interned", ts)
				return hashID
			}

			for _, group := range testCase.expected {
				require.Contains(t, signature.labelSetsByHash, makeLabelSetsHash(group))
			}

			// Look up every step, and subsets of steps, as NextSeries does for inner series with gaps.
			var lookup infoGroupLookup
			for _, timestamps := range [][]int64{{0, 1000, 2000, 3000, 4000, 5000, 6000}, {0, 3000, 4000}, {2000, 6000}, {5000}} {
				lookup.reset(signature)
				for _, ts := range timestamps {
					require.Equal(t, expectedHashID(ts), lookup.at(ts), "timestamp %d", ts)
				}
			}
		})
	}

	t.Run("nil signature", func(t *testing.T) {
		var lookup infoGroupLookup
		lookup.reset(nil)
		require.Equal(t, innerSeriesHashID, lookup.at(1000))
	})
}

func TestBuildInfoPushdownMatchers(t *testing.T) {
	meta := func(kvs ...string) types.SeriesMetadata {
		return types.SeriesMetadata{Labels: labels.FromStrings(kvs...)}
	}

	testCases := map[string]struct {
		infoMetadata  []types.SeriesMetadata
		exactJob      bool
		exactInstance bool
		expected      types.Matchers
		hasJoinable   bool
	}{
		"empty metadata": {
			infoMetadata: nil,
			expected:     nil,
			hasJoinable:  false,
		},
		"only non-identifying info series": {
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "cluster", "prod"),
			},
			expected:    nil,
			hasJoinable: false,
		},
		"single info series emits MatchEqual for both labels": {
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "job", "api", "instance", "i1", "cluster", "prod"),
			},
			expected: types.Matchers{
				{Type: labels.MatchEqual, Name: "instance", Value: "i1"},
				{Type: labels.MatchEqual, Name: "job", Value: "api"},
			},
			hasJoinable: true,
		},
		"multiple values emit sorted QuoteMeta MatchRegexp": {
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "job", "b+2", "instance", "10.0.0.2:8080"),
				meta("__name__", "target_info", "job", "a.1", "instance", "10.0.0.1:8080"),
			},
			expected: types.Matchers{
				{Type: labels.MatchRegexp, Name: "instance", Value: `10\.0\.0\.1:8080|10\.0\.0\.2:8080`},
				{Type: labels.MatchRegexp, Name: "job", Value: `a\.1|b\+2`},
			},
			hasJoinable: true,
		},
		"partially present identifying label is omitted": {
			// When some joinable info series omit instance, pushing an instance matcher
			// would drop inner series that join on job alone.
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "job", "api", "instance", "i1"),
				meta("__name__", "target_info", "job", "api"),
			},
			expected: types.Matchers{
				{Type: labels.MatchEqual, Name: "job", Value: "api"},
			},
			hasJoinable: true,
		},
		"exactJob skips redundant job matcher": {
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "job", "api", "instance", "i1"),
			},
			exactJob: true,
			expected: types.Matchers{
				{Type: labels.MatchEqual, Name: "instance", Value: "i1"},
			},
			hasJoinable: true,
		},
		"exactInstance skips redundant instance matcher": {
			infoMetadata: []types.SeriesMetadata{
				meta("__name__", "target_info", "job", "api", "instance", "i1"),
			},
			exactInstance: true,
			expected: types.Matchers{
				{Type: labels.MatchEqual, Name: "job", Value: "api"},
			},
			hasJoinable: true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, hasJoinable := buildInfoPushdownMatchers(tc.infoMetadata, tc.exactJob, tc.exactInstance)
			require.Equal(t, tc.hasJoinable, hasJoinable)
			require.Equal(t, tc.expected, got)
		})
	}
}

type limitRecordingQueryable struct {
	inner  storage.Queryable
	limits []int
}

func (q *limitRecordingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	innerQ, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &limitRecordingQuerier{parent: q, inner: innerQ}, nil
}

type limitRecordingQuerier struct {
	parent *limitRecordingQueryable
	inner  storage.Querier
}

func (q *limitRecordingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	limit := 0
	if hints != nil {
		limit = hints.Limit
	}
	q.parent.limits = append(q.parent.limits, limit)
	return q.inner.Select(ctx, sortSeries, hints, matchers...)
}

func (q *limitRecordingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *limitRecordingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelNames(ctx, hints, matchers...)
}

func (q *limitRecordingQuerier) Close() error {
	return q.inner.Close()
}

func TestInfoFunction_SeriesMetadata_ExactOuterMatchersSkipPushdown(t *testing.T) {
	// When runtime outerMatchers supply exact MatchEqual constraints for both job and instance,
	// speculative info-first pushdown cannot narrow the inner selector further and must fall back
	// to the default inner-first path (no Limit=256 select).
	st := promqltest.LoadedStorage(t, `
		load 1m
			metric{job="j1", instance="i1"} 1
			target_info{job="j1", instance="i1", cluster="a"} 1
	`)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	recordingQ := &limitRecordingQueryable{inner: st}
	tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")
	timeRange := types.NewInstantQueryTimeRange(model_timestamp.Time(0))

	innerOp := selectors.NewInstantVectorSelector(&selectors.Selector{
		Queryable:                recordingQ,
		TimeRange:                timeRange,
		LookbackDelta:            5 * time.Minute,
		Matchers:                 types.Matchers{{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "metric"}},
		MemoryConsumptionTracker: tracker,
	}, tracker, false, false, 0)
	infoOp := &DataLabelSelector{
		InstantVectorSelector: selectors.NewInstantVectorSelector(&selectors.Selector{
			Queryable:     recordingQ,
			TimeRange:     timeRange,
			LookbackDelta: 5 * time.Minute,
			Matchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
				{Type: labels.MatchEqual, Name: "cluster", Value: "a"},
			},
			MemoryConsumptionTracker: tracker,
		}, tracker, false, true, 0),
	}

	fn := NewInfoFunction(innerOp, infoOp, tracker, timeRange, posrange.PositionRange{})
	fn.EnableFilterPushdown(nil, false, false)
	defer fn.Close()

	require.NoError(t, fn.Prepare(t.Context(), &types.PrepareParams{}))
	meta, err := fn.SeriesMetadata(t.Context(), types.Matchers{
		{Type: labels.MatchEqual, Name: "job", Value: "j1"},
		{Type: labels.MatchEqual, Name: "instance", Value: "i1"},
	})
	require.NoError(t, err)
	require.Len(t, meta, 1)
	require.Equal(t, []int{0, 0}, recordingQ.limits, "exact outer matchers for both job and instance must skip bounded speculative select")

	types.SeriesMetadataSlicePool.Put(&meta, tracker)
	require.NoError(t, fn.FinishedReading(t.Context()))
}

// iteratorTrackingQueryable wraps every returned storage.Series to record which series had
// Iterator() invoked and whether the Select context was canceled before querier.Close(), verifying
// that processSamplesFromInfoSeries stops reading trailing (or all) non-joining info series and
// unblocks streaming chunk producers before closing buffers.
type iteratorTrackingQueryable struct {
	inner                  storage.Queryable
	iteratedLabelSet       []string
	ctxCanceledBeforeClose bool
	selectCtxCause         error
}

func (q *iteratorTrackingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	innerQ, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &iteratorTrackingQuerier{parent: q, inner: innerQ}, nil
}

type iteratorTrackingQuerier struct {
	parent    *iteratorTrackingQueryable
	inner     storage.Querier
	selectCtx context.Context
}

func (q *iteratorTrackingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.selectCtx = ctx
	innerSet := q.inner.Select(ctx, sortSeries, hints, matchers...)
	if innerSet.Err() != nil {
		return innerSet
	}
	var wrapped []storage.Series
	for innerSet.Next() {
		wrapped = append(wrapped, &iteratorTrackingSeries{parent: q.parent, Series: innerSet.At()})
	}
	if innerSet.Err() != nil {
		return storage.ErrSeriesSet(innerSet.Err())
	}
	return series.NewConcreteSeriesSetFromUnsortedSeries(wrapped)
}

func (q *iteratorTrackingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *iteratorTrackingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelNames(ctx, hints, matchers...)
}

func (q *iteratorTrackingQuerier) Close() error {
	if q.selectCtx != nil {
		q.parent.ctxCanceledBeforeClose = q.selectCtx.Err() != nil
		q.parent.selectCtxCause = context.Cause(q.selectCtx)
	}
	return q.inner.Close()
}

type iteratorTrackingSeries struct {
	parent *iteratorTrackingQueryable
	storage.Series
}

func (s *iteratorTrackingSeries) Iterator(it chunkenc.Iterator) chunkenc.Iterator {
	s.parent.iteratedLabelSet = append(s.parent.iteratedLabelSet, s.Labels().String())
	return s.Series.Iterator(it)
}

func TestInfoFunction_ProcessSamples_StopsEarlyAfterEnrichingSeries(t *testing.T) {
	// Cross-pair dataset where generateInfoMatchers produces instance=~"(i1|i2)", job=~"(j1|j2)",
	// selecting the trailing non-joining cross-pair (instance="i2", job="j2") after the two joining
	// info series on the non-speculative path.
	nonSpeculativeCrossPairLoad := `
		load 1m
			metric{job="j1", instance="i2"} 1
			metric{job="j2", instance="i1"} 1
			target_info{job="j2", instance="i1", cluster="a"} 1
			target_info{job="j1", instance="i2", cluster="a"} 1
			target_info{job="j2", instance="i2", cluster="a"} 1
	`

	testCases := map[string]struct {
		load             string
		enablePushdown   bool
		eagerLoad        bool
		expectedMetaLen  int
		expectedIterated []string
	}{
		"pushdown stops before trailing non-joining info series": {
			load: `
				load 1m
					metric{job="j1", instance="i1"} 1
					target_info{job="j1", instance="i1", cluster="a"} 1
					target_info{job="j1", instance="i2", cluster="a"} 1
					target_info{job="j1", instance="i3", cluster="a"} 1
			`,
			enablePushdown:   true,
			expectedMetaLen:  1,
			expectedIterated: []string{`{__name__="target_info", cluster="a", instance="i1", job="j1"}`},
		},
		"pushdown with zero enriching series skips reading all info samples": {
			// Inner metric has (j1, i2) and (j2, i1) while target_info only has (j1, i1) and (j2, i2):
			// both job and instance matchers overlap, so innerMetadata is non-empty, yet zero info
			// signatures match any inner series.
			load: `
				load 1m
					metric{job="j1", instance="i2"} 1
					metric{job="j2", instance="i1"} 1
					target_info{job="j1", instance="i1", cluster="a"} 1
					target_info{job="j2", instance="i2", cluster="a"} 1
			`,
			enablePushdown:   true,
			expectedMetaLen:  0,
			expectedIterated: nil,
		},
		"non-speculative lazy fetch cancels before close on trailing non-joining cross-pair": {
			load:            nonSpeculativeCrossPairLoad,
			expectedMetaLen: 2,
			expectedIterated: []string{
				`{__name__="target_info", cluster="a", instance="i1", job="j2"}`,
				`{__name__="target_info", cluster="a", instance="i2", job="j1"}`,
			},
		},
		"non-speculative eager fetch cancels before close on trailing non-joining cross-pair": {
			load:            nonSpeculativeCrossPairLoad,
			eagerLoad:       true,
			expectedMetaLen: 2,
			expectedIterated: []string{
				`{__name__="target_info", cluster="a", instance="i1", job="j2"}`,
				`{__name__="target_info", cluster="a", instance="i2", job="j1"}`,
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			st := promqltest.LoadedStorage(t, tc.load)
			t.Cleanup(func() { require.NoError(t, st.Close()) })

			infoTrackQ := &iteratorTrackingQueryable{inner: st}
			tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 1<<20, nil, "test")
			timeRange := types.NewInstantQueryTimeRange(model_timestamp.Time(0))

			innerOp := selectors.NewInstantVectorSelector(&selectors.Selector{
				Queryable:                st,
				TimeRange:                timeRange,
				LookbackDelta:            5 * time.Minute,
				Matchers:                 types.Matchers{{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "metric"}},
				EagerLoad:                tc.eagerLoad,
				MemoryConsumptionTracker: tracker,
			}, tracker, false, false, 0)
			infoOp := &DataLabelSelector{
				InstantVectorSelector: selectors.NewInstantVectorSelector(&selectors.Selector{
					Queryable:     infoTrackQ,
					TimeRange:     timeRange,
					LookbackDelta: 5 * time.Minute,
					Matchers: types.Matchers{
						{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
						{Type: labels.MatchEqual, Name: "cluster", Value: "a"},
					},
					EagerLoad:                tc.eagerLoad,
					MemoryConsumptionTracker: tracker,
				}, tracker, false, true, 0),
			}

			fn := NewInfoFunction(innerOp, infoOp, tracker, timeRange, posrange.PositionRange{})
			if tc.enablePushdown {
				fn.EnableFilterPushdown(nil, false, false)
			}
			defer fn.Close()

			ctx := t.Context()
			require.NoError(t, fn.Prepare(ctx, &types.PrepareParams{}))
			meta, err := fn.SeriesMetadata(ctx, nil)
			require.NoError(t, err)
			require.Len(t, meta, tc.expectedMetaLen)
			require.Equal(t, tc.expectedIterated, infoTrackQ.iteratedLabelSet)
			require.True(t, infoTrackQ.ctxCanceledBeforeClose, "info fetch context must be canceled before closing the querier so streaming producers unblock")
			require.True(t, errors.Is(infoTrackQ.selectCtxCause, context.Canceled), "cancellation cause must wrap context.Canceled, got %v", infoTrackQ.selectCtxCause)
			require.NoError(t, ctx.Err(), "canceling the info fetch must not cancel the parent query context")

			types.SeriesMetadataSlicePool.Put(&meta, tracker)
			require.NoError(t, fn.FinishedReading(ctx))
		})
	}
}
