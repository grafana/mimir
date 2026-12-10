// SPDX-License-Identifier: AGPL-3.0-only

package functions

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/stretchr/testify/require"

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

func TestRequestedDataLabels(t *testing.T) {
	testCases := map[string]struct {
		matchers types.Matchers
		expected []string
	}{
		"metadata-only matchers request no data labels": {
			// Excluding __type__ and __unit__ alongside __name__ matches upstream Prometheus,
			// so metadata-only selectors still treat tied duplicates as errors.
			matchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
				{Type: labels.MatchEqual, Name: model.MetricTypeLabel, Value: "info"},
				{Type: labels.MatchRegexp, Name: model.MetricUnitLabel, Value: ".*"},
			},
			expected: nil,
		},
		"mixed metadata and data label matchers return sorted unique names": {
			matchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
				{Type: labels.MatchRegexp, Name: model.MetricUnitLabel, Value: ".*"},
				{Type: labels.MatchRegexp, Name: "zone", Value: ".*"},
				{Type: labels.MatchRegexp, Name: "env", Value: ".+"},
				{Type: labels.MatchNotEqual, Name: "env", Value: "dev"},
			},
			expected: []string{"env", "zone"},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, testCase.expected, requestedDataLabels(testCase.matchers))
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
	targetInfoExtraOne := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod", "extra", "one")
	targetInfoExtraTwo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod", "extra", "two")
	targetInfoNoEnv := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "extra", "two")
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
		series              []infoSeries
		metricCount         int
		requestedDataLabels []string
		expectedSteps       []step
		expectedError       string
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
		"series of the same info metric with the same original timestamp agreeing on requested data labels": {
			series: []infoSeries{
				{labels: targetInfoExtraOne, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: targetInfoExtraTwo, metricIndex: 0, floats: samples(0, 2000, 3000)},
			},
			metricCount:         1,
			requestedDataLabels: []string{"env"},
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfoExtraOne}},
				// Agreeing tie at 2000 keeps the existing winner, and switching to the second
				// agreeing series at 3000 keeps the same projected group hash (changed: false).
				{t: 2000},
				{t: 3000},
			},
		},
		"series of the same info metric with the same original timestamp disagreeing on a requested data label": {
			series: []infoSeries{
				{labels: targetInfoExtraOne, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: targetInfoExtraTwo, metricIndex: 0, floats: samples(0, 2000)},
			},
			metricCount:         1,
			requestedDataLabels: []string{"env", "extra"},
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfoExtraOne}},
			},
			expectedError: `found duplicate series for info metric: existing {__name__="target_info", env="prod", extra="one", instance="a", job="1"}, new {__name__="target_info", env="prod", extra="two", instance="a", job="1"}, @ 2000 (1970-01-01T00:00:02Z)`,
		},
		"series of the same info metric with the same original timestamp: present vs absent requested data label": {
			series: []infoSeries{
				{labels: targetInfoExtraOne, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: targetInfoNoEnv, metricIndex: 0, floats: samples(0, 2000)},
			},
			metricCount:         1,
			requestedDataLabels: []string{"env"},
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfoExtraOne}},
			},
			expectedError: `found duplicate series for info metric: existing {__name__="target_info", env="prod", extra="one", instance="a", job="1"}, new {__name__="target_info", extra="two", instance="a", job="1"}, @ 2000 (1970-01-01T00:00:02Z)`,
		},
		"series of the same info metric with the same original timestamp: two agreeing do not mask a third disagreeing": {
			// Accepting an earlier agreeing tie must keep the winner intact so a subsequent
			// disagreeing series at the same timestamp still fails.
			series: []infoSeries{
				{labels: targetInfoExtraOne, metricIndex: 0, floats: samples(0, 1000, 2000)},
				{labels: targetInfoExtraTwo, metricIndex: 0, floats: samples(0, 2000)},
				{labels: updatedTargetInfo, metricIndex: 0, floats: samples(0, 2000)},
			},
			metricCount:         1,
			requestedDataLabels: []string{"env"},
			expectedSteps: []step{
				{t: 1000, changed: true, labelSets: []labels.Labels{targetInfoExtraOne}},
			},
			expectedError: `found duplicate series for info metric: existing {__name__="target_info", env="prod", extra="one", instance="a", job="1"}, new {__name__="target_info", env="staging", instance="a", job="1"}, @ 2000 (1970-01-01T00:00:02Z)`,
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
			walker := infoGroupWalker{requestedDataLabels: testCase.requestedDataLabels}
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
					expectedHash, _ := makeLabelSetsHash(s.labelSets, testCase.requestedDataLabels, nil)
					require.Equal(t, expectedHash, walker.hash)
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
	targetInfoExtraOne := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod", "extra", "one")
	targetInfoExtraTwo := labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod", "extra", "two")
	targetInfoMetaOne := labels.FromStrings("__name__", "target_info", "__type__", "info", "__unit__", "u1", "instance", "a", "job", "1", "env", "prod")
	targetInfoMetaTwo := labels.FromStrings("__name__", "target_info", "__type__", "gauge", "__unit__", "u2", "instance", "a", "job", "1", "env", "prod")
	buildInfo := labels.FromStrings("__name__", "build_info", "instance", "a", "job", "1", "version", "1")

	type series struct {
		labels      labels.Labels
		metricIndex infoMetricIndex
		lag         int64 // Original sample timestamps are t/1000 - lag seconds.
		timestamps  []int64
	}

	testCases := map[string]struct {
		series              []series
		metricCount         int
		requestedDataLabels []string
		// expected is the group at each step of the query, from 0 to 6000: nil if inner series are not enriched.
		expected       map[int64][]labels.Labels
		expectedGroups int
	}{
		"no info series with samples": {
			metricCount:    1,
			expected:       map[int64][]labels.Labels{},
			expectedGroups: 0,
		},
		"one series present at consecutive steps": {
			series:      []series{{labels: targetInfo, timestamps: []int64{1000, 2000, 3000}}},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {targetInfo},
				3000: {targetInfo},
			},
			expectedGroups: 1,
		},
		"one series with a gap": {
			series:      []series{{labels: targetInfo, timestamps: []int64{1000, 2000, 5000}}},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfo},
				2000: {targetInfo},
				5000: {targetInfo},
			},
			expectedGroups: 1,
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
			expectedGroups: 2,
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
			expectedGroups: 3,
		},
		"series of the same info metric differing only on unrequested labels share one group": {
			series: []series{
				{labels: targetInfoExtraOne, timestamps: []int64{1000, 2000}},
				{labels: targetInfoExtraTwo, timestamps: []int64{2000, 3000}},
			},
			metricCount:         1,
			requestedDataLabels: []string{"env"},
			expected: map[int64][]labels.Labels{
				1000: {targetInfoExtraOne},
				2000: {targetInfoExtraOne},
				3000: {targetInfoExtraTwo},
			},
			expectedGroups: 1,
		},
		"unconstrained series differing only on metadata labels share one group": {
			// Protects the single-series unconstrained path in makeLabelSetsHash: winner changes
			// affecting only __type__ or __unit__ must keep one group hash since combineLabels
			// discards metadata labels.
			series: []series{
				{labels: targetInfoMetaOne, lag: 1, timestamps: []int64{1000, 2000}},
				{labels: targetInfoMetaTwo, timestamps: []int64{2000, 3000}},
			},
			metricCount: 1,
			expected: map[int64][]labels.Labels{
				1000: {targetInfoMetaOne},
				2000: {targetInfoMetaTwo},
				3000: {targetInfoMetaTwo},
			},
			expectedGroups: 1,
		},
		"unconstrained multi-metric groups differing only on metadata labels share one group": {
			// Protects the multi-series unconstrained path in makeLabelSetsHash.
			series: []series{
				{labels: targetInfoMetaOne, lag: 1, timestamps: []int64{1000, 2000}},
				{labels: targetInfoMetaTwo, timestamps: []int64{2000, 3000}},
				{labels: buildInfo, metricIndex: 1, timestamps: []int64{1000, 2000, 3000}},
			},
			metricCount: 2,
			expected: map[int64][]labels.Labels{
				1000: {targetInfoMetaOne, buildInfo},
				2000: {targetInfoMetaTwo, buildInfo},
				3000: {targetInfoMetaTwo, buildInfo},
			},
			expectedGroups: 1,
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
			walker := infoGroupWalker{requestedDataLabels: testCase.requestedDataLabels}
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
				groupHash, _ := makeLabelSetsHash(group, testCase.requestedDataLabels, nil)
				hashID, exists := hashIDs[groupHash]
				require.True(t, exists, "group at timestamp %d not interned", ts)
				return hashID
			}

			require.Len(t, signature.labelSetsByHash, testCase.expectedGroups)
			for _, group := range testCase.expected {
				groupHash, _ := makeLabelSetsHash(group, testCase.requestedDataLabels, nil)
				require.Contains(t, signature.labelSetsByHash, groupHash)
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

func TestCombineLabels_MetadataLabels(t *testing.T) {
	innerSeries := types.SeriesMetadata{
		Labels: labels.FromStrings("__name__", "metric", "instance", "a", "job", "1"),
	}

	testCases := map[string]struct {
		infoLabelSets []labels.Labels
		matchers      map[string][]*labels.Matcher
		expected      []labels.Labels
	}{
		"unconstrained selector skips info metadata labels": {
			// Protects against leaking __type__ or __unit__ from info series when no data-label
			// selector constrains enrichment.
			infoLabelSets: []labels.Labels{
				labels.FromStrings("__name__", "target_info", "__type__", "info", "__unit__", "u1", "instance", "a", "job", "1", "env", "prod"),
			},
			expected: []labels.Labels{
				labels.FromStrings("__name__", "metric", "instance", "a", "job", "1", "env", "prod"),
			},
		},
		"non-empty metadata matchers neither copy metadata labels nor skip matching series": {
			// Protects that skipping metadata labels in combineLabels still marks them in
			// savedLabels so shouldSkip does not drop series matched by non-empty metadata matchers.
			infoLabelSets: []labels.Labels{
				labels.FromStrings("__name__", "target_info", "__type__", "info", "__unit__", "u1", "instance", "a", "job", "1", "env", "prod", "extra", "x"),
			},
			matchers: map[string][]*labels.Matcher{
				model.MetricTypeLabel: {labels.MustNewMatcher(labels.MatchEqual, model.MetricTypeLabel, "info")},
				model.MetricUnitLabel: {labels.MustNewMatcher(labels.MatchRegexp, model.MetricUnitLabel, ".+")},
				"env":                 {labels.MustNewMatcher(labels.MatchRegexp, "env", ".*")},
			},
			expected: []labels.Labels{
				labels.FromStrings("__name__", "metric", "instance", "a", "job", "1", "env", "prod"),
			},
		},
		"multiple info metrics with differing metadata labels do not conflict": {
			// Protects against spurious conflicting-label errors when multiple info metrics
			// carry different metadata labels.
			infoLabelSets: []labels.Labels{
				labels.FromStrings("__name__", "target_info", "__unit__", "u1", "instance", "a", "job", "1", "env", "prod"),
				labels.FromStrings("__name__", "build_info", "__unit__", "u2", "instance", "a", "job", "1", "version", "1"),
			},
			expected: []labels.Labels{
				labels.FromStrings("__name__", "metric", "instance", "a", "job", "1", "env", "prod", "version", "1"),
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			lb := labels.NewBuilder(labels.EmptyLabels())
			got, order, err := combineLabels(lb, innerSeries, map[string][]labels.Labels{"h": testCase.infoLabelSets}, testCase.matchers)
			require.NoError(t, err)
			require.Equal(t, []string{"h"}, order)
			require.Equal(t, testCase.expected, got)
		})
	}
}

func TestInfoFunction_CombineSeriesMetadata_DeduplicatesProjectedOutputs(t *testing.T) {
	baseMetric := labels.FromStrings("__name__", "metric", "instance", "a", "job", "1")
	baseMetricWithEnv := labels.FromStrings("__name__", "metric", "instance", "a", "job", "1", "env", "prod")
	baseMetricWithEnvZone := labels.FromStrings("__name__", "metric", "instance", "a", "job", "1", "env", "prod", "zone", "z1")

	testCases := map[string]struct {
		innerMetadata     []types.SeriesMetadata
		dataLabelMatchers types.Matchers
		groups            map[string][]labels.Labels
		// expectedRoutedLabels maps each active group hashID for inner series 0 to the labelset
		// of the emitted SeriesMetadata entry it must route to.
		expectedRoutedLabels map[labelSetsHashID]labels.Labels
		expectedOutputCount  int
		expectedError        string
	}{
		"unconstrained metadata-only info series reuses unchanged output index": {
			// When target_info carries only identifying and metadata labels, discarding __unit__
			// makes the enriched output identical to innerSeries; both hashIDs must share index 0.
			innerMetadata: []types.SeriesMetadata{{Labels: baseMetric}},
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
			},
			groups: map[string][]labels.Labels{
				"g1": {labels.FromStrings("__name__", "target_info", "__unit__", "u1", "instance", "a", "job", "1")},
			},
			expectedRoutedLabels: map[labelSetsHashID]labels.Labels{
				innerSeriesHashID: baseMetric,
				1:                 baseMetric,
			},
			expectedOutputCount: 1,
		},
		"metadata-only matcher deduplicates groups differing only on unrequested data labels": {
			// With {__unit__=~".+"}, requestedDataLabels is empty so unrequested labels yield
			// distinct group hashes even though combineLabels projects none of them.
			innerMetadata: []types.SeriesMetadata{{Labels: baseMetric}},
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
				{Type: labels.MatchRegexp, Name: model.MetricUnitLabel, Value: ".+"},
			},
			groups: map[string][]labels.Labels{
				"g1": {labels.FromStrings("__name__", "target_info", "__unit__", "u1", "instance", "a", "job", "1", "extra", "one")},
				"g2": {labels.FromStrings("__name__", "target_info", "__unit__", "u1", "instance", "a", "job", "1", "extra", "two")},
			},
			expectedRoutedLabels: map[labelSetsHashID]labels.Labels{
				1: baseMetric,
				2: baseMetric,
			},
			expectedOutputCount: 1,
		},
		"partial deduplication keeps distinct projected outputs separate": {
			// Guards that outputCount advances properly after reusing an existing output index:
			// innerSeriesHashID, g1, and g2 all project to baseMetricWithEnv (env is already on
			// innerSeries), while g3 adds zone="z1" and must receive a second distinct index.
			innerMetadata: []types.SeriesMetadata{{Labels: baseMetricWithEnv}},
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
			},
			groups: map[string][]labels.Labels{
				"g1": {labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod")},
				"g2": {labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "staging")},
				"g3": {labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod", "zone", "z1")},
			},
			expectedRoutedLabels: map[labelSetsHashID]labels.Labels{
				innerSeriesHashID: baseMetricWithEnv,
				1:                 baseMetricWithEnv,
				2:                 baseMetricWithEnv,
				3:                 baseMetricWithEnvZone,
			},
			expectedOutputCount: 2,
		},
		"collision across different inner series still errors": {
			// Reusing output indices within one inner series must not suppress errors when two
			// distinct inner series collide on the same enriched labelset.
			innerMetadata: []types.SeriesMetadata{
				{Labels: baseMetric},
				{Labels: baseMetricWithEnv},
			},
			dataLabelMatchers: types.Matchers{
				{Type: labels.MatchEqual, Name: model.MetricNameLabel, Value: "target_info"},
			},
			groups: map[string][]labels.Labels{
				"g1": {labels.FromStrings("__name__", "target_info", "instance", "a", "job", "1", "env", "prod")},
			},
			expectedError: "vector cannot contain metrics with the same labelset",
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 0, nil, "")
			f := &InfoFunction{
				MemoryConsumptionTracker: tracker,
				sigBuf:                   make([]byte, 0, types.LabelBytesBufferSize),
			}
			sigKey := infoSignatureKey(f.signatureKey(testCase.innerMetadata[0].Labels))
			f.signatureIndexes = map[infoSignatureKey]int{sigKey: 0}
			f.signatures = []infoSignature{{labelSetsByHash: testCase.groups}}

			hashIDs := map[string]labelSetsHashID{innerSeriesKey: innerSeriesHashID}
			groupKeys := make([]string, 0, len(testCase.groups))
			for k := range testCase.groups {
				groupKeys = append(groupKeys, k)
			}
			slices.Sort(groupKeys)
			for idx, k := range groupKeys {
				hashIDs[k] = labelSetsHashID(idx + 1)
			}

			got, err := f.combineSeriesMetadata(testCase.innerMetadata, nil, testCase.dataLabelMatchers, hashIDs)
			if testCase.expectedError != "" {
				require.EqualError(t, err, testCase.expectedError)
				return
			}
			require.NoError(t, err)

			mapping := f.outputMappings[0]
			require.Equal(t, testCase.expectedOutputCount, mapping.count)
			require.Len(t, got, testCase.expectedOutputCount)
			require.Len(t, mapping.indexes, len(testCase.expectedRoutedLabels))

			// Verify routing independently of Go map iteration order over groups.
			for hashID, expectedLabels := range testCase.expectedRoutedLabels {
				idx := storedSeriesIndex(hashID, mapping.indexes)
				require.GreaterOrEqual(t, idx, 0, "hashID %d not routed", hashID)
				require.Less(t, idx, mapping.count)
				require.Equal(t, expectedLabels, got[idx].Labels)
			}
		})
	}
}
