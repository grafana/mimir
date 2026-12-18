// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/validation"
)

type nhcbToClassicTestSeries struct {
	labels     string
	samples    []mimirpb.Sample
	histograms []mimirpb.Histogram
	exemplars  []mimirpb.Exemplar
	ct         int64
}

func toNHCBToClassicTestSeries(series []mimirpb.PreallocTimeseries) []nhcbToClassicTestSeries {
	out := make([]nhcbToClassicTestSeries, 0, len(series))
	// Pooled series may hold empty but non-nil slices.
	nilIfEmpty := func(s nhcbToClassicTestSeries) nhcbToClassicTestSeries {
		if len(s.samples) == 0 {
			s.samples = nil
		}
		if len(s.histograms) == 0 {
			s.histograms = nil
		}
		if len(s.exemplars) == 0 {
			s.exemplars = nil
		}
		return s
	}
	for _, ts := range series {
		out = append(out, nilIfEmpty(nhcbToClassicTestSeries{
			labels:     mimirpb.FromLabelAdaptersToLabels(ts.Labels).String(),
			samples:    ts.Samples,
			histograms: ts.Histograms,
			exemplars:  ts.Exemplars,
			ct:         ts.CreatedTimestamp,
		}))
	}
	slices.SortFunc(out, func(a, b nhcbToClassicTestSeries) int { return strings.Compare(a.labels, b.labels) })
	return out
}

func TestDistributor_prePushNHCBToClassicMiddleware(t *testing.T) {
	// Bucket counts are 1, 2 and 2, so the cumulative classic buckets are 1, 3 and 5.
	nhcb := func() *histogram.Histogram {
		return &histogram.Histogram{
			Schema:          histogram.CustomBucketsSchema,
			Count:           5,
			Sum:             10,
			PositiveSpans:   []histogram.Span{{Offset: 0, Length: 3}},
			PositiveBuckets: []int64{1, 1, 0},
			CustomValues:    []float64{1, 5},
		}
	}
	// Bucket counts are 2 and 4, with an empty middle bucket.
	otherNHCB := &histogram.Histogram{
		Schema:          histogram.CustomBucketsSchema,
		Count:           6,
		Sum:             20,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}, {Offset: 1, Length: 1}},
		PositiveBuckets: []int64{2, 2},
		CustomValues:    []float64{1, 10},
	}
	invalidNHCB := nhcb()
	invalidNHCB.Count = 100
	exponential := test.GenerateTestHistogram(1)

	samples := func(ts int64, values ...float64) []mimirpb.Sample {
		out := make([]mimirpb.Sample, 0, len(values))
		for _, v := range values {
			out = append(out, mimirpb.Sample{TimestampMs: ts, Value: v})
		}
		return out
	}

	tests := map[string]struct {
		conversionLabel string
		input           []mimirpb.PreallocTimeseries
		expected        []nhcbToClassicTestSeries
	}{
		"disabled": {
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "h", "migrate", "true"}, nil, makeHistograms(10, nhcb()), nil),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h", migrate="true"}`, histograms: makeHistograms(10, nhcb())},
			},
		},
		"series without the label are not converted": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "h"}, nil, makeHistograms(10, nhcb()), nil),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h"}`, histograms: makeHistograms(10, nhcb())},
			},
		},
		"label is removed from series without NHCB": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "m", "job", "a", "migrate", "true"}, makeSamples(10, 1), nil, makeExemplars([]string{"trace_id", "x"}, 10, 1)),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="m", job="a"}`, samples: makeSamples(10, 1), exemplars: makeExemplars([]string{"trace_id", "x"}, 10, 1)},
			},
		},
		"NHCB is converted and exemplars move to the matching bucket": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				func() mimirpb.PreallocTimeseries {
					ts := makeTimeseries([]string{"__name__", "h", "job", "a", "migrate", "true"}, nil, makeHistograms(10, nhcb()), append(makeExemplars([]string{"trace_id", "x"}, 10, 3), makeExemplars([]string{"trace_id", "y"}, 10, 50)...))
					ts.CreatedTimestamp = 5
					return ts
				}(),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h_bucket", job="a", le="+Inf"}`, samples: samples(10, 5), exemplars: makeExemplars([]string{"trace_id", "y"}, 10, 50), ct: 5},
				{labels: `{__name__="h_bucket", job="a", le="1.0"}`, samples: samples(10, 1), ct: 5},
				{labels: `{__name__="h_bucket", job="a", le="5.0"}`, samples: samples(10, 3), exemplars: makeExemplars([]string{"trace_id", "x"}, 10, 3), ct: 5},
				{labels: `{__name__="h_count", job="a"}`, samples: samples(10, 5), ct: 5},
				{labels: `{__name__="h_sum", job="a"}`, samples: samples(10, 10), ct: 5},
			},
		},
		"float NHCB is converted": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "h", "migrate", "true"}, nil, makeFloatHistograms(10, nhcb().ToFloat(nil)), nil),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h_bucket", le="+Inf"}`, samples: samples(10, 5)},
				{labels: `{__name__="h_bucket", le="1.0"}`, samples: samples(10, 1)},
				{labels: `{__name__="h_bucket", le="5.0"}`, samples: samples(10, 3)},
				{labels: `{__name__="h_count"}`, samples: samples(10, 5)},
				{labels: `{__name__="h_sum"}`, samples: samples(10, 10)},
			},
		},
		"NHCB with changing bucket layout is converted": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "h", "migrate", "true"}, nil, append(makeHistograms(10, nhcb()), makeHistograms(20, otherNHCB)...), nil),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h_bucket", le="+Inf"}`, samples: append(samples(10, 5), samples(20, 6)...)},
				{labels: `{__name__="h_bucket", le="1.0"}`, samples: append(samples(10, 1), samples(20, 2)...)},
				{labels: `{__name__="h_bucket", le="10.0"}`, samples: samples(20, 2)},
				{labels: `{__name__="h_bucket", le="5.0"}`, samples: samples(10, 3)},
				{labels: `{__name__="h_count"}`, samples: append(samples(10, 5), samples(20, 6)...)},
				{labels: `{__name__="h_sum"}`, samples: append(samples(10, 10), samples(20, 20)...)},
			},
		},
		"float samples, exponential and invalid histograms stay in the original series": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "h", "migrate", "true"}, makeSamples(5, 1), append(append(makeHistograms(10, nhcb()), makeHistograms(20, exponential)...), makeHistograms(30, invalidNHCB)...), makeExemplars([]string{"trace_id", "x"}, 10, 3)),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="h"}`, samples: makeSamples(5, 1), histograms: append(makeHistograms(20, exponential), makeHistograms(30, invalidNHCB)...), exemplars: makeExemplars([]string{"trace_id", "x"}, 10, 3)},
				{labels: `{__name__="h_bucket", le="+Inf"}`, samples: samples(10, 5)},
				{labels: `{__name__="h_bucket", le="1.0"}`, samples: samples(10, 1)},
				{labels: `{__name__="h_bucket", le="5.0"}`, samples: samples(10, 3)},
				{labels: `{__name__="h_count"}`, samples: samples(10, 5)},
				{labels: `{__name__="h_sum"}`, samples: samples(10, 10)},
			},
		},
		"only marked series are converted in a mixed request": {
			conversionLabel: "migrate",
			input: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"__name__", "a", "migrate", "true"}, nil, makeHistograms(10, nhcb()), nil),
				makeTimeseries([]string{"__name__", "b"}, nil, makeHistograms(10, nhcb()), nil),
			},
			expected: []nhcbToClassicTestSeries{
				{labels: `{__name__="a_bucket", le="+Inf"}`, samples: samples(10, 5)},
				{labels: `{__name__="a_bucket", le="1.0"}`, samples: samples(10, 1)},
				{labels: `{__name__="a_bucket", le="5.0"}`, samples: samples(10, 3)},
				{labels: `{__name__="a_count"}`, samples: samples(10, 5)},
				{labels: `{__name__="a_sum"}`, samples: samples(10, 10)},
				{labels: `{__name__="b"}`, histograms: makeHistograms(10, nhcb())},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var limits validation.Limits
			flagext.DefaultValues(&limits)
			limits.NHCBToClassicConversionLabel = tc.conversionLabel
			ds, _, _, _ := prepare(t, prepConfig{numDistributors: 1, limits: &limits})

			var got []nhcbToClassicTestSeries
			next := func(_ context.Context, pushReq *Request) error {
				req, err := pushReq.WriteRequest()
				require.NoError(t, err)
				for i := range req.Timeseries {
					req.Timeseries[i].SortLabelsIfNeeded()
				}
				got = toNHCBToClassicTestSeries(req.Timeseries)
				return nil
			}

			ctx := user.InjectOrgID(t.Context(), "user")
			req := &mimirpb.WriteRequest{Timeseries: tc.input}
			require.NoError(t, ds[0].prePushNHCBToClassicMiddleware(next)(ctx, NewParsedRequest(req, req.Size())))
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestDistributor_Push_NHCBToClassicConversion(t *testing.T) {
	var limits validation.Limits
	flagext.DefaultValues(&limits)
	limits.NHCBToClassicConversionLabel = "migrate"
	ds, ingesters, _, _ := prepare(t, prepConfig{
		numIngesters:    3,
		happyIngesters:  3,
		numDistributors: 1,
		limits:          &limits,
	})

	h := &histogram.Histogram{
		Schema:          histogram.CustomBucketsSchema,
		Count:           3,
		Sum:             4,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets: []int64{1, 1},
		CustomValues:    []float64{1},
	}
	hp := mimirpb.FromHistogramToHistogramProto(1000, h)
	req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseries([]string{"__name__", "h", "zone", "a", "migrate", "true"}, nil, []mimirpb.Histogram{hp}, nil),
	}}
	_, err := ds[0].Push(user.InjectOrgID(t.Context(), "user"), req)
	require.NoError(t, err)

	// Push returns once a quorum of ingesters succeeded, so check the union of what they received.
	got := map[string]struct{}{}
	for _, ing := range ingesters {
		for _, ts := range ing.series() {
			require.True(t, slices.IsSortedFunc(ts.Labels, func(a, b mimirpb.LabelAdapter) int { return strings.Compare(a.Name, b.Name) }))
			require.Empty(t, ts.Histograms)
			got[mimirpb.FromLabelAdaptersToLabels(ts.Labels).String()] = struct{}{}
		}
	}
	assert.ElementsMatch(t, []string{
		labels.FromStrings("__name__", "h_bucket", "le", "1.0", "zone", "a").String(),
		labels.FromStrings("__name__", "h_bucket", "le", "+Inf", "zone", "a").String(),
		labels.FromStrings("__name__", "h_count", "zone", "a").String(),
		labels.FromStrings("__name__", "h_sum", "zone", "a").String(),
	}, slices.Collect(maps.Keys(got)))
}
