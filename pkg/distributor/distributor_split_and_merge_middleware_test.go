// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/validation"
)

// newMergeTestDistributor builds a distributor suitable for exercising
// prePushSplitAndMergeMiddleware in isolation, with the
// merge_duplicate_timeseries limit set to mergeDuplicates. Apart from that
// limit the middleware is stateless with respect to the distributor, so the
// default configuration is enough and a single instance can be reused across
// subtests.
func newMergeTestDistributor(t *testing.T, mergeDuplicates bool) *Distributor {
	t.Helper()

	var limits validation.Limits
	flagext.DefaultValues(&limits)
	limits.MergeDuplicateTimeseries = mergeDuplicates
	ds, _, _, _ := prepare(t, prepConfig{
		numDistributors: 1,
		limits:          &limits,
	})
	return ds[0]
}

// runPrePushSplitAndMerge runs req through prePushSplitAndMergeMiddleware and
// returns the write request that reaches the next PushFunc. The middleware
// mutates req in place, so the returned value shares req's backing. It also
// asserts the WithCleanup contract shared by all prePush* middlewares: the
// request cleanup runs exactly once (mirrors TestSortAndFilterMiddleware).
func runPrePushSplitAndMerge(t *testing.T, d *Distributor, req *mimirpb.WriteRequest) *mimirpb.WriteRequest {
	t.Helper()

	cleanupCount := 0
	var got *mimirpb.WriteRequest
	next := func(_ context.Context, pushReq *Request) error {
		r, err := pushReq.WriteRequest()
		require.NoError(t, err)
		got = r
		pushReq.CleanUp()
		// If the middleware's WithCleanup wrapper cleans up again, this fires.
		pushReq.AddCleanup(func() { assert.Fail(t, "cleanup called twice") })
		return nil
	}

	ctx := user.InjectOrgID(t.Context(), "user")
	pushReq := NewParsedRequest(req, req.Size())
	pushReq.AddCleanup(func() { cleanupCount++ })
	require.NoError(t, d.prePushSplitAndMergeMiddleware(next)(ctx, pushReq))
	assert.Equal(t, 1, cleanupCount, "request cleanup must run exactly once")
	return got
}

func exemplarTraceID(e mimirpb.Exemplar) string {
	for _, l := range e.Labels {
		if l.Name == "trace_id" {
			return l.Value
		}
	}
	return ""
}

// timeseriesByMetricName returns the single timeseries whose __name__ matches,
// so assertions don't depend on the post-merge ordering of req.Timeseries.
func timeseriesByMetricName(t *testing.T, req *mimirpb.WriteRequest, name string) mimirpb.PreallocTimeseries {
	t.Helper()

	var found []mimirpb.PreallocTimeseries
	for _, ts := range req.Timeseries {
		for _, l := range ts.Labels {
			if l.Name == model.MetricNameLabel && l.Value == name {
				found = append(found, ts)
			}
		}
	}
	require.Lenf(t, found, 1, "expected exactly one timeseries named %q", name)
	return found[0]
}

func sampleTimestamps(ts mimirpb.PreallocTimeseries) []int64 {
	out := make([]int64, 0, len(ts.Samples))
	for _, s := range ts.Samples {
		out = append(out, s.TimestampMs)
	}
	return out
}

func makeTimeseriesWithCT(lbls []string, samples []mimirpb.Sample, createdTimestamp int64) mimirpb.PreallocTimeseries {
	ts := makeTimeseries(lbls, samples, nil, nil)
	ts.CreatedTimestamp = createdTimestamp
	return ts
}

// labelsWithNonStableHashCollision returns two DIFFERENT label sets that
// produce the same mimirpb.NonStableHash — the hash
// prePushSplitAndMergeMiddleware keys on. They were found with
// https://github.com/pstibrany/labels_hash_collisions. Because NonStableHash
// hashes the label adapters directly (name\xffvalue\xff, matching the
// slicelabels labels.Labels.Hash), the collision holds regardless of the labels
// build tag.
func labelsWithNonStableHashCollision() ([]mimirpb.LabelAdapter, []mimirpb.LabelAdapter) {
	ls1 := labelAdapters("__name__", "metric", "lbl1", "value", "lbl2", "l6CQ5y")
	ls2 := labelAdapters("__name__", "metric", "lbl1", "value", "lbl2", "v7uDlF")
	if mimirpb.NonStableHash(ls1) != mimirpb.NonStableHash(ls2) {
		panic("This code needs to be updated: find new labels with colliding NonStableHash values.")
	}
	return ls1, ls2
}

func TestDistributor_prePushSplitAndMergeMiddleware(t *testing.T) {
	d := newMergeTestDistributor(t, true)

	t.Run("merges samples across identical label sets", func(t *testing.T) {
		lbls := []string{model.MetricNameLabel, "series_1"}
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries(lbls, makeSamples(10, 1), nil, nil),
			makeTimeseries(lbls, makeSamples(20, 2), nil, nil),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 1)
		assert.Equal(t, mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(lbls...)), got.Timeseries[0].Labels)
		// The later object's samples are appended to the first; the existing
		// within-timeseries dedup handles any timestamp collisions downstream.
		assert.Equal(t, []int64{10, 20}, sampleTimestamps(got.Timeseries[0]))
	})

	t.Run("merges histograms and exemplars and keeps exemplar labels valid after pooled reuse", func(t *testing.T) {
		lbls := []string{model.MetricNameLabel, "series_1"}
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries(lbls, nil, makeHistograms(11, generateTestHistogram(1)), makeExemplars([]string{"trace_id", "a"}, 1, 1)),
			makeTimeseries(lbls, nil, makeHistograms(21, generateTestHistogram(1)), makeExemplars([]string{"trace_id", "b"}, 1, 1)),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 1)
		assert.Empty(t, got.Timeseries[0].Samples)
		assert.Len(t, got.Timeseries[0].Histograms, 2)
		require.Len(t, got.Timeseries[0].Exemplars, 2)

		// Smoke test that the middleware nils the duplicate's Exemplars slice
		// before returning it to the pool. The merge appends the duplicate's
		// exemplars into the survivor by shallow struct copy, so the appended
		// exemplar's Labels backing array is shared with the entry still on
		// the duplicate. If the duplicate were returned to the pool with its
		// Exemplars still set, ReusePreallocTimeseries -> ClearExemplars would
		// zero those label strings in place, corrupting the survivor. Assert
		// that both trace_id labels are still readable on the survivor after
		// the pool return.
		gotTraceIDs := []string{
			exemplarTraceID(got.Timeseries[0].Exemplars[0]),
			exemplarTraceID(got.Timeseries[0].Exemplars[1]),
		}
		assert.ElementsMatch(t, []string{"a", "b"}, gotTraceIDs)
	})

	t.Run("merges only without reordering samples", func(t *testing.T) {
		// The ingester appends the objects of a label set in order, and the float
		// samples of an object before its histograms, so merging must not change
		// the order of samples. Each object is described by its created timestamp,
		// sample types and timestamps, for example "C5 F10 H20" is an object with
		// created timestamp 5, a float at 10 and a histogram at 20.
		lbls := []string{model.MetricNameLabel, "series_1"}
		mkTS := func(desc string) mimirpb.PreallocTimeseries {
			ts := makeTimeseries(lbls, nil, nil, nil)
			for _, s := range strings.Fields(desc) {
				var ms int64
				_, err := fmt.Sscanf(s[1:], "%d", &ms)
				require.NoError(t, err)
				switch s[0] {
				case 'C':
					ts.CreatedTimestamp = ms
				case 'F':
					ts.Samples = append(ts.Samples, makeSamples(ms, 1)...)
				case 'H':
					ts.Histograms = append(ts.Histograms, makeHistograms(ms, generateTestHistogram(1))...)
				case 'E':
					ts.Exemplars = append(ts.Exemplars, makeExemplars([]string{"trace_id", "a"}, ms, 1)...)
				}
			}
			return ts
		}
		describe := func(ts mimirpb.PreallocTimeseries) string {
			var parts []string
			if ts.CreatedTimestamp != 0 {
				parts = append(parts, fmt.Sprintf("C%d", ts.CreatedTimestamp))
			}
			for _, s := range ts.Samples {
				parts = append(parts, fmt.Sprintf("F%d", s.TimestampMs))
			}
			for _, h := range ts.Histograms {
				parts = append(parts, fmt.Sprintf("H%d", h.Timestamp))
			}
			for _, e := range ts.Exemplars {
				parts = append(parts, fmt.Sprintf("E%d", e.TimestampMs))
			}
			return strings.Join(parts, " ")
		}

		for _, tc := range []struct {
			name          string
			input         []string
			expected      []string
			expectedSplit int
		}{
			{
				name:     "float followed by histogram",
				input:    []string{"F10", "H20"},
				expected: []string{"F10", "H20"},
			},
			{
				name:     "histogram followed by float",
				input:    []string{"H10", "F20"},
				expected: []string{"H10", "F20"},
			},
			{
				name:     "later duplicates merge into the latest object of the same type",
				input:    []string{"F10", "F20", "H30", "H40", "F50", "F60"},
				expected: []string{"F10 F20", "H30 H40", "F50 F60"},
			},
			{
				name:     "does not merge back into an earlier object of the same type",
				input:    []string{"F10", "H20", "F30"},
				expected: []string{"F10", "H20", "F30"},
			},
			{
				name:          "splits an object with both and does not merge a float into the histogram",
				input:         []string{"F10 H20", "F30"},
				expected:      []string{"F10", "H20", "F30"},
				expectedSplit: 1,
			},
			{
				name:          "splits an object with both and merges a histogram into the histogram",
				input:         []string{"F10 H20", "H30"},
				expected:      []string{"F10", "H20 H30"},
				expectedSplit: 1,
			},
			{
				name:     "merges exemplars into a histogram object",
				input:    []string{"H10", "E20"},
				expected: []string{"H10 E20"},
			},
			{
				name:          "splits an object with both and merges exemplars into the last run",
				input:         []string{"F10 H20", "E30"},
				expected:      []string{"F10", "H20 E30"},
				expectedSplit: 1,
			},
			{
				name:          "splits an object with both and merges the first run into exemplars",
				input:         []string{"E10", "F20 H30"},
				expected:      []string{"F20 E10", "H30"},
				expectedSplit: 1,
			},
			{
				// OTLP created-timestamp handling emits one object per distinct
				// created timestamp for a label set. They must stay separate, so
				// that each triggers its own zero-sample ingestion downstream.
				name:     "does not merge objects with different created timestamps",
				input:    []string{"C5 F10", "C6 F20"},
				expected: []string{"C5 F10", "C6 F20"},
			},
			{
				name:     "does not merge back across a different created timestamp",
				input:    []string{"C5 F10", "C6 F20", "C5 F30"},
				expected: []string{"C5 F10", "C6 F20", "C5 F30"},
			},
			{
				name:     "does not merge back across a histogram with a different created timestamp",
				input:    []string{"F10", "C5 H20", "F30"},
				expected: []string{"F10", "C5 H20", "F30"},
			},
			{
				name:     "merges consecutive objects after a created timestamp change",
				input:    []string{"C5 F10", "C5 F20", "C6 F30", "C6 F40"},
				expected: []string{"C5 F10 F20", "C6 F30 F40"},
			},
			{
				name:          "splits a single object with both in timestamp order",
				input:         []string{"F10 F20 H30 F40"},
				expected:      []string{"F10 F20", "H30", "F40"},
				expectedSplit: 1,
			},
			{
				name:          "splits with the float first on equal timestamps",
				input:         []string{"F10 H10 H20"},
				expected:      []string{"F10", "H10 H20"},
				expectedSplit: 1,
			},
			{
				name:          "splits with histograms first",
				input:         []string{"H10 F20 H30"},
				expected:      []string{"H10", "F20", "H30"},
				expectedSplit: 1,
			},
			{
				name:          "keeps exemplars on the first run of a split",
				input:         []string{"F10 H20 E5"},
				expected:      []string{"F10 E5", "H20"},
				expectedSplit: 1,
			},
			{
				name:          "keeps the created timestamp on every run of a split",
				input:         []string{"C5 H10 F20"},
				expected:      []string{"C5 H10", "C5 F20"},
				expectedSplit: 1,
			},
			{
				name:          "merges the runs of a split with the objects around it",
				input:         []string{"F5", "F10 H20", "H30"},
				expected:      []string{"F5 F10", "H20 H30"},
				expectedSplit: 1,
			},
			{
				name:          "splits every object with both after earlier merges",
				input:         []string{"F10", "F20", "H30 F40", "F50 H60"},
				expected:      []string{"F10 F20", "H30", "F40 F50", "H60"},
				expectedSplit: 2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := &mimirpb.WriteRequest{}
				for _, desc := range tc.input {
					req.Timeseries = append(req.Timeseries, mkTS(desc))
				}
				original := req.Timeseries
				splitBefore := testutil.ToFloat64(d.splitMixedTimeseries.WithLabelValues("user"))

				got := runPrePushSplitAndMerge(t, d, req)

				var actual []string
				for _, ts := range got.Timeseries {
					actual = append(actual, describe(ts))
					// Merged timeseries are returned to the pool, which clears their
					// labels in place, so the runs of a split must not share labels.
					assert.Equal(t, mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(lbls...)), ts.Labels)
				}
				assert.Equal(t, tc.expected, actual)
				assert.Equal(t, float64(tc.expectedSplit), testutil.ToFloat64(d.splitMixedTimeseries.WithLabelValues("user"))-splitBefore)
				// The slots vacated by merged or moved timeseries must not keep
				// references to them, because the slice is returned to a pool. A
				// split replaces the whole slice, so then all slots are vacated.
				vacated := original
				if tc.expectedSplit == 0 {
					vacated = original[len(got.Timeseries):]
				}
				for i, ts := range vacated {
					assert.Zerof(t, ts, "vacated slot %d", len(original)-len(vacated)+i)
				}
			})
		}
	})

	t.Run("merges identical label sets sharing a created timestamp", func(t *testing.T) {
		lbls := []string{model.MetricNameLabel, "series_1"}
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseriesWithCT(lbls, makeSamples(100, 1), 42),
			makeTimeseriesWithCT(lbls, makeSamples(200, 2), 42),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 1)
		assert.Equal(t, int64(42), got.Timeseries[0].CreatedTimestamp)
		assert.Equal(t, []int64{100, 200}, sampleTimestamps(got.Timeseries[0]))
	})

	t.Run("folds multiple duplicate label sets into the first occurrence", func(t *testing.T) {
		seriesA := []string{model.MetricNameLabel, "series_a"}
		seriesB := []string{model.MetricNameLabel, "series_b"}
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries(seriesA, makeSamples(1, 1), nil, nil),
			makeTimeseries(seriesB, makeSamples(2, 2), nil, nil),
			makeTimeseries(seriesA, makeSamples(3, 3), nil, nil),
			makeTimeseries(seriesA, makeSamples(4, 4), nil, nil),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 2)
		assert.Equal(t, []int64{1, 3, 4}, sampleTimestamps(timeseriesByMetricName(t, got, "series_a")))
		assert.Equal(t, []int64{2}, sampleTimestamps(timeseriesByMetricName(t, got, "series_b")))
	})

	t.Run("preserves distinct label sets", func(t *testing.T) {
		// Distinct label sets must never be merged. This pins the common case where
		// different labels also produce different hashes; the same-hash collision
		// case is covered by "merges duplicates whose label sets share a hash".
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "series_1"}, makeSamples(1, 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "series_2"}, makeSamples(2, 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "series_1", "zone", "a"}, makeSamples(3, 3), nil, nil),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 3)
		assert.Equal(t, []int64{1}, sampleTimestamps(got.Timeseries[0]))
		assert.Equal(t, []int64{2}, sampleTimestamps(got.Timeseries[1]))
		assert.Equal(t, []int64{3}, sampleTimestamps(got.Timeseries[2]))
	})

	t.Run("merges duplicates whose label sets share a hash", func(t *testing.T) {
		// c1 and c2 are two DIFFERENT label sets that collide on the same
		// mimirpb.NonStableHash value the middleware keys on. This exercises the
		// collision overflow path: label sets sharing a hash must each be
		// deduplicated independently and never merged into each other.
		c1, c2 := labelsWithNonStableHashCollision()
		mkTS := func(lbls []mimirpb.LabelAdapter, ts int64) mimirpb.PreallocTimeseries {
			// Each object owns its own label backing, as produced by unmarshalling,
			// so returning a removed duplicate to the pool can't corrupt a survivor.
			return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
				Labels:  slices.Clone(lbls),
				Samples: makeSamples(ts, 1),
			}}
		}
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			mkTS(c1, 10), mkTS(c2, 20), mkTS(c2, 30), mkTS(c1, 40),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 2)
		for _, ts := range got.Timeseries {
			switch {
			case slices.Equal(ts.Labels, c1):
				assert.Equal(t, []int64{10, 40}, sampleTimestamps(ts))
			case slices.Equal(ts.Labels, c2):
				assert.Equal(t, []int64{20, 30}, sampleTimestamps(ts))
			default:
				t.Fatalf("unexpected labels reached the ingester: %v", ts.Labels)
			}
		}
	})

	t.Run("passes through single-series request unchanged", func(t *testing.T) {
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "series_1"}, makeSamples(10, 1), nil, nil),
		}}

		got := runPrePushSplitAndMerge(t, d, req)

		require.Len(t, got.Timeseries, 1)
		assert.Equal(t, []int64{10}, sampleTimestamps(got.Timeseries[0]))
	})

	t.Run("passes through empty request unchanged", func(t *testing.T) {
		req := &mimirpb.WriteRequest{Timeseries: nil}

		got := runPrePushSplitAndMerge(t, d, req)

		assert.Empty(t, got.Timeseries)
	})
}

// TestDistributor_prePushSplitAndMergeMiddleware_Disabled asserts the
// middleware is a no-op for a tenant that has merge_duplicate_timeseries turned
// off, which is the default. Duplicated timeseries objects must reach the next
// PushFunc exactly as they arrived.
func TestDistributor_prePushSplitAndMergeMiddleware_Disabled(t *testing.T) {
	var defaults validation.Limits
	flagext.DefaultValues(&defaults)
	require.False(t, defaults.MergeDuplicateTimeseries, "the experimental merge must be opt-in")

	d := newMergeTestDistributor(t, false)

	lbls := []string{model.MetricNameLabel, "series_1"}
	req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseries(lbls, makeSamples(10, 1), nil, nil),
		makeTimeseries(lbls, makeSamples(20, 2), nil, nil),
	}}

	got := runPrePushSplitAndMerge(t, d, req)

	require.Len(t, got.Timeseries, 2)
	assert.Equal(t, []int64{10}, sampleTimestamps(got.Timeseries[0]))
	assert.Equal(t, []int64{20}, sampleTimestamps(got.Timeseries[1]))
}

// TestDistributor_prePushSplitAndMergeMiddleware_InterleavedDuplicates covers
// the compaction path with duplicates that are spread out rather than adjacent,
// the shape a client controls and the worst case for removal: every second
// index is dropped, so no two removals are contiguous. It pins that survivors
// keep their relative order and that each one collects its own duplicate's
// samples.
func TestDistributor_prePushSplitAndMergeMiddleware_InterleavedDuplicates(t *testing.T) {
	d := newMergeTestDistributor(t, true)

	const numSeries = 64
	ts := make([]mimirpb.PreallocTimeseries, 0, 2*numSeries)
	for s := 0; s < numSeries; s++ {
		lbls := []string{model.MetricNameLabel, fmt.Sprintf("series_%d", s)}
		ts = append(ts,
			makeTimeseries(lbls, makeSamples(int64(s), 1), nil, nil),
			makeTimeseries(lbls, makeSamples(int64(1000+s), 2), nil, nil),
		)
	}

	got := runPrePushSplitAndMerge(t, d, &mimirpb.WriteRequest{Timeseries: ts})

	require.Len(t, got.Timeseries, numSeries)
	for s, kept := range got.Timeseries {
		assert.Equal(t, fmt.Sprintf("series_%d", s), kept.Labels[0].Value, "survivors must keep their relative order")
		assert.Equal(t, []int64{int64(s), int64(1000 + s)}, sampleTimestamps(kept))
	}
}

// collidingLabelSets returns n DIFFERENT label sets that all produce the same
// mimirpb.NonStableHash. NonStableHash joins label names and values with an
// unescaped 0xff and the write request decoder does not validate label bytes, so
// a value containing 0xff is indistinguishable from a label boundary:
// {a="1\xffb\xff2"} and {a="1", b="2"} hash identically. Splitting one fixed
// token stream at different points therefore yields as many colliding label sets
// as wanted, which is what makes bounding the collision scan necessary.
func collidingLabelSets(t *testing.T, n int) [][]mimirpb.LabelAdapter {
	t.Helper()

	tokens := make([]string, 2*(n+1))
	for i := range tokens {
		tokens[i] = fmt.Sprintf("t%d", i)
	}

	sets := make([][]mimirpb.LabelAdapter, 0, n)
	for split := 0; split < n; split++ {
		// The first split labels take one token each for name and value; whatever
		// is left is folded into the final label's value.
		ls := make([]mimirpb.LabelAdapter, 0, split+1)
		for i := 0; i < split; i++ {
			ls = append(ls, mimirpb.LabelAdapter{Name: tokens[2*i], Value: tokens[2*i+1]})
		}
		ls = append(ls, mimirpb.LabelAdapter{
			Name:  tokens[2*split],
			Value: strings.Join(tokens[2*split+1:], "\xff"),
		})
		sets = append(sets, ls)
	}

	want := mimirpb.NonStableHash(sets[0])
	for i, ls := range sets {
		require.Equal(t, want, mimirpb.NonStableHash(ls), "label set %d must collide with the first", i)
		// Each split yields a different number of labels, so the sets are all
		// distinct even though they are byte-identical once hashed.
		require.Len(t, ls, i+1)
	}
	return sets
}

// TestDistributor_prePushSplitAndMergeMiddleware_BoundsCollisionScan pins the
// behaviour when a client deliberately packs one hash bucket with distinct
// label sets. The scan is capped at prePushMergeMaxCollisionCandidates label
// sets per bucket, counting the primary, so the middleware stays linear. The
// cap must only ever cost merging, never correctness: distinct label sets are
// never merged into each other and no timeseries is dropped.
func TestDistributor_prePushSplitAndMergeMiddleware_BoundsCollisionScan(t *testing.T) {
	d := newMergeTestDistributor(t, true)

	// More label sets than the middleware tracks per bucket, so the last one falls
	// outside the cap.
	numSets := prePushMergeMaxCollisionCandidates + 2
	sets := collidingLabelSets(t, numSets)

	mkTS := func(lbls []mimirpb.LabelAdapter, ts int64) mimirpb.PreallocTimeseries {
		// Each object owns its own label backing, as produced by unmarshalling, so
		// returning a removed duplicate to the pool can't corrupt a survivor.
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  slices.Clone(lbls),
			Samples: makeSamples(ts, 1),
		}}
	}

	req := &mimirpb.WriteRequest{}
	for i, ls := range sets {
		req.Timeseries = append(req.Timeseries, mkTS(ls, int64(i)))
	}
	// Duplicate one set on each side of the boundary, so the assertions pin the
	// cap exactly rather than merely pinning that some cap exists: the last set the
	// bucket tracks must still merge, and the first one it does not track must not.
	// The duplicates carry timestamp 1000+i so a merged pair is distinguishable
	// from the originals.
	dupOf := []int{0, prePushMergeMaxCollisionCandidates - 1, prePushMergeMaxCollisionCandidates, numSets - 1}
	for _, i := range dupOf {
		req.Timeseries = append(req.Timeseries, mkTS(sets[i], int64(1000+i)))
	}

	got := runPrePushSplitAndMerge(t, d, req)

	// Group the survivors by label set, keeping one entry per surviving object, so
	// that "merged into one object" and "survived as two objects" are told apart.
	objectsPerSet := make([][][]int64, numSets)
	for _, kept := range got.Timeseries {
		idx := slices.IndexFunc(sets, func(ls []mimirpb.LabelAdapter) bool { return slices.Equal(ls, kept.Labels) })
		require.GreaterOrEqual(t, idx, 0, "an unknown label set survived: %v", kept.Labels)
		objectsPerSet[idx] = append(objectsPerSet[idx], sampleTimestamps(kept))
	}

	for i, objects := range objectsPerSet {
		switch {
		case !slices.Contains(dupOf, i):
			assert.Equal(t, [][]int64{{int64(i)}}, objects, "set %d was not duplicated, so it must pass through untouched", i)
		case i < prePushMergeMaxCollisionCandidates:
			// Inside the cap: the bucket tracks this label set, so its duplicate
			// merges into it and one object survives holding both samples.
			assert.Equal(t, [][]int64{{int64(i), int64(1000 + i)}}, objects, "set %d is within the cap, so its duplicate must merge", i)
		default:
			// Outside the cap: the bucket stopped tracking label sets, so the
			// duplicate is left exactly as the client sent it. Not merging is the
			// only permitted degradation; dropping or cross-merging is not.
			assert.Equal(t, [][]int64{{int64(i)}, {int64(1000 + i)}}, objects, "set %d is beyond the cap, so its duplicate must survive unmerged", i)
		}
	}

	// Two of the four duplicates merged away, the other two survived.
	require.Len(t, got.Timeseries, numSets+2)
}

// TestDistributor_prePushSplitAndMergeMiddleware_DoesNotPoolOversizedSeenMaps
// asserts that a request big enough to grow the pooled lookup map past
// prePushMergeMaxPooledSeenEntries leaves that map out of the pool. A Go map
// keeps its buckets after clear() and clear() scans them, so pooling a map that
// one huge request grew would make every later request that picked it up pay
// for it however few timeseries it carried.
//
// The map the middleware uses is observable here because the pool is swapped for
// one whose New always hands back the same map. Doing that is safe even though
// the pool is a package-level variable: this test is not parallel, and the
// testing package only releases parallel tests once every sequential one has
// finished, so nothing else touches the pool while it is substituted.
func TestDistributor_prePushSplitAndMergeMiddleware_DoesNotPoolOversizedSeenMaps(t *testing.T) {
	for _, tc := range []struct {
		name       string
		numSeries  int
		wantPooled bool
	}{
		{name: "at the bound", numSeries: prePushMergeMaxPooledSeenEntries, wantPooled: true},
		{name: "past the bound", numSeries: prePushMergeMaxPooledSeenEntries + 1, wantPooled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seen := make(map[uint64]prePushMergeSeenEntry)
			newCalls := 0

			original := prePushMergeSeenPool
			prePushMergeSeenPool = &sync.Pool{New: func() any {
				newCalls++
				return seen
			}}
			t.Cleanup(func() { prePushMergeSeenPool = original })

			ts := make([]mimirpb.PreallocTimeseries, 0, tc.numSeries)
			for s := 0; s < tc.numSeries; s++ {
				lbls := []string{model.MetricNameLabel, fmt.Sprintf("series_%d", s)}
				ts = append(ts, makeTimeseries(lbls, makeSamples(int64(s), 1), nil, nil))
			}

			got := runPrePushSplitAndMerge(t, newMergeTestDistributor(t, true), &mimirpb.WriteRequest{Timeseries: ts})

			// Every label set is distinct, so nothing merges and the map ends up with
			// one entry per timeseries.
			require.Len(t, got.Timeseries, tc.numSeries)
			// The substituted pool starts empty and the middleware takes exactly one
			// map from it, so this pins that the map asserted on below is the one the
			// middleware actually used.
			require.Equal(t, 1, newCalls, "the middleware must have taken its map from the substituted pool")

			if tc.wantPooled {
				assert.Empty(t, seen, "a map within the bound must be cleared and returned to the pool")
			} else {
				assert.Len(t, seen, tc.numSeries, "an oversized map must be dropped rather than cleared and returned to the pool")
			}
		})
	}
}

// TestDistributor_prePushSplitAndMergeMiddleware_InvalidatesMarshalCache
// asserts that after merging into an existing timeseries, the cached marshalled
// bytes are invalidated so the merged samples/histograms/exemplars are actually
// written to the wire. The marshal cache is populated only on Unmarshal, so
// this test primes it the same way the real ingest path does before running the
// merge.
func TestDistributor_prePushSplitAndMergeMiddleware_InvalidatesMarshalCache(t *testing.T) {
	d := newMergeTestDistributor(t, true)

	lbls := []string{model.MetricNameLabel, "series_1"}
	// The first series carries only a sample or histogram; the second
	// additionally carries an exemplar, so the merge exercises every slice type.
	// Floats and histograms are never merged together, hence two cases.
	for _, tc := range []struct {
		name               string
		src                *mimirpb.WriteRequest
		expectedSamples    int
		expectedHistograms int
	}{
		{
			name: "floats",
			src: &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseries(lbls, makeSamples(10, 1), nil, nil),
				makeTimeseries(lbls, makeSamples(20, 2), nil, makeExemplars([]string{"trace_id", "b"}, 1, 1)),
			}},
			expectedSamples: 2,
		},
		{
			name: "histograms",
			src: &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseries(lbls, nil, makeHistograms(11, generateTestHistogram(1)), nil),
				makeTimeseries(lbls, nil, makeHistograms(21, generateTestHistogram(1)), makeExemplars([]string{"trace_id", "b"}, 1, 1)),
			}},
			expectedHistograms: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Prime the per-timeseries marshal cache: marshal, then unmarshal into a
			// PreallocWriteRequest (which caches the original bytes on each timeseries).
			data, err := tc.src.Marshal()
			require.NoError(t, err)
			parsed := mimirpb.PreallocWriteRequest{}
			require.NoError(t, parsed.Unmarshal(data))
			require.Len(t, parsed.Timeseries, 2)

			got := runPrePushSplitAndMerge(t, d, &parsed.WriteRequest)
			require.Len(t, got.Timeseries, 1)

			// The in-memory view is always merged; the bug is that stale cached bytes are
			// returned by Marshal(). Assert on what actually goes on the wire: re-marshal
			// and re-unmarshal, then confirm the merged data survived.
			out, err := got.Marshal()
			require.NoError(t, err)
			verify := mimirpb.PreallocWriteRequest{}
			require.NoError(t, verify.Unmarshal(out))
			require.Len(t, verify.Timeseries, 1)
			assert.Len(t, verify.Timeseries[0].Samples, tc.expectedSamples, "merged samples must survive re-marshalling")
			assert.Len(t, verify.Timeseries[0].Histograms, tc.expectedHistograms, "merged histograms must survive re-marshalling")
			assert.Len(t, verify.Timeseries[0].Exemplars, 1, "merged exemplar must survive re-marshalling")
		})
	}
}

// TestDistributor_prePushSplitAndMergeMiddleware_CountsCrossObjectDuplicates is
// an end-to-end check through the full distributor push pipeline, pinning
// exactly the behaviour issue #15550 reported: two identically-labelled objects
// carrying the same sample timestamp must be merged so the existing
// validation-time dedup sees the duplicate, counts it in
// cortex_discarded_samples_total, and forwards a single sample. Before this
// middleware both objects reached the ingesters, where the duplicate was
// silently dropped without being counted.
//
// The assertions use a duplicated sample timestamp and the discarded counter rather
// than the number of merged objects on purpose. mockIngester coalesces series by
// label set on arrival and appends their samples, so an unmerged request is
// indistinguishable from a merged one by series count alone, and a test written
// that way would still pass with the middleware removed. Running the same request
// with the limit disabled pins the difference from the other side.
func TestDistributor_prePushSplitAndMergeMiddleware_CountsCrossObjectDuplicates(t *testing.T) {
	ctx := user.InjectOrgID(t.Context(), "user")

	const (
		createdTS   = int64(50)
		duplicateTS = int64(100)
	)

	for _, mergeEnabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("merge_duplicate_timeseries=%t", mergeEnabled), func(t *testing.T) {
			var limits validation.Limits
			flagext.DefaultValues(&limits)
			limits.MergeDuplicateTimeseries = mergeEnabled
			ds, ingesters, regs, _ := prepare(t, prepConfig{
				numIngesters:    2,
				happyIngesters:  2,
				numDistributors: 1,
				limits:          &limits,
			})
			require.Len(t, regs, 1)

			lbls := []string{model.MetricNameLabel, "series_1"}
			req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseriesWithCT(lbls, makeSamples(duplicateTS, 1), createdTS),
				makeTimeseriesWithCT(lbls, makeSamples(duplicateTS, 2), createdTS),
			}}

			_, err := ds[0].Push(ctx, req)
			require.NoError(t, err)

			// The whole point of the merge: the cross-object duplicate becomes visible
			// to validateSeries and is counted. Without it, nothing is discarded.
			expectedDiscarded := ``
			if mergeEnabled {
				expectedDiscarded = `
					# HELP cortex_discarded_samples_total The total number of samples that were discarded.
					# TYPE cortex_discarded_samples_total counter
					cortex_discarded_samples_total{group="",reason="sample_duplicate_timestamp",user="user"} 1
				`
			}
			assert.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(expectedDiscarded), "cortex_discarded_samples_total"))

			expectedSamples := 2
			if mergeEnabled {
				expectedSamples = 1
			}
			sawSeries := false
			for i := range ingesters {
				for _, s := range ingesters[i].series() {
					sawSeries = true
					assert.Equal(t, createdTS, s.CreatedTimestamp, "the created timestamp must survive the middleware")
					assert.Len(t, s.Samples, expectedSamples, "unexpected number of samples reached the ingester")
				}
			}
			require.True(t, sawSeries, "expected at least one ingester to receive the series")
		})
	}
}

// BenchmarkDistributor_prePushSplitAndMergeMiddleware measures the middleware
// across the axes that matter for the distributor hot path: the flag disabled
// (default tenants pay only the entry check), and the flag enabled at several
// duplicate ratios and request sizes, plus fixed scenarios that exercise
// native-histogram merging and the NonStableHash streaming fallback for label
// sets that overflow its scratch buffer.
func BenchmarkDistributor_prePushSplitAndMergeMiddleware(b *testing.B) {
	ctx := user.InjectOrgID(context.Background(), "user")

	// build returns a fresh WriteRequest of numSeries timeseries where dupCount
	// of them share the label set of the first series. The remaining
	// numSeries-dupCount are unique. With dupCount=0 nothing merges and the
	// middleware only tracks each series; with dupCount=numSeries every series
	// merges into the first, exercising the worst case.
	build := func(numSeries, dupCount int, mkLabels func(seed int) []string, mkPayload func(seed int) ([]mimirpb.Sample, []mimirpb.Histogram)) *mimirpb.WriteRequest {
		ts := make([]mimirpb.PreallocTimeseries, 0, numSeries)
		for s := 0; s < numSeries; s++ {
			seed := s
			if s < dupCount {
				seed = 0
			}
			samples, histograms := mkPayload(s)
			ts = append(ts, makeTimeseries(mkLabels(seed), samples, histograms, nil))
		}
		return &mimirpb.WriteRequest{Timeseries: ts}
	}

	simpleLabels := func(seed int) []string {
		return []string{model.MetricNameLabel, fmt.Sprintf("series_%d", seed)}
	}
	floatPayload := func(s int) ([]mimirpb.Sample, []mimirpb.Histogram) {
		return makeSamples(int64(s), float64(s)), nil
	}
	histogramPayload := func(s int) ([]mimirpb.Sample, []mimirpb.Histogram) {
		return nil, makeHistograms(int64(s), generateTestHistogram(s))
	}
	// largeLabels emits a label set whose serialization exceeds the 1024-byte
	// scratch buffer in mimirpb.NonStableHash so the streaming fallback runs
	// (see mimirpb/compat.go). 32 labels of ~48 bytes each is well over 1KB.
	largeLabels := func(seed int) []string {
		out := make([]string, 0, 2+2*32)
		out = append(out, model.MetricNameLabel, fmt.Sprintf("series_%d", seed))
		for i := 0; i < 32; i++ {
			out = append(out, fmt.Sprintf("label_%02d", i), strings.Repeat("v", 40))
		}
		return out
	}

	cases := []struct {
		name      string
		flag      bool
		numSeries int
		dupCount  int
		mkLabels  func(int) []string
		mkPayload func(int) ([]mimirpb.Sample, []mimirpb.Histogram)
	}{
		// Default tenants: measures the entry-check overhead the middleware
		// adds to every push when the feature is off.
		{"flag_off/n=1000", false, 1000, 0, simpleLabels, floatPayload},

		// Hot path: flag on, nothing to merge. Small and large request sizes.
		{"flag_on/n=100/dup=0", true, 100, 0, simpleLabels, floatPayload},
		{"flag_on/n=1000/dup=0", true, 1000, 0, simpleLabels, floatPayload},

		// Realistic misconfigured-producer ratios.
		{"flag_on/n=1000/dup=1%", true, 1000, 10, simpleLabels, floatPayload},
		{"flag_on/n=1000/dup=10%", true, 1000, 100, simpleLabels, floatPayload},

		// Worst case: every series merges into the first.
		{"flag_on/n=1000/dup=100%", true, 1000, 1000, simpleLabels, floatPayload},

		// Native-histogram merge path.
		{"flag_on/n=500/histograms/dup=10%", true, 500, 50, simpleLabels, histogramPayload},

		// Large label sets that force NonStableHash streaming fallback.
		{"flag_on/n=200/largeLabels/dup=10%", true, 200, 20, largeLabels, floatPayload},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var limits validation.Limits
			flagext.DefaultValues(&limits)
			limits.MergeDuplicateTimeseries = tc.flag

			ds, _, _, _ := prepare(b, prepConfig{numDistributors: 1, limits: &limits})
			noop := func(context.Context, *Request) error { return nil }
			fn := ds[0].prePushSplitAndMergeMiddleware(noop)

			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				// The middleware consumes the request: it merges in place, returns
				// duplicates to the timeseries pool and truncates the slice. So each
				// iteration needs a freshly built request, and it cannot share
				// TimeSeries pointers with a template the way
				// cloneWriteRequestForBench does. Build it with the timer stopped,
				// which excludes both its time and its allocations from the report,
				// rather than pre-generating b.N requests up front: at this
				// microsecond-scale cost per op the benchmark calibrates to a b.N
				// large enough that holding numSeries timeseries per iteration alive
				// at once would exhaust memory.
				b.StopTimer()
				req := build(tc.numSeries, tc.dupCount, tc.mkLabels, tc.mkPayload)
				pushReq := NewParsedRequest(req, req.Size())
				b.StartTimer()

				require.NoError(b, fn(ctx, pushReq))
			}
		})
	}
}

// BenchmarkDistributor_prePushSplitAndMergeMiddleware_TwoSeries measures the
// middleware on requests composed of exactly two timeseries that share the same
// label set, with the merge_duplicate_timeseries limit turned on and off for
// each scenario. The scenarios mirror the ones added in PR #10145 for the
// within-timeseries dedup, so opt-in cost and default-path cost can be read off
// directly:
//
//	go test -run '^$' -bench BenchmarkDistributor_prePushSplitAndMergeMiddleware_TwoSeries \
//	    -benchtime=1000x -count=6 -benchmem -tags=netgo,stringlabels ./pkg/distributor
//	benchstat -col /merge <out>
//
// With merge=false the middleware early-exits; with merge=true it hashes both
// series, verifies they match, appends samples/histograms/exemplars from the
// second into the first, nils the pooled slices on the duplicate and returns
// it to the pool. The 80K scenarios dominate opt-in cost because they exercise
// per-sample append.
func BenchmarkDistributor_prePushSplitAndMergeMiddleware_TwoSeries(b *testing.B) {
	ctx := user.InjectOrgID(context.Background(), "user")
	lbls := []string{model.MetricNameLabel, "series_1"}

	// twoSeriesFloats builds a 2-timeseries request with the same label set,
	// carrying floatsPerSeries samples in each series at distinct timestamps.
	// Suitable for the small "no timestamp duplication" scenarios (1 or 2
	// samples per series) where after merge every sample survives downstream
	// within-timeseries dedup.
	twoSeriesFloats := func(floatsPerSeries int) *mimirpb.WriteRequest {
		buildOne := func(offset int) mimirpb.PreallocTimeseries {
			samples := make([]mimirpb.Sample, floatsPerSeries)
			for i := 0; i < floatsPerSeries; i++ {
				samples[i] = mimirpb.Sample{TimestampMs: int64(offset + i), Value: float64(i)}
			}
			return makeTimeseries(lbls, samples, nil, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(floatsPerSeries),
		}}
	}

	// twoSeriesHistograms is the histogram counterpart of twoSeriesFloats.
	twoSeriesHistograms := func(histogramsPerSeries int) *mimirpb.WriteRequest {
		buildOne := func(offset int) mimirpb.PreallocTimeseries {
			histograms := make([]mimirpb.Histogram, histogramsPerSeries)
			for i := 0; i < histogramsPerSeries; i++ {
				histograms[i] = mimirpb.FromHistogramToHistogramProto(int64(offset+i), generateTestHistogram(i))
			}
			return makeTimeseries(lbls, nil, histograms, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(histogramsPerSeries),
		}}
	}

	// twoSeriesMixed carries both floats and histograms per series, again at
	// distinct timestamps.
	twoSeriesMixed := func(floatsPerSeries, histogramsPerSeries int) *mimirpb.WriteRequest {
		buildOne := func(offset int) mimirpb.PreallocTimeseries {
			samples := make([]mimirpb.Sample, floatsPerSeries)
			for i := 0; i < floatsPerSeries; i++ {
				samples[i] = mimirpb.Sample{TimestampMs: int64(offset + i), Value: float64(i)}
			}
			histograms := make([]mimirpb.Histogram, histogramsPerSeries)
			for i := 0; i < histogramsPerSeries; i++ {
				histograms[i] = mimirpb.FromHistogramToHistogramProto(int64(offset+i), generateTestHistogram(i))
			}
			return makeTimeseries(lbls, samples, histograms, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(max(floatsPerSeries, histogramsPerSeries)),
		}}
	}

	// The 80K scenarios mirror PR #10145's within-timeseries generator so
	// benchstat numbers here are directly comparable to that PR's. Each
	// scenario carries 80K items (samples, histograms, or both) across the
	// pair of timeseries, all sharing one timestamp, split into 40K
	// duplicated values (value=0, matching #10145's "same value" bucket)
	// and 40K unique values (matching #10145's "different values" bucket).
	// Downstream within-timeseries dedup does not run in this benchmark
	// (next is noop); the numbers reflect the middleware's per-sample
	// append cost only.
	const (
		sharedTS       = int64(1000)
		sameValueCount = 40_000
		diffValueCount = 40_000
		perSeriesCount = (sameValueCount + diffValueCount) / 2
		sharedValue    = 0.0
	)

	twoSeriesFloats80KSameTimestamp := func() *mimirpb.WriteRequest {
		buildOne := func(diffValueOffset int) mimirpb.PreallocTimeseries {
			samples := make([]mimirpb.Sample, 0, perSeriesCount)
			for i := 0; i < sameValueCount/2; i++ {
				samples = append(samples, mimirpb.Sample{TimestampMs: sharedTS, Value: sharedValue})
			}
			for i := 0; i < diffValueCount/2; i++ {
				samples = append(samples, mimirpb.Sample{TimestampMs: sharedTS, Value: float64(diffValueOffset + i + 1)})
			}
			return makeTimeseries(lbls, samples, nil, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(diffValueCount / 2),
		}}
	}

	twoSeriesHistograms80KSameTimestamp := func() *mimirpb.WriteRequest {
		buildOne := func(diffValueOffset int) mimirpb.PreallocTimeseries {
			histograms := make([]mimirpb.Histogram, 0, perSeriesCount)
			for i := 0; i < sameValueCount/2; i++ {
				histograms = append(histograms, mimirpb.FromHistogramToHistogramProto(sharedTS, generateTestHistogram(0)))
			}
			for i := 0; i < diffValueCount/2; i++ {
				histograms = append(histograms, mimirpb.FromHistogramToHistogramProto(sharedTS, generateTestHistogram(diffValueOffset+i+1)))
			}
			return makeTimeseries(lbls, nil, histograms, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(diffValueCount / 2),
		}}
	}

	twoSeriesMixed80KSameTimestamp := func() *mimirpb.WriteRequest {
		buildOne := func(diffValueOffset int) mimirpb.PreallocTimeseries {
			samples := make([]mimirpb.Sample, 0, perSeriesCount)
			histograms := make([]mimirpb.Histogram, 0, perSeriesCount)
			for i := 0; i < sameValueCount/2; i++ {
				samples = append(samples, mimirpb.Sample{TimestampMs: sharedTS, Value: sharedValue})
				histograms = append(histograms, mimirpb.FromHistogramToHistogramProto(sharedTS, generateTestHistogram(0)))
			}
			for i := 0; i < diffValueCount/2; i++ {
				samples = append(samples, mimirpb.Sample{TimestampMs: sharedTS, Value: float64(diffValueOffset + i + 1)})
				histograms = append(histograms, mimirpb.FromHistogramToHistogramProto(sharedTS, generateTestHistogram(diffValueOffset+i+1)))
			}
			return makeTimeseries(lbls, samples, histograms, nil)
		}
		return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			buildOne(0),
			buildOne(diffValueCount / 2),
		}}
	}

	scenarios := []struct {
		name  string
		build func() *mimirpb.WriteRequest
	}{
		{"1_float_sample", func() *mimirpb.WriteRequest { return twoSeriesFloats(1) }},
		{"1_histogram", func() *mimirpb.WriteRequest { return twoSeriesHistograms(1) }},
		{"1_float_and_1_histogram", func() *mimirpb.WriteRequest { return twoSeriesMixed(1, 1) }},
		{"2_float_samples", func() *mimirpb.WriteRequest { return twoSeriesFloats(2) }},
		{"2_histograms", func() *mimirpb.WriteRequest { return twoSeriesHistograms(2) }},
		{"2_floats_and_2_histograms", func() *mimirpb.WriteRequest { return twoSeriesMixed(2, 2) }},
		{"80k_float_samples_shared_timestamp", twoSeriesFloats80KSameTimestamp},
		{"80k_histograms_shared_timestamp", twoSeriesHistograms80KSameTimestamp},
		{"80k_floats_and_80k_histograms_shared_timestamp", twoSeriesMixed80KSameTimestamp},
	}

	for _, scn := range scenarios {
		b.Run(scn.name, func(b *testing.B) {
			for _, enabled := range []bool{false, true} {
				b.Run(fmt.Sprintf("merge=%t", enabled), func(b *testing.B) {
					var limits validation.Limits
					flagext.DefaultValues(&limits)
					limits.MergeDuplicateTimeseries = enabled

					ds, _, _, _ := prepare(b, prepConfig{numDistributors: 1, limits: &limits})
					noop := func(context.Context, *Request) error { return nil }
					fn := ds[0].prePushSplitAndMergeMiddleware(noop)

					b.ReportAllocs()
					b.ResetTimer()
					for n := 0; n < b.N; n++ {
						// Rebuild per iteration: the middleware consumes the request in
						// place (merges, returns duplicates to the pool, truncates the
						// slice). Sharing pointers with a template across iterations
						// would let the pool hand a duplicate's backing array to the
						// next iteration's builder, corrupting it. Build time is
						// excluded from the measurement via StopTimer.
						b.StopTimer()
						req := scn.build()
						pushReq := NewParsedRequest(req, req.Size())
						b.StartTimer()

						require.NoError(b, fn(ctx, pushReq))
					}
				})
			}
		})
	}
}
