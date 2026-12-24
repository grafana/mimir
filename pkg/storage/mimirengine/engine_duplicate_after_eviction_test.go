// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Without an out-of-order window, a series the engine evicted for being idle rejects an older sample and a new value
// at its last timestamp, as Prometheus's head does, which still holds the series: queries return one value
// per series and timestamp. Also while the eviction writes the series' cold block, and after a restart.
func TestEngineIdleEvictedSeriesRejectsDuplicatesLikePrometheus(t *testing.T) {
	const minute = int64(60_000)
	base := int64(10) * 60 * minute
	lagging := promlabels.FromStrings("__name__", "metric", "gen", "9999")
	current := promlabels.FromStrings("__name__", "metric", "gen", "0")
	hist := func(count uint64) *histogram.Histogram {
		return &histogram.Histogram{Count: count, Sum: float64(count), Schema: 0, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
	}
	type sample struct {
		t int64
		v float64
		h *histogram.Histogram
	}
	for _, tc := range []struct {
		name                string
		first, again, older sample
		duringFreeze        bool
		restart             bool
	}{
		{name: "float after eviction", first: sample{t: base, v: 1}, again: sample{t: base, v: 2}, older: sample{t: base - minute, v: 3}},
		{name: "histogram after eviction", first: sample{t: base, h: hist(39)}, again: sample{t: base, h: hist(139)}, older: sample{t: base - minute, h: hist(7)}},
		{name: "float while the cold block is written", first: sample{t: base, v: 1}, again: sample{t: base, v: 2}, older: sample{t: base - minute, v: 3}, duringFreeze: true},
		{name: "float after eviction and a restart", first: sample{t: base, v: 1}, again: sample{t: base, v: 2}, older: sample{t: base - minute, v: 3}, restart: true},
		{name: "histogram after eviction and a restart", first: sample{t: base, h: hist(39)}, again: sample{t: base, h: hist(139)}, older: sample{t: base - minute, h: hist(7)}, restart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			engineDir, referenceDir := t.TempDir(), t.TempDir()
			options := EngineOptions{Shards: 4, IdleEvictionMs: 25 * minute, SecondaryHashFunction: secondaryHash}
			engine, err := OpenEngine(engineDir, "tenant", options)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			reference := openPrometheus(t, referenceDir, differentialOptions{}, nil)
			t.Cleanup(func() { require.NoError(t, reference.db.Close()) })

			appendTo := func(head headUnderTest, lset promlabels.Labels, s sample) error {
				app := head.Appender(ctx)
				if _, err := app.Append(0, lset, 0, s.t, s.v, s.h, nil, storage.AppendV2Options{}); err != nil {
					require.NoError(t, app.Rollback())
					return err
				}
				return app.Commit()
			}
			appendBoth := func(lset promlabels.Labels, s sample) {
				require.NoError(t, appendTo(engine, lset, s))
				require.NoError(t, appendTo(reference, lset, s))
			}
			// What the reference does with the samples the lagging series takes again, and what the engine does.
			var referenceErrs, engineErrs []string
			appendAgain := func() {
				for _, s := range []sample{tc.older, tc.again} {
					referenceErrs = append(referenceErrs, fmt.Sprint(appendTo(reference, lagging, s)))
					engineErrs = append(engineErrs, fmt.Sprint(appendTo(engine, lagging, s)))
				}
			}

			appendBoth(lagging, tc.first)
			// The head's newest sample is more than the idle eviction ahead of the lagging series', within the hour
			// appenders accept in order.
			appendBoth(current, sample{t: base + 35*minute, v: 1})
			if tc.duringFreeze {
				appended := false
				withFreezeUnlockedHook(t, func() {
					if !appended {
						appended = true
						appendAgain()
					}
				})
				require.NoError(t, engine.Compact(ctx))
				require.True(t, appended, "the eviction wrote a cold block")
			} else {
				require.NoError(t, engine.Compact(ctx))
				require.Equal(t, uint64(1), engine.NumSeries(), "the engine evicted the lagging series")
				if tc.restart {
					require.NoError(t, engine.Close())
					engine, err = OpenEngine(engineDir, "tenant", options)
					require.NoError(t, err)
					require.Equal(t, uint64(1), engine.NumSeries(), "the lagging series is still out of the head")
					require.NoError(t, reference.db.Close())
					reference = openPrometheus(t, referenceDir, differentialOptions{}, nil)
				}
				appendAgain()
			}
			require.Equal(t, uint64(2), reference.NumSeries(), "Prometheus's head still holds the lagging series")

			assert.Equal(t, referenceErrs, engineErrs, "the appends of an older sample, then of a new value at the last timestamp")
			assert.Equal(t, valuesByTimestamp(t, reference, lagging), valuesByTimestamp(t, engine, lagging), "the lagging series' values at each timestamp")
		})
	}
}

// valuesByTimestamp reads every chunk of the series, overlapping ones included, like the ingester's QueryStream
// clients: the distinct values at each timestamp.
func valuesByTimestamp(t *testing.T, head headUnderTest, lset promlabels.Labels) map[int64][]string {
	q, err := head.ChunkQuerier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	defer q.Close()
	var matchers []*promlabels.Matcher
	lset.Range(func(l promlabels.Label) {
		matchers = append(matchers, promlabels.MustNewMatcher(promlabels.MatchEqual, l.Name, l.Value))
	})
	out := map[int64][]string{}
	set := q.Select(context.Background(), true, nil, matchers...)
	for set.Next() {
		chunks := set.At().Iterator(nil)
		for chunks.Next() {
			values := chunks.At().Chunk.Iterator(nil)
			for typ := values.Next(); typ != chunkenc.ValNone; typ = values.Next() {
				var (
					ts    int64
					value string
				)
				switch typ {
				case chunkenc.ValFloat:
					var v float64
					ts, v = values.At()
					value = fmt.Sprint(v)
				case chunkenc.ValHistogram:
					var h *histogram.Histogram
					ts, h = values.AtHistogram(nil)
					h.CounterResetHint = histogram.UnknownCounterReset
					value = h.String()
				case chunkenc.ValFloatHistogram:
					var h *histogram.FloatHistogram
					ts, h = values.AtFloatHistogram(nil)
					h.CounterResetHint = histogram.UnknownCounterReset
					value = h.String()
				}
				if !slices.Contains(out[ts], value) {
					out[ts] = append(out[ts], value)
				}
			}
			require.NoError(t, values.Err())
		}
		require.NoError(t, chunks.Err())
	}
	require.NoError(t, set.Err())
	return out
}
