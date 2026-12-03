// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Once retention expired a series' data, the series API and the label lookups over that data's range no longer see the
// series, like the TSDB's once it deleted the block: also when the data is in a cold block retention keeps for other
// data, as the block an early compaction wrote for the series a partition no longer owns, which expires with only their
// samples, or the block of an idle eviction spanning the cutoff, until the cold merge rewrites it.
func TestEngineSeriesAPIOverExpiredColdDataMatchesPrometheus(t *testing.T) {
	const (
		retention = 10 * time.Second
		step      = 5 * time.Second
	)
	minute := time.Minute.Milliseconds()
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{
		Shards: 4, RetentionMs: retention.Milliseconds(), IdleEvictionMs: 30 * minute, SecondaryHashFunction: secondaryHash,
	})
	require.NoError(t, err)
	heads := [2]headUnderTest{openRetainingPrometheus(t, differentialOptions{}, retention, tsdb.MinBlockReloadInterval), engine}
	t.Cleanup(func() {
		for _, head := range heads {
			_ = head.Close()
		}
	})
	active := promlabels.FromStrings("__name__", "active")
	idle := promlabels.FromStrings("__name__", "idle")
	nonOwned := promlabels.FromStrings("__name__", "non_owned")
	refs := [2]map[string]storage.SeriesRef{{}, {}}
	appendRange := func(from int64, ends map[*promlabels.Labels]int64) {
		for index, head := range heads {
			app := head.Appender(context.Background())
			for lset, end := range ends {
				for ts := from; ts < end; ts += minute {
					ref, err := app.Append(refs[index][lset.String()], *lset, 0, ts, float64(ts), nil, nil, storage.AppendV2Options{})
					require.NoError(t, err)
					refs[index][lset.String()] = ref
				}
			}
			require.NoError(t, app.Commit())
		}
	}
	compact := func() {
		for _, head := range heads {
			require.NoError(t, head.Compact(context.Background()))
		}
	}
	reloaded := func() { time.Sleep(tsdb.MinBlockReloadInterval * 11 / 10) }

	type lookups struct{ series, names, values []string }
	lookup := func(head headUnderTest, mint, maxt int64) lookups {
		ctx := context.Background()
		q, err := head.Querier(mint, maxt)
		require.NoError(t, err)
		defer q.Close()
		var out lookups
		set := q.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt, Func: "series"}, promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+"))
		out.series = []string{}
		for set.Next() {
			out.series = append(out.series, set.At().Labels().String())
		}
		require.NoError(t, set.Err())
		names, _, err := q.LabelNames(ctx, nil)
		require.NoError(t, err)
		values, _, err := q.LabelValues(ctx, "__name__", nil)
		require.NoError(t, err)
		out.names, out.values = nonNil(names), nonNil(values)
		return out
	}
	compare := func(name string, mint, maxt int64) bool {
		matcher := promlabels.MustNewMatcher(promlabels.MatchRegexp, "__name__", ".+")
		require.Equal(t, querySamples(t, heads[0], mint, maxt, nil, matcher), querySamples(t, heads[1], mint, maxt, nil, matcher), "%s: samples", name)
		want, got := lookup(heads[0], mint, maxt), lookup(heads[1], mint, maxt)
		return assert.Equal(t, want, got, "%s: series and label lookups over [%d, %d] min, Prometheus then the engine", name, mint/minute, maxt/minute)
	}

	// The first range's first hour and a half: the idle series stops after half an hour, which the engine evicts.
	appendRange(0, map[*promlabels.Labels]int64{&idle: 30 * minute, &active: 90 * minute, &nonOwned: 90 * minute})
	compact()
	// The ingester's early compaction of the series the partition no longer owns, which then come back.
	for index, head := range heads {
		require.NoError(t, head.CompactSelectedSeries([]storage.SeriesRef{refs[index][nonOwned.String()]}))
	}
	earlyWritten := time.Now()
	time.Sleep(step)
	// Past half a range after the first one: the head compaction writes the first range's block.
	firstRangeStarted := time.Now()
	appendRange(90*minute, map[*promlabels.Labels]int64{&active: 210 * minute, &nonOwned: 210 * minute})
	compact()
	firstRangeWritten := time.Now()
	appendRange(210*minute, map[*promlabels.Labels]int64{&active: 330 * minute, &nonOwned: 330 * minute})
	compact()

	// The early compaction's block expired, the first range's not yet.
	time.Sleep(time.Until(earlyWritten.Add(retention + step/4)))
	compact()
	reloaded()
	coldMerges.waitIdle()
	require.True(t, time.Now().Before(firstRangeStarted.Add(retention)), "the first range's block expired already: the test ran too slowly")
	compare("once the early compaction's block expired", 0, 80*minute)
	compare("once the early compaction's block expired, whole range", 0, 12*60*minute)

	// The first range's block expired.
	time.Sleep(time.Until(firstRangeWritten.Add(retention + step/4)))
	compact()
	reloaded()
	coldMerges.waitIdle()
	compare("once the first range's block expired", 0, 80*minute)
}
