// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"math"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"
)

// A series with a sample an appender hasn't committed yet stays in the head until it commits, like Prometheus's head
// series pending a commit: the idle eviction, the head's garbage collection, the compaction of selected series and
// retention leave it, also when the sample comes while its cold block is written, so the sample isn't dropped at the
// commit.
func TestEngineKeepsASeriesWithAPendingSampleUntilItsAppenderCommits(t *testing.T) {
	ctx := context.Background()
	const minute = int64(60_000)
	base := int64(10) * 60 * minute
	compact := func(t *testing.T, engine *Engine, _ uint64) { require.NoError(t, engine.Compact(ctx)) }
	for _, c := range []struct {
		name           string
		idleEvictionMs int64
		// The newest sample of another series, which the head's max time is, and the lagging series' pending sample.
		latest, pendingAt int64
		// Whether the pending sample is appended while the compaction writes the series' cold block.
		whileFreezing bool
		evict         func(t *testing.T, engine *Engine, ref uint64)
	}{
		{name: "idle eviction", idleEvictionMs: 30 * minute, latest: base + 40*minute, pendingAt: base + minute, evict: compact},
		{name: "idle eviction while freezing", idleEvictionMs: 30 * minute, latest: base + 40*minute, pendingAt: base + minute, whileFreezing: true, evict: compact},
		// The head spans more than one and a half block ranges: the compaction truncates it, and collects the lagging
		// series, without samples since.
		{name: "head compaction", latest: base + 210*minute, pendingAt: base + 180*minute, evict: compact},
		{name: "head compaction while freezing", latest: base + 210*minute, pendingAt: base + 180*minute, whileFreezing: true, evict: compact},
		{name: "selected series", latest: base + 40*minute, pendingAt: base + minute, evict: func(t *testing.T, engine *Engine, ref uint64) {
			require.NoError(t, engine.CompactSelectedSeries([]storage.SeriesRef{storage.SeriesRef(ref)}))
		}},
		{name: "retention", latest: base + 40*minute, pendingAt: base + minute, evict: func(t *testing.T, engine *Engine, _ uint64) {
			require.NoError(t, engine.prune(&retained{cutoff: math.MaxInt64}, math.MinInt64))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, IdleEvictionMs: c.idleEvictionMs, SecondaryHashFunction: secondaryHash})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			lagging := promlabels.FromStrings("__name__", "metric", "pod", "lagging")
			app := engine.Appender(ctx)
			ref, err := app.Append(0, lagging, 0, base, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			_, err = app.Append(0, promlabels.FromStrings("__name__", "metric", "pod", "current"), 0, c.latest, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			require.NoError(t, app.Commit())

			app = engine.Appender(ctx)
			appendPending := func() {
				_, err := app.Append(ref, lagging, 0, c.pendingAt, 2, nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
			}
			if c.whileFreezing {
				appended := false
				withFreezeUnlockedHook(t, func() {
					if !appended {
						appended = true
						appendPending()
					}
				})
				c.evict(t, engine, uint64(ref))
				require.True(t, appended, "the compaction froze the lagging series")
			} else {
				appendPending()
				c.evict(t, engine, uint64(ref))
			}
			require.NoError(t, app.Commit())

			got := querySamples(t, engine, c.pendingAt, c.pendingAt, nil, promlabels.MustNewMatcher(promlabels.MatchEqual, "pod", "lagging"))
			require.Len(t, got, 1)
			require.Equal(t, lagging.String(), got[0].labels)
			require.Equal(t, []decodedSample{{t: c.pendingAt, f: math.Float64bits(2), typ: chunkenc.ValFloat}}, got[0].samples)
			requireUnpinned(t, engine)
		})
	}
}

// A series an appender rolled back a sample of leaves the head at the next idle eviction.
func TestEngineLetsASeriesGoOnceItsAppenderRollsBack(t *testing.T) {
	ctx := context.Background()
	const minute = int64(60_000)
	base := int64(10) * 60 * minute
	engine, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, IdleEvictionMs: 30 * minute, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	lagging := promlabels.FromStrings("__name__", "metric", "pod", "lagging")
	app := engine.Appender(ctx)
	ref, err := app.Append(0, lagging, 0, base, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	_, err = app.Append(0, promlabels.FromStrings("__name__", "metric", "pod", "current"), 0, base+40*minute, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	app = engine.Appender(ctx)
	_, err = app.Append(ref, lagging, 0, base+minute, 2, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Rollback())
	requireUnpinned(t, engine)
	require.NoError(t, engine.Compact(ctx))
	require.Equal(t, uint64(1), engine.NumSeries(), "the engine evicted the lagging series")
}

// requireUnpinned checks that no appender keeps a series in the head any more.
func requireUnpinned(t *testing.T, engine *Engine) {
	for _, shard := range engine.store.shards {
		if tenant := shard.tenant.Load(); tenant != nil {
			require.Empty(t, tenant.pending)
		}
	}
	require.Empty(t, engine.store.samplePins.open)
}
