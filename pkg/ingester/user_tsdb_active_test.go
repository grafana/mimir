// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"testing"
	"time"

	"github.com/grafana/dskit/ring"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
)

func TestNativeActiveSeriesUsesLastPurgeCutoff(t *testing.T) {
	now := time.Unix(3600, 0)
	cfg := Config{}
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = time.Hour
	head := &testNativeActiveHead{}
	db := &userTSDB{cfg: &cfg}
	db.initActiveSeries(head, nil, nil)
	require.Nil(t, db.ingestTracker)

	require.Equal(t, 3, db.activeSeriesCounts(now).Total)
	require.Equal(t, now.Add(-time.Hour), head.cutoff)

	// A count at an earlier time must not bring back already expired series.
	require.Equal(t, 3, db.activeSeriesCounts(now.Add(-time.Minute)).Total)
	require.Equal(t, now.Add(-time.Hour), head.cutoff)

	require.Equal(t, 3, db.activeSeriesTotal(now.Add(time.Minute)))
	require.Equal(t, now.Add(-time.Hour), head.cutoff)
	require.Equal(t, 3, db.purgeAndCountActiveSeries(now.Add(time.Minute)))
	require.Equal(t, now.Add(time.Minute-time.Hour), head.cutoff)
	db.activeRefs(now.Add(2 * time.Minute))
	require.Equal(t, now.Add(time.Minute-time.Hour), head.cutoff)
}

type testNativeActiveHead struct {
	engineHead
	cutoff      time.Time
	matchers    *asmodel.Matchers
	cost        costAttributionSink
	deactivated []storage.SeriesRef
	cleared     bool
}

func (h *testNativeActiveHead) ActiveSeries(cutoff time.Time) activeCounts {
	h.cutoff = cutoff
	return activeCounts{Total: 3}
}

func (h *testNativeActiveHead) ActiveRefs(cutoff time.Time) activeseries.ActiveRefs {
	h.cutoff = cutoff
	return nil
}

func (h *testNativeActiveHead) SetActiveTrackers(m *asmodel.Matchers)       { h.matchers = m }
func (h *testNativeActiveHead) SetCostAttribution(sink costAttributionSink) { h.cost = sink }
func (h *testNativeActiveHead) DeactivateAll()                              { h.cleared = true }
func (h *testNativeActiveHead) DeactivateSeries(refs []storage.SeriesRef)   { h.deactivated = refs }

func (*testNativeActiveHead) Ownership(_ ring.TokenRanges, onNonOwned func(storage.SeriesRef)) int {
	onNonOwned(2)
	onNonOwned(4)
	return 3
}

func TestActiveSeriesTrackingSelection(t *testing.T) {
	tracker := activeseries.NewActiveSeries(asmodel.NewMatchers(asmodel.CustomTrackersConfig{}), time.Minute, nil)
	cfg := Config{}
	db := &userTSDB{cfg: &cfg, db: &prometheusEngine{db: openActiveSeriesTestDB(t)}, activeSeries: tracker}
	db.initActiveSeries(&testNativeActiveHead{}, nil, nil)
	require.Nil(t, db.ingestTracker)
	require.Same(t, tracker, db.activeRefs(time.Now()))
	require.Zero(t, db.activeSeriesTotal(time.Now()))

	cfg.ActiveSeriesMetrics.Enabled = true
	db.initActiveSeries(nil, nil, nil)
	require.Same(t, tracker, db.ingestTracker)
	require.Same(t, tracker, db.activeRefs(time.Now()))
}

func TestNativeActiveSeriesOwnership(t *testing.T) {
	head := &testNativeActiveHead{}
	db := &userTSDB{nativeActive: head, activeSeries: activeseries.NewActiveSeries(asmodel.NewMatchers(asmodel.CustomTrackersConfig{}), time.Minute, nil)}
	nonOwned := map[storage.SeriesRef]struct{}{}
	require.Equal(t, 3, db.deactivateNonOwnedSeries(head, nonOwned))
	require.Equal(t, []storage.SeriesRef{2, 4}, head.deactivated)
	require.Equal(t, map[storage.SeriesRef]struct{}{2: {}, 4: {}}, nonOwned)
	db.deactivateAllSeries()
	require.True(t, head.cleared)
}

func TestNativeActiveSeriesConfigReload(t *testing.T) {
	store := openActiveSeriesTestDB(t)
	initial := asmodel.NewMatchers(asmodel.CustomTrackersConfig{})
	cost := &costattribution.ActiveSeriesTracker{}
	head := &testNativeActiveHead{}
	db := &userTSDB{
		cfg:          &Config{},
		db:           &prometheusEngine{db: store},
		activeSeries: activeseries.NewActiveSeries(initial, time.Minute, cost),
	}
	db.cfg.ActiveSeriesMetrics.Enabled = true
	db.initActiveSeries(head, initial, cost)
	require.Same(t, initial, head.matchers)
	require.Same(t, cost, head.cost)

	config, err := asmodel.NewCustomTrackersConfig(map[string]string{"api": `{job="api"}`})
	require.NoError(t, err)
	updated := asmodel.NewMatchers(config)
	db.reloadActiveSeriesConfig(updated, cost, true, false)
	require.Same(t, updated, head.matchers)
	require.Equal(t, updated.MatcherNames(), db.activeSeries.CurrentMatcherNames())
	db.reloadActiveSeriesConfig(updated, nil, false, true)
	require.True(t, head.cost == nil, "a typed nil would still receive attribution calls")
}

func TestTrackerActiveSeriesPurgeAndCount(t *testing.T) {
	store := openActiveSeriesTestDB(t)
	config, err := asmodel.NewCustomTrackersConfig(map[string]string{"api": `{job="api"}`})
	require.NoError(t, err)
	tracker := activeseries.NewActiveSeries(asmodel.NewMatchers(config), time.Minute, nil)
	db := trackerActiveSeries{head: prometheusHead{store.Head()}, tracker: tracker}
	now := time.Now()
	tracker.UpdateSeries(labels.FromStrings("job", "expired"), 1, now.Add(-2*time.Minute), -1, false, nil)
	tracker.UpdateSeries(labels.FromStrings("job", "api"), 2, now, 5, true, nil)

	require.Equal(t, 2, db.activeSeriesTotal(now))
	require.Equal(t, 1, db.purgeAndCountActiveSeries(now))
	require.False(t, db.activeRefs(now).ContainsRef(1))
	require.Equal(t, activeCounts{
		Total: 1, OTLP: 1, NativeHistograms: 1, NativeHistogramBuckets: 5,
		Trackers: []trackerCounts{{Total: 1, NativeHistograms: 1, NativeHistogramBuckets: 5}},
	}, db.activeSeriesCounts(now))
}

func openActiveSeriesTestDB(t *testing.T) *tsdb.DB {
	t.Helper()
	store, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, tsdb.DefaultOptions(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}
