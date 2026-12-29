// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
)

func TestTrackerActiveSeriesPurgeAndCount(t *testing.T) {
	store := openActiveSeriesTestDB(t)
	config, err := asmodel.NewCustomTrackersConfig(map[string]string{"api": `{job="api"}`})
	require.NoError(t, err)
	tracker := activeseries.NewActiveSeries(asmodel.NewMatchers(config), time.Minute, nil)
	db := &prometheusEngine{db: store, activeSeries: tracker}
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

func TestPrometheusActiveSeriesReload(t *testing.T) {
	cfg, err := asmodel.NewCustomTrackersConfig(map[string]string{"api": `{job="api"}`})
	require.NoError(t, err)
	tracker := activeseries.NewActiveSeries(asmodel.NewMatchers(cfg), time.Minute, nil)
	e := &prometheusEngine{db: openActiveSeriesTestDB(t), activeSeries: tracker, logger: log.NewNopLogger()}
	require.Nil(t, e.reloadActiveSeriesConfig(cfg, nil))
	cost := &costattribution.ActiveSeriesTracker{}
	require.Nil(t, e.reloadActiveSeriesConfig(cfg, cost))
	require.Same(t, cost, tracker.CostAttributionTracker())
	require.Equal(t, []string{"api"}, e.activeSeriesMatcherNames())
	require.Equal(t, []string{"api"}, e.reloadActiveSeriesConfig(asmodel.CustomTrackersConfig{}, nil))
	require.Empty(t, e.activeSeriesMatcherNames())
	require.Nil(t, tracker.CostAttributionTracker())
}
