// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	querier_stats "github.com/grafana/mimir/pkg/querier/stats"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
)

// otlpTarget is one OTLP resource's gauge, as a scrape of a target pushes it.
type otlpTarget struct {
	instance string
	// The resource's descriptive attributes.
	descriptive map[string]string
	pods        int
}

// otlpPush is a request with each target's gauge at one timestamp.
func otlpPush(at time.Time, targets ...otlpTarget) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for _, target := range targets {
		rm := md.ResourceMetrics().AppendEmpty()
		attrs := rm.Resource().Attributes()
		attrs.PutStr("service.name", "api")
		attrs.PutStr("service.instance.id", target.instance)
		for k, v := range target.descriptive {
			attrs.PutStr(k, v)
		}
		gauge := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		gauge.SetName("requests")
		points := gauge.SetEmptyGauge().DataPoints()
		for pod := range target.pods {
			point := points.AppendEmpty()
			point.SetTimestamp(pcommon.NewTimestampFromTime(at))
			point.SetDoubleValue(float64(pod))
			point.Attributes().PutStr("pod", fmt.Sprintf("pod-%d", pod))
		}
	}
	return md
}

// The harness runs info() on the seriesstore engine, with native target_info and with the join: a target whose
// resource changes, and one whose doesn't, over two partitions, enrich alike.
func TestNativeInfo_HarnessSmoke(t *testing.T) {
	skipIfSeriesstore(t, "it sets the engine itself")
	for _, engine := range []string{mimir_tsdb.EngineSeriesstore} {
		t.Run(engine, func(t *testing.T) {
			limits := defaultLimitsTestConfig()
			limits.NativeResourcesEnabled = true
			h := newNativeInfoHarness(t, engine, 2, limits)

			start := time.Now().Truncate(time.Minute).Add(-20 * time.Minute)
			for step := range 10 {
				host := "node-1"
				if step >= 5 {
					host = "node-2"
				}
				h.pushOTLP(t, otlpPush(start.Add(time.Duration(step)*time.Minute),
					otlpTarget{instance: "a", descriptive: map[string]string{"host.name": host}, pods: 3},
					otlpTarget{instance: "b", descriptive: map[string]string{"host.name": "node-3"}, pods: 3},
				))
			}

			query := `info(requests)`
			end := start.Add(9 * time.Minute)
			join := h.rangeQuery(t, false, query, start, end, 30*time.Second)
			native := h.rangeQuery(t, true, query, start, end, 30*time.Second)
			require.NotEmpty(t, join)
			require.Equal(t, join.String(), native.String())
			require.Zero(t, h.fallbacks(t))
			require.Positive(t, h.synthesized(t))
			require.Contains(t, native.String(), `host_name="node-2"`)
		})
	}
}

// info()'s own mode, through the ingesters, the distributor and the querier: by reference, its inner series take the
// same resources as by labels, which give the join's answer. The lookup by reference fetches the resources' values and
// converts them once, and the next query takes them from the querier's cache.
func TestNativeInfo_OwnModeByReference(t *testing.T) {
	skipIfSeriesstore(t, "it sets the engine itself")
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	h := newNativeInfoHarness(t, mimir_tsdb.EngineSeriesstore, 2, limits)

	start := time.Now().Truncate(time.Minute).Add(-20 * time.Minute)
	for step := range 10 {
		host := "node-1"
		if step >= 5 {
			host = "node-2"
		}
		h.pushOTLP(t, otlpPush(start.Add(time.Duration(step)*time.Minute),
			otlpTarget{instance: "a", descriptive: map[string]string{"host.name": host}, pods: 3},
			otlpTarget{instance: "b", descriptive: map[string]string{"host.name": "node-3"}, pods: 3},
		))
	}
	own := func() float64 {
		families, err := h.reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() != "cortex_querier_native_info_inner_series_total" {
				continue
			}
			for _, m := range f.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "source" && l.GetValue() == querierapi.NativeInfoSourceOwn {
						return m.GetCounter().GetValue()
					}
				}
			}
		}
		return 0
	}

	query := `info(requests)`
	end := start.Add(9 * time.Minute)
	join := h.rangeQuery(t, false, query, start, end, 30*time.Second)
	require.Contains(t, join.String(), `host_name="node-2"`)
	byLabels := h.rangeQuery(t, true, query, start, end, 30*time.Second)
	require.Equal(t, join.String(), byLabels.String())
	ownByLabels := own()
	require.Equal(t, 6.0, ownByLabels, "each of the six series takes its own resource")

	limits = *h.tenantLimits.limits.Load()
	limits.NativeResourcesLookupByReference = true
	h.tenantLimits.limits.Store(&limits)
	byReference := h.rangeQuery(t, true, query, start, end, 30*time.Second)
	require.Equal(t, join.String(), byReference.String())
	require.Equal(t, 2*ownByLabels, own(), "by reference too")
	require.Zero(t, h.fallbacks(t))
	// a's two resources and b's one.
	require.Equal(t, 3.0, h.counter(t, "cortex_querier_native_resource_labels_cache_added_total"))
	require.Zero(t, h.counter(t, "cortex_querier_native_resource_labels_cache_hits_total"))

	h.rangeQuery(t, true, query, start, end, 30*time.Second)
	require.Equal(t, 3.0, h.counter(t, "cortex_querier_native_resource_labels_cache_hits_total"))
	require.Equal(t, 3.0, h.counter(t, "cortex_querier_native_resource_labels_cache_added_total"), "nothing converted again")
}

// info()'s own mode answers a range over series the engine evicted for being idle from their own resources, as the
// head's emulation still holds them: no inner series takes the join, and the answer is the join's.
func TestNativeInfo_OwnModeOverIdleEvictedSeries(t *testing.T) {
	skipIfSeriesstore(t, "it sets the engine itself")
	// The engines open with the ingester's idle eviction, which the package's tests otherwise turn off: the active series'
	// idle timeout and its margin, a quarter of an hour by the test config.
	testNoIdleEviction = false
	t.Cleanup(func() { testNoIdleEviction = true })
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	limits.NativeResourcesLookupByReference = true
	h := newNativeInfoHarness(t, mimir_tsdb.EngineSeriesstore, 2, limits)

	start := time.Now().Truncate(time.Minute).Add(-70 * time.Minute)
	for minute := range 61 {
		targets := []otlpTarget{{instance: "live", descriptive: map[string]string{"host.name": "node-1"}, pods: 3}}
		// The idle target stops 50 minutes before the head's newest sample.
		if minute <= 10 {
			targets = append(targets, otlpTarget{instance: "idle", descriptive: map[string]string{"host.name": "node-2"}, pods: 3})
		}
		h.pushOTLP(t, otlpPush(start.Add(time.Duration(minute)*time.Minute), targets...))
	}
	end := start.Add(60 * time.Minute)
	// Once the ingesters have caught up, their engines' compaction evicts the idle target's series.
	h.rangeQuery(t, false, `count(requests)`, end, end, time.Minute)
	evicted := uint64(0)
	for _, ing := range h.ingesters {
		db := ing.ingester.getTSDB(h.tenantLimits.tenant)
		if db == nil {
			continue
		}
		before := db.db.Head().NumSeries()
		require.NoError(t, db.db.Compact(t.Context()))
		evicted += before - db.db.Head().NumSeries()
	}
	require.GreaterOrEqual(t, evicted, uint64(3), "the idle target's series were evicted")

	query := `info(requests)`
	join := h.rangeQuery(t, false, query, start, end, time.Minute)
	queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(true))
	q, err := h.engine.NewRangeQuery(ctx, h.queryable, nil, query, start, end, time.Minute)
	require.NoError(t, err)
	defer q.Close()
	res := q.Exec(ctx)
	require.NoError(t, res.Err)
	require.Contains(t, join.String(), `host_name="node-2"`, "the idle target's series are in the range")
	require.Equal(t, join.String(), res.Value.String())
	require.Equal(t, uint64(6), queryStats.LoadNativeInfoOwnSeries(), "every inner series takes its own resource")
	require.Zero(t, queryStats.LoadNativeInfoJoinSeries())
	require.Zero(t, h.fallbacks(t))
}
