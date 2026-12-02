// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/grafana/mimir/pkg/mimirpb"
	querier_stats "github.com/grafana/mimir/pkg/querier/stats"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
)

// BenchmarkNativeInfo measures info() with native target_info against the join over the stored target_info, on the
// seriesstore engine, for the final write-up's cost comparison. What it reports, and over which data and queries, was
// fixed before its first run: besides time and allocations per query, the samples it processed, the series and chunk
// bytes it fetched, and its lookups' response bytes and the series they visited. Phase 4a sets no threshold.
//
// The data is an hour of 50 targets' pushes every minute, each of 20 series, two partitions, and a descriptive change
// of every tenth target's resource halfway through.
func BenchmarkNativeInfo(b *testing.B) {
	const (
		targets        = 50
		seriesPerPush  = 20
		minutes        = 60
		changeAtMinute = 30
	)
	queries := []string{
		`info(requests)`,
		`sum by (host_name) (info(rate(requests[5m])))`,
	}

	for _, engine := range []string{mimir_tsdb.EngineSeriesstore} {
		b.Run("engine="+engine, func(b *testing.B) {
			limits := defaultLimitsTestConfig()
			limits.NativeResourcesEnabled = true
			h := newNativeInfoHarness(b, engine, 2, limits)
			base := time.Now().Truncate(time.Minute).Add(-(minutes + 10) * time.Minute)
			for minute := range minutes {
				md := pmetric.NewMetrics()
				for target := range targets {
					host := fmt.Sprintf("node-%d", target)
					if target%10 == 0 && minute >= changeAtMinute {
						host += "-moved"
					}
					rm := md.ResourceMetrics().AppendEmpty()
					attrs := rm.Resource().Attributes()
					attrs.PutStr("service.name", "api")
					attrs.PutStr("service.instance.id", fmt.Sprintf("instance-%d", target))
					attrs.PutStr("host.name", host)
					attrs.PutStr("k8s.namespace.name", "default")
					gauge := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
					gauge.SetName("requests")
					points := gauge.SetEmptyGauge().DataPoints()
					for s := range seriesPerPush {
						point := points.AppendEmpty()
						point.SetTimestamp(pcommon.NewTimestampFromTime(base.Add(time.Duration(minute) * time.Minute)))
						point.SetDoubleValue(float64(minute))
						point.Attributes().PutStr("pod", fmt.Sprintf("pod-%d", s))
					}
				}
				h.pushOTLP(b, md)
			}
			start, end := base, base.Add((minutes-1)*time.Minute)
			// Once the ingesters have caught up, the queries don't wait for them.
			h.rangeQuery(b, false, `count(requests)`, end, end, time.Minute)

			for _, query := range queries {
				for _, mode := range []string{"join", "native"} {
					b.Run(fmt.Sprintf("mode=%s/query=%s", mode, query), func(b *testing.B) {
						b.ReportAllocs()
						native := mode == "native"
						var samples int64
						var fetchedSeries, chunkBytes, lookupBytes, seriesVisited uint64
						for b.Loop() {
							queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(native))
							q, err := h.engine.NewRangeQuery(ctx, h.queryable, nil, query, start, end, time.Minute)
							require.NoError(b, err)
							res := q.Exec(ctx)
							require.NoError(b, res.Err)
							if s := q.Stats(); s != nil {
								samples += s.Samples.TotalSamples
							}
							q.Close()
							fetchedSeries += queryStats.LoadFetchedSeries()
							chunkBytes += queryStats.LoadFetchedChunkBytes()
							lookupBytes += queryStats.LoadNativeLookupResponseBytes()
							seriesVisited += queryStats.LoadNativeLookupSeriesVisited()
						}
						n := float64(b.N)
						b.ReportMetric(float64(samples)/n, "samples/op")
						b.ReportMetric(float64(fetchedSeries)/n, "fetched-series/op")
						b.ReportMetric(float64(chunkBytes)/n, "chunk-bytes/op")
						b.ReportMetric(float64(lookupBytes)/n, "lookup-bytes/op")
						b.ReportMetric(float64(seriesVisited)/n, "lookup-series-visited/op")
						if native {
							require.Positive(b, h.synthesized(b), "native runs synthesize target_info")
						}
						require.Zero(b, h.fallbacks(b))
					})
				}
			}
		})
	}
}

// BenchmarkNativeInfo_OwnModeSteps measures info()'s own mode, by reference, against the join as a range query's steps
// grow, over data shaped like a node's containers: many series a resource. Own mode walks a signature for each own
// series at every step, where the join walks one for each target, so if that walk dominates, own mode's cost over the
// join's grows with the steps. The range stays an hour while the step shrinks, so every query reads the same samples.
func BenchmarkNativeInfo_OwnModeSteps(b *testing.B) {
	const (
		targets          = 40
		seriesPerTarget  = 50
		minutes          = 60
		benchmarkedQuery = `sum by (host_name) (info(requests))`
	)
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	limits.NativeResourcesLookupByReference = true
	h := newNativeInfoHarness(b, mimir_tsdb.EngineSeriesstore, 2, limits)
	base := time.Now().Truncate(time.Minute).Add(-(minutes + 10) * time.Minute)
	for minute := range minutes {
		pushed := make([]otlpTarget, 0, targets)
		for target := range targets {
			pushed = append(pushed, otlpTarget{instance: fmt.Sprintf("instance-%d", target),
				descriptive: map[string]string{"host.name": fmt.Sprintf("node-%d", target)}, pods: seriesPerTarget})
		}
		h.pushOTLP(b, otlpPush(base.Add(time.Duration(minute)*time.Minute), pushed...))
	}
	start, end := base, base.Add((minutes-1)*time.Minute)
	// Once the ingesters have caught up, the queries don't wait for them.
	h.rangeQuery(b, false, `count(requests)`, end, end, time.Minute)

	for _, step := range []time.Duration{time.Hour, 4 * time.Minute, time.Minute} {
		steps := int(end.Sub(start)/step) + 1
		for _, mode := range []string{"join", "own"} {
			b.Run(fmt.Sprintf("steps=%d/mode=%s", steps, mode), func(b *testing.B) {
				b.ReportAllocs()
				own := mode == "own"
				var ownSeries, joinSeries uint64
				signatures := h.ownSignatures(b)
				for b.Loop() {
					queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(own))
					q, err := h.engine.NewRangeQuery(ctx, h.queryable, nil, benchmarkedQuery, start, end, step)
					require.NoError(b, err)
					res := q.Exec(ctx)
					require.NoError(b, res.Err)
					q.Close()
					ownSeries += queryStats.LoadNativeInfoOwnSeries()
					joinSeries += queryStats.LoadNativeInfoJoinSeries()
				}
				b.ReportMetric((h.ownSignatures(b)-signatures)/float64(b.N), "own-signatures/op")
				// Own mode's runs measure only own mode when every inner series takes its own resource.
				if own {
					require.Equal(b, uint64(b.N*targets*seriesPerTarget), ownSeries)
					require.Zero(b, joinSeries)
				}
				require.Zero(b, h.fallbacks(b))
			})
		}
	}
}

// BenchmarkNativeInfo_OwnModeStaggeredStarts is BenchmarkNativeInfo_OwnModeSteps' own mode at a minute a step, with the
// series of each target starting at different times before the query's range, as a node's containers do: their
// versions' starts differ, while the steps they're visible at agree. The data is 100 minutes, in whose first 30 each
// target's 50 series start, a few at a time, and the query is the last hour's.
func BenchmarkNativeInfo_OwnModeStaggeredStarts(b *testing.B) {
	const (
		targets          = 40
		seriesPerTarget  = 50
		minutes          = 100
		startsOver       = 30
		benchmarkedQuery = `sum by (host_name) (info(requests))`
	)
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	limits.NativeResourcesLookupByReference = true
	h := newNativeInfoHarness(b, mimir_tsdb.EngineSeriesstore, 2, limits)
	base := time.Now().Truncate(time.Minute).Add(-(minutes + 10) * time.Minute)
	for minute := range minutes {
		pushed := make([]otlpTarget, 0, targets)
		for target := range targets {
			// otlpPush pushes a target's first pods series, so that each starts at its first push.
			pods := min(seriesPerTarget, seriesPerTarget*(minute+1)/startsOver)
			pushed = append(pushed, otlpTarget{instance: fmt.Sprintf("instance-%d", target),
				descriptive: map[string]string{"host.name": fmt.Sprintf("node-%d", target)}, pods: pods})
		}
		h.pushOTLP(b, otlpPush(base.Add(time.Duration(minute)*time.Minute), pushed...))
	}
	end := base.Add((minutes - 1) * time.Minute)
	start := end.Add(-time.Hour)
	require.True(b, start.After(base.Add(startsOver*time.Minute)), "every series starts before the query's range")
	// Once the ingesters have caught up, the queries don't wait for them.
	h.rangeQuery(b, false, `count(requests)`, end, end, time.Minute)

	for _, mode := range []string{"join", "own"} {
		b.Run("mode="+mode, func(b *testing.B) {
			b.ReportAllocs()
			own := mode == "own"
			var ownSeries uint64
			signatures := h.ownSignatures(b)
			for b.Loop() {
				queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(own))
				q, err := h.engine.NewRangeQuery(ctx, h.queryable, nil, benchmarkedQuery, start, end, time.Minute)
				require.NoError(b, err)
				res := q.Exec(ctx)
				require.NoError(b, res.Err)
				q.Close()
				ownSeries += queryStats.LoadNativeInfoOwnSeries()
			}
			if own {
				require.Equal(b, uint64(b.N*targets*seriesPerTarget), ownSeries)
			}
			b.ReportMetric((h.ownSignatures(b)-signatures)/float64(b.N), "own-signatures/op")
			require.Zero(b, h.fallbacks(b))
		})
	}
}

// BenchmarkNativeInfo_OwnModeIdleTargets measures info()'s own mode, by reference, against the join over a range whose
// inner series include series the engine evicted for being idle, which own mode answers from their idle records, and
// with cold blocks holding many series already past the head, which the lookup walks under each shard's lock without
// answering them. The data is four hours of 40 targets of 50 series a minute, of which a quarter stop 40 minutes before
// the end, past the idle timeout, and another quarter 15 minutes before it, within the timeout, and 40 more targets of
// 50 series that stop after half an hour: the compaction then truncates the head past them. The queries are the last
// hour's, a minute a step, and an instant one at the end, whose lookup's range the stopped series' newest samples
// precede, idle-evicted or in memory, so that the lookup doesn't answer them.
func BenchmarkNativeInfo_OwnModeIdleTargets(b *testing.B) {
	const (
		targets          = 40
		seriesPerTarget  = 50
		minutes          = 240
		idleFrom         = 200
		staleFrom        = 225
		churnedUntil     = 30
		benchmarkedQuery = `sum by (host_name) (info(requests))`
	)
	// The engines open with the ingester's idle eviction, which the package's tests otherwise turn off.
	testNoIdleEviction = false
	b.Cleanup(func() { testNoIdleEviction = true })
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	limits.NativeResourcesLookupByReference = true
	h := newNativeInfoHarness(b, mimir_tsdb.EngineSeriesstore, 2, limits)
	base := time.Now().Truncate(time.Minute).Add(-(minutes + 10) * time.Minute)
	for minute := range minutes {
		pushed := make([]otlpTarget, 0, 2*targets)
		for target := range targets {
			if (target%4 == 0 && minute >= idleFrom) || (target%4 == 2 && minute >= staleFrom) {
				continue
			}
			pushed = append(pushed, otlpTarget{instance: fmt.Sprintf("instance-%d", target),
				descriptive: map[string]string{"host.name": fmt.Sprintf("node-%d", target)}, pods: seriesPerTarget})
			if minute < churnedUntil {
				pushed = append(pushed, otlpTarget{instance: fmt.Sprintf("churned-%d", target),
					descriptive: map[string]string{"host.name": fmt.Sprintf("node-%d", target)}, pods: seriesPerTarget})
			}
		}
		h.pushOTLP(b, otlpPush(base.Add(time.Duration(minute)*time.Minute), pushed...))
	}
	end := base.Add((minutes - 1) * time.Minute)
	start := end.Add(-time.Hour)
	// Once the ingesters have caught up, their engines' compaction truncates the head and evicts the idle series.
	h.rangeQuery(b, false, `count(requests)`, end, end, time.Minute)
	for _, ing := range h.ingesters {
		if db := ing.ingester.getTSDB(h.tenantLimits.tenant); db != nil {
			require.NoError(b, db.db.Compact(b.Context()))
		}
	}

	for _, query := range []string{"range", "instant"} {
		for _, mode := range []string{"join", "own"} {
			b.Run(fmt.Sprintf("query=%s/mode=%s", query, mode), func(b *testing.B) {
				b.ReportAllocs()
				own := mode == "own"
				var ownSeries, joinSeries, lookupBytes, seriesVisited uint64
				for b.Loop() {
					queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(own))
					var q promql.Query
					var err error
					if query == "instant" {
						q, err = h.engine.NewInstantQuery(ctx, h.queryable, nil, benchmarkedQuery, end)
					} else {
						q, err = h.engine.NewRangeQuery(ctx, h.queryable, nil, benchmarkedQuery, start, end, time.Minute)
					}
					require.NoError(b, err)
					res := q.Exec(ctx)
					require.NoError(b, res.Err)
					q.Close()
					ownSeries += queryStats.LoadNativeInfoOwnSeries()
					joinSeries += queryStats.LoadNativeInfoJoinSeries()
					lookupBytes += queryStats.LoadNativeLookupResponseBytes()
					seriesVisited += queryStats.LoadNativeLookupSeriesVisited()
				}
				n := float64(b.N)
				b.ReportMetric(float64(ownSeries)/n, "own-series/op")
				b.ReportMetric(float64(joinSeries)/n, "join-series/op")
				b.ReportMetric(float64(lookupBytes)/n, "lookup-bytes/op")
				b.ReportMetric(float64(seriesVisited)/n, "lookup-series-visited/op")
				require.Zero(b, h.fallbacks(b))
			})
		}
	}
}

// BenchmarkNativeInfo_OwnModeJoiningTargets measures info()'s own mode, by reference, against the join when a few
// targets' series take the join: 40 targets of 50 series a minute come by OTLP and take their own resources, and 4 of
// 50 come by Remote Write, with a stored target_info and no resource. Own mode's main select reads only those that take
// the join, which the fetched series show; with every target's series taking it, the select would keep every target.
func BenchmarkNativeInfo_OwnModeJoiningTargets(b *testing.B) {
	const (
		targets          = 40
		joiningTargets   = 4
		seriesPerTarget  = 50
		minutes          = 60
		benchmarkedQuery = `sum by (host_name) (info(requests))`
	)
	limits := defaultLimitsTestConfig()
	limits.NativeResourcesEnabled = true
	limits.NativeInfoOwnResourcesEnabled = true
	limits.NativeResourcesLookupByReference = true
	h := newNativeInfoHarness(b, mimir_tsdb.EngineSeriesstore, 2, limits)
	base := time.Now().Truncate(time.Minute).Add(-(minutes + 10) * time.Minute)
	for minute := range minutes {
		at := base.Add(time.Duration(minute) * time.Minute)
		pushed := make([]otlpTarget, 0, targets)
		for target := range targets {
			pushed = append(pushed, otlpTarget{instance: fmt.Sprintf("instance-%d", target),
				descriptive: map[string]string{"host.name": fmt.Sprintf("node-%d", target)}, pods: seriesPerTarget})
		}
		h.pushOTLP(b, otlpPush(at, pushed...))
		// The job is the OTLP targets' too, so that the join's matchers differ only by instance.
		series := make([]mimirpb.PreallocTimeseries, 0, joiningTargets*(seriesPerTarget+1))
		sample := []mimirpb.Sample{{TimestampMs: at.UnixMilli(), Value: float64(minute)}}
		for target := range joiningTargets {
			instance := fmt.Sprintf("remote-write-%d", target)
			series = append(series, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
				Labels:  mimirpb.FromLabelsToLabelAdapters(labels.FromStrings("__name__", "target_info", "host_name", fmt.Sprintf("remote-write-node-%d", target), "instance", instance, "job", "api")),
				Samples: sample,
			}})
			for pod := range seriesPerTarget {
				series = append(series, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
					Labels:  mimirpb.FromLabelsToLabelAdapters(labels.FromStrings("__name__", "requests", "instance", instance, "job", "api", "pod", fmt.Sprintf("pod-%d", pod))),
					Samples: sample,
				}})
			}
		}
		h.pushRemoteWrite(b, series...)
	}
	start, end := base, base.Add((minutes-1)*time.Minute)
	// Once the ingesters have caught up, the queries don't wait for them.
	h.rangeQuery(b, false, `count(requests)`, end, end, time.Minute)

	for _, mode := range []string{"join", "own"} {
		b.Run("mode="+mode, func(b *testing.B) {
			b.ReportAllocs()
			own := mode == "own"
			var ownSeries, joinSeries, fetchedSeries uint64
			for b.Loop() {
				queryStats, ctx := querier_stats.ContextWithEmptyStats(h.eventualQueryContext(own))
				q, err := h.engine.NewRangeQuery(ctx, h.queryable, nil, benchmarkedQuery, start, end, time.Minute)
				require.NoError(b, err)
				res := q.Exec(ctx)
				require.NoError(b, res.Err)
				q.Close()
				ownSeries += queryStats.LoadNativeInfoOwnSeries()
				joinSeries += queryStats.LoadNativeInfoJoinSeries()
				fetchedSeries += queryStats.LoadFetchedSeries()
			}
			if own {
				require.Equal(b, uint64(b.N*targets*seriesPerTarget), ownSeries)
				require.Equal(b, uint64(b.N*joiningTargets*seriesPerTarget), joinSeries)
			}
			b.ReportMetric(float64(fetchedSeries)/float64(b.N), "fetched-series/op")
			require.Zero(b, h.fallbacks(b))
		})
	}
}
