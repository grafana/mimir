// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/validation"
)

// The merge of the ingesters' answers to a lookup: what each answers about a series merges by change points, its
// flags add up, the lookup's coverage starts when every ingester's does, and the limit applies to the merged series.
func TestNativeLookupMerge(t *testing.T) {
	queryStats, ctx := stats.ContextWithEmptyStats(t.Context())
	pod := func(name string) []mimirpb.LabelAdapter {
		return []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}, {Name: "pod", Value: name}}
	}
	version := func(minTime, maxTime int64, help string) ingester_client.NativeMetricMetadataVersion {
		return ingester_client.NativeMetricMetadataVersion{MinTimeMs: minTime, MaxTimeMs: maxTime, Type: mimirpb.GAUGE, Help: help}
	}
	merge := newNativeLookupMerge[ingester_client.NativeMetricMetadataVersion]()

	// Two ingesters of one partition answer about pod-b, the one behind without its latest change; another
	// partition's ingester answers about pod-a, and has truncated its versions. The ingester without series of the
	// tenant doesn't hold the coverage back.
	merge.addResponse(ctx, 100, false, 1_000, 2)
	merge.addSeries(pod("pod-b"), []ingester_client.NativeMetricMetadataVersion{version(1_000, 1_999, "Up."), version(2_000, 3_000, "Up now.")}, false, false)
	merge.addResponse(ctx, 50, false, 1_000, 1)
	merge.addSeries(pod("pod-b"), []ingester_client.NativeMetricMetadataVersion{version(1_000, 1_500, "Up.")}, false, false)
	merge.addResponse(ctx, 80, false, 1_200, 1)
	merge.addSeries(pod("pod-a"), []ingester_client.NativeMetricMetadataVersion{version(1_200, 2_500, "Up.")}, true, false)
	merge.addResponse(ctx, 10, false, math.MinInt64, 0)

	merged, limited, coverageStart := merge.result(0, ingester_client.MergeNativeMetricMetadataVersions)
	require.False(t, limited)
	require.Len(t, merged, 2)
	require.Equal(t, pod("pod-a"), merged[0].labels)
	require.True(t, merged[0].truncated)
	require.Equal(t, pod("pod-b"), merged[1].labels)
	require.Equal(t, []ingester_client.NativeMetricMetadataVersion{version(1_000, 1_999, "Up."), version(2_000, 3_000, "Up now.")}, merged[1].versions)
	require.Equal(t, int64(1_200), coverageStart)
	require.Equal(t, uint64(240), queryStats.LoadNativeLookupResponseBytes())
	require.Equal(t, uint64(4), queryStats.LoadNativeLookupSeriesVisited())

	// Each ingester's first series by labels may be past the limit overall, so it applies to the merged series.
	merged, limited, _ = merge.result(1, ingester_client.MergeNativeMetricMetadataVersions)
	require.True(t, limited)
	require.Len(t, merged, 1)
	require.Equal(t, pod("pod-a"), merged[0].labels)

	// An ingester that let fewer series through than matched makes the merged lookup limited too.
	merge.addResponse(ctx, 0, true, 1_000, 0)
	_, limited, _ = merge.result(0, ingester_client.MergeNativeMetricMetadataVersions)
	require.True(t, limited)
}

// The requests a lookup's quorum cancelled may still answer after it returns, since DoUntilQuorum doesn't wait for
// them. Once closed, the merge takes none of their answers, so that its result and the query's stats stay those of the
// answers before the close; under -race, the result taken while answers arrive also shows it's read under the lock.
func TestNativeLookupMerge_TakesNoAnswersOnceClosed(t *testing.T) {
	queryStats, ctx := stats.ContextWithEmptyStats(t.Context())
	pod := func(name string) []mimirpb.LabelAdapter {
		return []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}, {Name: "pod", Value: name}}
	}
	versions := []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 2_000}}
	merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
	merge.addResponse(ctx, 100, false, 1_000, 1)
	merge.addSeries(pod("pod-a"), versions, false, false)

	// Stragglers keep answering, about other series and with a later coverage start, until the test ends.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for n := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				merge.addResponse(ctx, 10, true, 5_000, 1)
				merge.addSeries(pod(fmt.Sprintf("straggler-%d-%d", n, i)), versions, false, false)
			}
		}()
	}

	merge.close()
	bytes, visited := queryStats.LoadNativeLookupResponseBytes(), queryStats.LoadNativeLookupSeriesVisited()
	merged, limited, coverageStart := merge.result(0, ingester_client.MergeNativeResourceVersions)
	close(stop)
	wg.Wait()

	// Whatever the stragglers added before the close is in, and nothing after it.
	again, limitedAgain, coverageStartAgain := merge.result(0, ingester_client.MergeNativeResourceVersions)
	require.Len(t, again, len(merged))
	require.Equal(t, limited, limitedAgain)
	require.Equal(t, coverageStart, coverageStartAgain)
	require.Equal(t, bytes, queryStats.LoadNativeLookupResponseBytes())
	require.Equal(t, visited, queryStats.LoadNativeLookupSeriesVisited())
}

// A lookup by series' responses count against the query's memory tracker as they arrive, so that the query's limit
// sees them before they're all held: the response past it fails the lookup without being counted, one after the merge
// closes isn't counted, and release gives back exactly what was counted, once.
func TestNativeLookupMerge_CountsResponsesAgainstTheTracker(t *testing.T) {
	tracker := limiter.NewMemoryConsumptionTracker(t.Context(), 250, prometheus.NewCounter(prometheus.CounterOpts{Name: "rejections"}), "")
	held := func() uint64 {
		return tracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.NativeLookupResponses)
	}
	merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
	merge.tracker = tracker

	require.NoError(t, merge.addResponse(t.Context(), 100, false, 1_000, 1))
	require.NoError(t, merge.addResponse(t.Context(), 100, false, 1_000, 1))
	require.Equal(t, uint64(200), held())
	require.True(t, validation.IsLimitError(merge.addResponse(t.Context(), 100, false, 1_000, 1)), "past the limit")
	require.Equal(t, uint64(200), held())

	merge.close()
	require.NoError(t, merge.addResponse(t.Context(), 10, false, 1_000, 1))
	require.Equal(t, uint64(200), held(), "after the close")

	merge.release()
	require.Zero(t, held())
	// A caller's release after the distributor's own, as on an error the lookup released already.
	merge.release()
	require.Zero(t, tracker.CurrentEstimatedMemoryConsumptionBytes())
}

// A lookup by series' merge leaves its series unsorted, since its caller finds them by their labels: its result is
// every series, each with its answers' versions merged, in any order.
func TestNativeLookupMerge_Unsorted(t *testing.T) {
	pod := func(name string) []mimirpb.LabelAdapter {
		return []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}, {Name: "pod", Value: name}}
	}
	merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
	merge.unsorted = true
	require.NoError(t, merge.addResponse(t.Context(), 100, false, 1_000, 2))
	merge.addSeries(pod("pod-b"), []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 2_000}}, false, false)
	merge.addSeries(pod("pod-a"), []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 1_500}}, false, false)
	// Another ingester of pod-a's partition, which saw its series for longer.
	require.NoError(t, merge.addResponse(t.Context(), 100, false, 1_000, 1))
	merge.addSeries(pod("pod-a"), []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 2_500}}, false, false)
	merge.close()

	merged, limited, coverageStart := merge.result(0, ingester_client.MergeNativeResourceVersions)
	require.False(t, limited)
	require.Equal(t, int64(1_000), coverageStart)
	got := map[string][]ingester_client.NativeResourceVersion{}
	for _, s := range merged {
		got[mimirpb.FromLabelAdaptersToLabels(s.labels).String()] = s.versions
	}
	require.Equal(t, map[string][]ingester_client.NativeResourceVersion{
		// The two answers merge: the version lasts until the newer answer's newest sample.
		`{__name__="up", pod="pod-a"}`: {{MinTimeMs: 1_000, MaxTimeMs: 2_500}},
		`{__name__="up", pod="pod-b"}`: {{MinTimeMs: 1_000, MaxTimeMs: 2_000}},
	}, got)
}

// The merge's result at the size of a lookup by series for a query's inner series: about 26k series of 20 labels each,
// one answer each, in arrival order, which the result sorts by labels unless the merge is unsorted, as a lookup by
// series' is. By reference, the series come by their labels' hashes, each answer as an ingester's handler merged it,
// and the answers' adding, by the hashes, is measured with the result.
func BenchmarkNativeLookupMerge_Result(b *testing.B) {
	const series = 26_000
	answers := make([][]mimirpb.LabelAdapter, 0, series)
	for n := range series {
		lbls := []mimirpb.LabelAdapter{{Name: "__name__", Value: "container_memory_working_set_bytes"}}
		for l := range 19 {
			lbls = append(lbls, mimirpb.LabelAdapter{Name: fmt.Sprintf("label_%02d", l), Value: fmt.Sprintf("value-%d-%d", l, (n*7919+l)%series)})
		}
		answers = append(answers, lbls)
	}
	versions := []ingester_client.NativeResourceVersion{{MinTimeMs: 1_000, MaxTimeMs: 2_000}}
	for name, unsorted := range map[string]bool{"in label order": false, "unsorted": true} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				b.StopTimer()
				merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
				merge.unsorted = unsorted
				for _, lbls := range answers {
					merge.addSeries(lbls, versions, false, false)
				}
				merge.close()
				b.StartTimer()
				merged, _, _ := merge.result(0, ingester_client.MergeNativeResourceVersions)
				if len(merged) != series {
					b.Fatalf("merged %d series", len(merged))
				}
			}
		})
	}
	b.Run("by reference", func(b *testing.B) {
		versions := []ingester_client.NativeResourceVersion{
			{MinTimeMs: 1_000, MaxTimeMs: 1_499, Identity: bytes.Repeat([]byte{1}, 16), Description: bytes.Repeat([]byte{2}, 16)},
			{MinTimeMs: 1_500, MaxTimeMs: 2_000, Identity: bytes.Repeat([]byte{1}, 16), Description: bytes.Repeat([]byte{3}, 16)},
		}
		for b.Loop() {
			merge := newNativeLookupMerge[ingester_client.NativeResourceVersion]()
			merge.unsorted = true
			for n := range series {
				merge.addSeriesByReference(uint64(n)*0x9e3779b97f4a7c15, uint64(n), versions, false)
			}
			merge.close()
			merged, _, _ := merge.result(0, ingester_client.MergeNativeResourceVersionsByReference)
			if len(merged) != series {
				b.Fatalf("merged %d series", len(merged))
			}
		}
	})
}
