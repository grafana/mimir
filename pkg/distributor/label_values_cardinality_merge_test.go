// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/util/test/cardinalityfixture"
)

// partitionMessages calls fn with the messages one partition's ingester would send for __name__, split at the
// ingester's message size threshold, each marshalled and unmarshalled so that it holds its own strings as a
// message received over gRPC does.
func partitionMessages(t testing.TB, tenant *cardinalityfixture.Tenant, partition int, fn func(*client.LabelValuesCardinalityResponse)) (sentBytes int) {
	const msgSizeThreshold = 1024 * 1024 // The ingester's labelValuesCardinalityTargetSizeBytes.

	values := map[string]uint64{}
	size := 0
	flush := func() {
		msg := &client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{{LabelName: model.MetricNameLabel, LabelValueSeries: values}}}
		data, err := msg.Marshal()
		require.NoError(t, err)
		sentBytes += len(data)
		received := &client.LabelValuesCardinalityResponse{}
		require.NoError(t, received.Unmarshal(data))
		fn(received)
		values = map[string]uint64{}
		size = 0
	}
	for _, c := range tenant.ByPartition[partition] {
		name := tenant.Name(c.Name)
		values[name] = uint64(c.Series)
		size += len(name)
		if size >= msgSizeThreshold {
			flush()
		}
	}
	if len(values) > 0 {
		flush()
	}
	return sentBytes
}

// TestLabelValuesCardinalityMerge_Memory measures today's distributor merge of __name__ counts from many partitions.
// It is a measurement, run on demand: set CARDINALITY_MERGE_MEASURE=1, and the tenant shape as JSON in
// CARDINALITY_FIXTURE (see cardinalityfixture.Config).
func TestLabelValuesCardinalityMerge_Memory(t *testing.T) {
	if os.Getenv("CARDINALITY_MERGE_MEASURE") == "" {
		t.Skip("measurement; set CARDINALITY_MERGE_MEASURE=1 to run")
	}
	cfg, err := cardinalityfixture.ConfigFromEnv("CARDINALITY_FIXTURE")
	require.NoError(t, err)

	start := time.Now()
	tenant, err := cardinalityfixture.Generate(cfg)
	require.NoError(t, err)
	t.Logf("fixture: names=%d partitions=%d series=%d pairs=%d seed=%d generated in %s",
		cfg.Names, cfg.Partitions, tenant.TotalSeries(), tenant.Pairs(), cfg.Seed, time.Since(start))

	for _, zones := range []int{1, 2} {
		t.Run(fmt.Sprintf("zones=%d", zones), func(t *testing.T) {
			base := cardinalityfixture.LiveHeap()
			allocStart := cardinalityfixture.HeapAllocated()
			sampler := cardinalityfixture.StartHeapSampler(time.Millisecond)

			cm := newLabelValuesCardinalityConcurrentMap(cfg.Partitions)
			type job struct{ partition, zone int }
			jobs := make(chan job)
			var wg sync.WaitGroup
			var mx sync.Mutex
			sent := 0
			feedStart := time.Now()
			for range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := range jobs {
						zone := fmt.Sprintf("zone-%c", 'a'+j.zone)
						n := partitionMessages(t, tenant, j.partition, func(msg *client.LabelValuesCardinalityResponse) {
							cm.processMessage(j.partition, zone, msg)
						})
						mx.Lock()
						sent += n
						mx.Unlock()
					}
				}()
			}
			for p := range cfg.Partitions {
				for z := range zones {
					jobs <- job{p, z}
				}
			}
			close(jobs)
			wg.Wait()
			feedTime := time.Since(feedStart)
			feedPeak := sampler.Stop()
			mapsLive := cardinalityfixture.LiveHeap()

			sampler = cardinalityfixture.StartHeapSampler(time.Millisecond)
			mergeStart := time.Now()
			resp := cm.toResponse(maxFromZones[uint64])
			mergeTime := time.Since(mergeStart)
			allocated := cardinalityfixture.HeapAllocated() - allocStart
			mergePeak := sampler.Stop()
			withTotals := cardinalityfixture.LiveHeap()
			cm = nil
			totalsLive := cardinalityfixture.LiveHeap()

			require.Len(t, resp.Items, 1)
			got := resp.Items[0].LabelValueSeries
			require.Len(t, got, cfg.Names)
			for i, s := range tenant.Series {
				require.Equal(t, uint64(s), got[tenant.Name(uint32(i))])
			}

			mib := func(v uint64) string { return fmt.Sprintf("%.1f MiB", float64(v-min(v, base))/(1<<20)) }
			t.Logf("zones=%d bytes_received=%d feed=%s merge=%s allocated=%.1f MiB", zones, sent, feedTime, mergeTime, float64(allocated)/(1<<20))
			t.Logf("zones=%d heap over baseline: feed_peak=%s maps_live=%s merge_peak=%s maps_and_totals_live=%s totals_live=%s",
				zones, mib(feedPeak), mib(mapsLive), mib(mergePeak), mib(withTotals), mib(totalsLive))
		})
	}
}
