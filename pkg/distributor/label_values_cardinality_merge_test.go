// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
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

// generatedSortedStream sends one partition's names in name order, in messages of about msgSize name bytes, each
// marshalled and unmarshalled as over gRPC.
type generatedSortedStream struct {
	t       testing.TB
	tenant  *cardinalityfixture.Tenant
	counts  []cardinalityfixture.Count
	msgSize int
	bytes   int

	premarshalled [][]byte
}

func (s *generatedSortedStream) Recv() (*client.LabelValuesCardinalityResponse, error) {
	if s.premarshalled != nil {
		if len(s.premarshalled) == 0 {
			return nil, io.EOF
		}
		received := &client.LabelValuesCardinalityResponse{}
		require.NoError(s.t, received.Unmarshal(s.premarshalled[0]))
		s.premarshalled = s.premarshalled[1:]
		return received, nil
	}
	return s.next()
}

// premarshal builds and marshals every message up front, so that Recv only unmarshals, as a gRPC client does.
func (s *generatedSortedStream) premarshal() {
	var all [][]byte
	for len(s.counts) > 0 {
		item := s.nextItem()
		data, err := (&client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{item}}).Marshal()
		require.NoError(s.t, err)
		s.bytes += len(data)
		all = append(all, data)
	}
	s.premarshalled = all
}

func (s *generatedSortedStream) next() (*client.LabelValuesCardinalityResponse, error) {
	if len(s.counts) == 0 {
		return nil, io.EOF
	}
	item := s.nextItem()
	data, err := (&client.LabelValuesCardinalityResponse{Items: []*client.LabelValueSeriesCount{item}}).Marshal()
	require.NoError(s.t, err)
	s.bytes += len(data)
	received := &client.LabelValuesCardinalityResponse{}
	require.NoError(s.t, received.Unmarshal(data))
	return received, nil
}

func (s *generatedSortedStream) nextItem() *client.LabelValueSeriesCount {
	item := &client.LabelValueSeriesCount{LabelName: model.MetricNameLabel}
	size := 0
	for len(s.counts) > 0 && size < s.msgSize {
		name := s.tenant.Name(s.counts[0].Name)
		item.SortedValues = append(item.SortedValues, name)
		item.SortedCounts = append(item.SortedCounts, uint64(s.counts[0].Series))
		size += len(name)
		s.counts = s.counts[1:]
	}
	return item
}

// TestLabelValuesCardinalityTopNMerge_Memory measures the sorted top N merge of __name__ counts from many partitions.
// It is a measurement, run on demand: set CARDINALITY_MERGE_MEASURE=1, and the tenant shape as JSON in
// CARDINALITY_FIXTURE (see cardinalityfixture.Config). CARDINALITY_MERGE_PREMARSHAL=1 marshals every message before
// the merge, so the time is the merge's own (it holds every message in memory, so the heap figures are then not
// meaningful). CARDINALITY_MERGE_GC_PERCENT sets the GC percent during the merge, so the peak is near the live heap.
func TestLabelValuesCardinalityTopNMerge_Memory(t *testing.T) {
	if os.Getenv("CARDINALITY_MERGE_MEASURE") == "" {
		t.Skip("measurement; set CARDINALITY_MERGE_MEASURE=1 to run")
	}
	cfg, err := cardinalityfixture.ConfigFromEnv("CARDINALITY_FIXTURE")
	require.NoError(t, err)
	tenant, err := cardinalityfixture.Generate(cfg)
	require.NoError(t, err)
	tenant.SortPartitionsByName()

	// The true order: count descending, then name ascending.
	order := make([]uint32, cfg.Names)
	for i := range order {
		order[i] = uint32(i)
	}
	slices.SortFunc(order, func(a, b uint32) int {
		if tenant.Series[a] != tenant.Series[b] {
			return cmp.Compare(tenant.Series[b], tenant.Series[a])
		}
		return cmp.Compare(tenant.NameKey(a), tenant.NameKey(b))
	})
	t.Logf("fixture: names=%d partitions=%d series=%d pairs=%d seed=%d", cfg.Names, cfg.Partitions, tenant.TotalSeries(), tenant.Pairs(), cfg.Seed)

	for _, zones := range []int{1, 2} {
		for _, limit := range []int{1_000, 20_000, 100_000} {
			t.Run(fmt.Sprintf("zones=%d/limit=%d", zones, limit), func(t *testing.T) {
				var sources []*sortedCardinalitySource
				var streams []*generatedSortedStream
				for p := range cfg.Partitions {
					for z := range zones {
						s := &generatedSortedStream{t: t, tenant: tenant, counts: tenant.ByPartition[p], msgSize: 64 * 1024}
						streams = append(streams, s)
						sources = append(sources, &sortedCardinalitySource{set: p, zone: fmt.Sprintf("zone-%c", 'a'+z), stream: s})
					}
				}
				if os.Getenv("CARDINALITY_MERGE_PREMARSHAL") != "" {
					for _, s := range streams {
						s.premarshal()
					}
				}
				if v := os.Getenv("CARDINALITY_MERGE_GC_PERCENT"); v != "" {
					pct, err := strconv.Atoi(v)
					require.NoError(t, err)
					defer debug.SetGCPercent(debug.SetGCPercent(pct))
				}
				base := cardinalityfixture.LiveHeap()
				allocStart := cardinalityfixture.HeapAllocated()
				sampler := cardinalityfixture.StartHeapSampler(time.Millisecond)
				start := time.Now()
				res, err := mergeSortedLabelValuesCardinality(context.Background(), sources, []string{model.MetricNameLabel}, limit, maxFromZones[uint64])
				elapsed := time.Since(start)
				peak := sampler.Stop()
				allocated := cardinalityfixture.HeapAllocated() - allocStart
				require.NoError(t, err)
				live := cardinalityfixture.LiveHeap()

				require.Len(t, res, 1)
				require.Equal(t, uint64(cfg.Names), res[0].ValuesCount)
				require.Equal(t, tenant.TotalSeries(), res[0].SeriesCount)
				require.Len(t, res[0].Top, min(limit, cfg.Names))
				for i, v := range res[0].Top {
					require.Equal(t, tenant.Name(order[i]), v.Value, "rank %d", i+1)
					require.Equal(t, uint64(tenant.Series[order[i]]), v.SeriesCount, "rank %d", i+1)
				}
				received := 0
				for _, s := range streams {
					received += s.bytes
				}
				mib := func(v uint64) string { return fmt.Sprintf("%.1f MiB", float64(v-min(v, base))/(1<<20)) }
				t.Logf("zones=%d limit=%d merge=%s bytes_received=%d allocated=%.1f MiB heap over baseline: peak=%s result_live=%s",
					zones, limit, elapsed, received, float64(allocated)/(1<<20), mib(peak), mib(live))
			})
		}
	}
}
