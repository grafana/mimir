// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"math"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// A tenant as the contention benchmarks have it: its series in the default shards, a few of them replaced by new ones every
// round, like pods that restart, and the ones that stopped evicted by the compactions.
const (
	contentionSeries    = 200_000
	contentionShards    = 4
	contentionScrapeMs  = 15_000
	contentionChurn     = 500
	contentionBatch     = 2000
	contentionConsumers = 3
	contentionIdleMs    = 5 * 60_000
	// How many distinct selectors the queries send, which rulers and dashboards send again and again: most queries are of
	// the hot ones, few enough for the cold blocks to keep what they match, and the others of a long tail.
	contentionSelectors    = 4000
	contentionHotSelectors = 100
	contentionTailEvery    = 20
	// How many samples a second the consumers append to the tenant: enough for their pushes to hold the shards' write locks
	// while the selects run, without the consumers taking all the cores.
	contentionRate = 50_000
	// How many rounds the tenant has before the benchmarks start: 20 minutes of scrapes.
	contentionWarmup = 80
)

func contentionLabels(n, generation int) promlabels.Labels {
	return promlabels.FromStrings(
		"__name__", fmt.Sprintf("container_metric_%d", n%300),
		"cluster", "cluster-0",
		"container", fmt.Sprintf("container-%d", n%40),
		"instance", fmt.Sprintf("10.132.%d.%d:9100", (n/256)%256, n%256),
		"job", fmt.Sprintf("namespace-%d/job-%d", n%30, n%60),
		"namespace", fmt.Sprintf("namespace-%d", n%30),
		"node", fmt.Sprintf("node-%d", n%80),
		"pod", fmt.Sprintf("pod-%d-%x", n%2000, (n+generation*contentionSeries)*2654435761%(1<<24)),
	)
}

// contentionSelector is a tiny selector, as rulers and dashboards send: a metric name and a few matchers, of the few series
// of one instance, or without a name.
func contentionSelector(k int) []*promlabels.Matcher {
	n := (k * 7919) % contentionSeries
	name := eq("__name__", fmt.Sprintf("container_metric_%d", n%300))
	instance := eq("instance", fmt.Sprintf("10.132.%d.%d:9100", (n/256)%256, n%256))
	switch k % 10 {
	case 0, 1, 2:
		return []*promlabels.Matcher{name, instance}
	case 3, 4:
		return []*promlabels.Matcher{name, instance, eq("namespace", fmt.Sprintf("namespace-%d", n%30))}
	case 5:
		return []*promlabels.Matcher{name, instance, re("container", fmt.Sprintf("container-(%d|%d)", n%40, (n+1)%40))}
	case 6:
		return []*promlabels.Matcher{name, eq("node", fmt.Sprintf("node-%d", n%80)), eq("container", fmt.Sprintf("container-%d", n%40)), eq("job", fmt.Sprintf("namespace-%d/job-%d", n%30, n%60))}
	case 7:
		// A dashboard's metrics of an instance, by a regex of their names.
		var names []string
		for i := range 8 {
			names = append(names, fmt.Sprintf("container_metric_%d", (n+i*300/8)%300))
		}
		return []*promlabels.Matcher{re("__name__", strings.Join(names, "|")), instance}
	default:
		return []*promlabels.Matcher{instance, eq("job", fmt.Sprintf("namespace-%d/job-%d", n%30, n%60))}
	}
}

type contentionFixture struct {
	engine *Engine
	// Each series' slot's generation, which a churned slot bumps, and its timeseries to append.
	generations []int
	series      []mimirpb.PreallocTimeseries
	// The newest round's timestamp, which the queries' range ends at.
	newest atomic.Int64
	// How many samples the consumers appended.
	appended atomic.Int64
	// The next round to append, which every run of a benchmark goes on from.
	round     int
	selectors [][]*promlabels.Matcher
}

func contentionTimeseries(lset promlabels.Labels) mimirpb.PreallocTimeseries {
	return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
		Labels:  mimirpb.FromLabelsToLabelAdapters(lset),
		Samples: []mimirpb.Sample{{}},
	}}
}

func newContentionFixture(b *testing.B) *contentionFixture {
	withoutRefLeaksInstrumentation(b)
	engine, err := OpenEngine(b.TempDir(), "tenant", EngineOptions{Shards: contentionShards, IdleEvictionMs: contentionIdleMs, SecondaryHashFunction: secondaryHash})
	require.NoError(b, err)
	b.Cleanup(func() { _ = engine.Close() })
	f := &contentionFixture{engine: engine, generations: make([]int, contentionSeries), series: make([]mimirpb.PreallocTimeseries, contentionSeries)}
	for n := range f.series {
		f.series[n] = contentionTimeseries(contentionLabels(n, 0))
	}
	for k := range contentionSelectors {
		f.selectors = append(f.selectors, contentionSelector(k))
	}
	// Scrapes, so the queries' range has chunks to copy.
	for round := range contentionWarmup {
		for consumer := range contentionConsumers {
			f.ingest(round, consumer, false)
		}
	}
	require.NoError(b, engine.Compact(context.Background()))
	f.round = contentionWarmup
	return f
}

// ingest appends the round's sample to the consumer's series, in batches like a record's, after churning a few of them.
// With pace, the consumer appends at its part of contentionRate.
func (f *contentionFixture) ingest(round, consumer int, pace bool) {
	started, appended := time.Now(), 0
	ts := int64(round) * contentionScrapeMs
	batch := make([]mimirpb.PreallocTimeseries, 0, contentionBatch)
	slots := make([]int, 0, contentionBatch)
	flush := func() {
		indices := make([]int, len(batch))
		for i := range indices {
			indices[i] = i
		}
		leftover, _, err := f.engine.AppendFloats(batch, indices, nil, math.MinInt64, math.MaxInt64, 0, false, discardSink{})
		if err != nil {
			panic(err)
		}
		if len(leftover) > 0 {
			app := f.engine.Appender(context.Background())
			for _, i := range leftover {
				if _, err := app.Append(0, mimirpb.FromLabelAdaptersToLabels(batch[i].Labels), 0, ts, batch[i].Samples[0].Value, nil, nil, storage.AppendV2Options{}); err != nil {
					panic(err)
				}
			}
			if err := app.Commit(); err != nil {
				panic(err)
			}
		}
		appended += len(batch)
		f.appended.Add(int64(len(batch)))
		batch, slots = batch[:0], slots[:0]
		if pace {
			time.Sleep(time.Until(started.Add(time.Duration(float64(appended) / (contentionRate / contentionConsumers) * float64(time.Second)))))
		}
	}
	for n := consumer; n < contentionSeries; n += contentionConsumers {
		// The churned slots of the round: their series stops, and another takes its place.
		if round > 0 && (n*2654435761+round)%(contentionSeries/contentionChurn) == 0 {
			f.generations[n]++
			f.series[n] = contentionTimeseries(contentionLabels(n, f.generations[n]))
		}
		f.series[n].Samples[0] = mimirpb.Sample{TimestampMs: ts, Value: float64(round)}
		batch = append(batch, f.series[n])
		slots = append(slots, n)
		if len(batch) == contentionBatch {
			flush()
		}
	}
	if len(batch) > 0 {
		flush()
	}
}

func (f *contentionFixture) query(k int) int {
	end := f.newest.Load()
	q, err := f.engine.ChunkQuerier(end-3_600_000, end)
	if err != nil {
		panic(err)
	}
	selector := f.selectors[k%contentionHotSelectors]
	if k%contentionTailEvery == 0 {
		selector = f.selectors[(k/contentionTailEvery)%len(f.selectors)]
	}
	selected, err := q.(*engineChunkQuerier).SelectStreamed(nil, selector...)
	if err != nil {
		panic(err)
	}
	n := len(selected)
	_ = q.Close()
	return n
}

// discardLockObserver has the shards' locks timed, as the ingester's observer has them, without keeping what it is told.
type discardLockObserver struct{}

func (discardLockObserver) ObserveWrite(string, time.Duration, time.Duration) {}
func (discardLockObserver) ObserveRead(string, time.Duration)                 {}

// pushHolds returns how many write holds pushes took of the shards' locks, and how long they held them, since the process
// started.
func pushHolds() (holds int64, held time.Duration) {
	LockTotals(func(phase string, h int64, d, _ time.Duration) {
		if phase == lockPhaseNames[phasePush] {
			holds, held = h, d
		}
	})
	return holds, held
}

func mutexWaitSeconds() float64 {
	sample := []metrics.Sample{{Name: "/sync/mutex/wait/total:seconds"}}
	metrics.Read(sample)
	return sample[0].Value.Float64()
}

// BenchmarkEngineHeadSelect times tiny selectors that come in again and again, which a tenant's head answers from what
// it kept of them: alone, for what one costs, and while consumers append to the tenant, series come and go, and
// compactions evict the ones that stopped, for how they contend with each other. It reports the selects', and with
// ingestion the samples', throughput, and how long goroutines waited for mutexes.
func BenchmarkEngineHeadSelect(b *testing.B) {
	SetLockObserver(discardLockObserver{})
	b.Cleanup(func() { SetLockObserver(nil) })
	f := newContentionFixture(b)
	f.newest.Store((contentionWarmup - 1) * contentionScrapeMs)
	b.Run("alone", func(b *testing.B) {
		b.ReportAllocs()
		k := 0
		for b.Loop() {
			f.query(k)
			k++
		}
	})
	b.Run("with-ingest", func(b *testing.B) {
		stop := make(chan struct{})
		var (
			wg sync.WaitGroup
		)
		// Consumers that each append their part of a round's series, then wait for the others before the next round, as an
		// ingester's do for the partitions' records of a scrape.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ; ; f.round++ {
				select {
				case <-stop:
					return
				default:
				}
				r := f.round
				var consumers sync.WaitGroup
				for consumer := range contentionConsumers {
					consumers.Add(1)
					go func() {
						defer consumers.Done()
						f.ingest(r, consumer, true)
					}()
				}
				consumers.Wait()
				f.newest.Store(int64(r) * contentionScrapeMs)
			}
		}()
		// The ingester's periodic compaction, which evicts the series that stopped.
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(200 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					if err := f.engine.Compact(context.Background()); err != nil {
						panic(err)
					}
				}
			}
		}()
		var next atomic.Int64
		b.ReportAllocs()
		waited := mutexWaitSeconds()
		holds, held := pushHolds()
		samples := f.appended.Load()
		start := time.Now()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				f.query(int(next.Add(1)))
			}
		})
		b.StopTimer()
		elapsed := time.Since(start).Seconds()
		b.ReportMetric((mutexWaitSeconds()-waited)/elapsed, "mutex-wait-s/s")
		b.ReportMetric(float64(b.N)/elapsed, "selects/s")
		b.ReportMetric(float64(f.appended.Load()-samples)/elapsed, "samples/s")
		holdsAfter, heldAfter := pushHolds()
		b.ReportMetric(float64(heldAfter-held)/float64(time.Microsecond)/float64(max(1, holdsAfter-holds)), "push-hold-us")
		close(stop)
		wg.Wait()
	})
	// Last, since its series stay: a selector comes in again after a series of its name came in, as a rule's does when
	// its tenant's series come and go between its evaluations.
	b.Run("name-grew", func(b *testing.B) {
		b.ReportAllocs()
		ctx := context.Background()
		k := 0
		for b.Loop() {
			selector := f.selectors[k%contentionHotSelectors]
			if name := matcherValue(selector, "__name__"); name != "" {
				app := f.engine.Appender(ctx)
				lset := promlabels.FromStrings("__name__", name, "instance", fmt.Sprintf("grown-%d", k), "job", "grown")
				if _, err := app.Append(0, lset, 0, f.newest.Load(), 1, nil, nil, storage.AppendV2Options{}); err != nil {
					b.Fatal(err)
				}
				if err := app.Commit(); err != nil {
					b.Fatal(err)
				}
			}
			f.query(k)
			k++
		}
	})
}

// matcherValue returns the value the selector's equal matcher of the label has, if it has one.
func matcherValue(selector []*promlabels.Matcher, label string) string {
	for _, m := range selector {
		if m.Name == label && m.Type == promlabels.MatchEqual {
			return m.Value
		}
	}
	return ""
}
