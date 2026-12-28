// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"math"
	"os"
	"runtime"
	"runtime/pprof"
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

// BenchmarkCompactionSteadyState is an engine hours into its life, with synthetic series: a head of series of which a
// tenth stop and a tenth start every hour, compacted at each scrape like the ingester's compaction loop does at its
// interval, with the series that stopped leaving it once idle and the retention dropping what is older than it. It
// reports what the engine keeps in memory between compactions once the retention drops blocks: the heap left after a
// GC, per in-memory series, and the room of the in-use spans that it doesn't use.
//
// MIMIR_COMPACT_SERIES, MIMIR_COMPACT_HOURS and MIMIR_COMPACT_INTERVAL_S size it; MIMIR_COMPACT_HEAP_PROFILE names a
// file for the live heap profile at the end.
func BenchmarkCompactionSteadyState(b *testing.B) {
	const (
		// The default retention of the ingesters' blocks.
		retentionHours = 13
		// The hours compactions are measured over, once the retention drops blocks.
		measuredHours = 4
		// The ingester's active series idle timeout plus the engine's margin.
		idleEvictionMs = 25 * 60 * 1000
		shards         = 4
	)
	series := realisticEnvInt("MIMIR_COMPACT_SERIES", 500_000)
	hours := realisticEnvInt("MIMIR_COMPACT_HOURS", retentionHours+measuredHours+1)
	intervalMs := int64(realisticEnvInt("MIMIR_COMPACT_INTERVAL_S", 300)) * 1000
	roundsPerHour := int(realisticHoursMs / intervalMs)
	rounds := hours * roundsPerHour
	measureFrom := (hours - measuredHours) * roundsPerHour
	// A tenth of the series are replaced every hour, a few at every scrape.
	churnPerRound := max(1, series/10/roundsPerHour)
	t0 := int64(realisticStartRaw) - int64(realisticStartRaw)%chunkRangeMs

	// Blocks are created, and retention deadlines taken, at the simulated time, which runs hours a minute.
	var simulatedNow atomic.Int64
	simulatedNow.Store(t0)
	defer func(now func() int64) { nowMs = now }(nowMs)
	nowMs = simulatedNow.Load
	defer burstUnpaced()()

	for range b.N {
		// The active series are the ids [first, first+series): each id has the slot id%series, which the id replacing it
		// at the end of the range takes when the id stops. Their label values are substrings of one string built up
		// front, and the slots are reused, so the fixture neither grows nor leaves holes in the engine's spans.
		ids := series + churnPerRound*rounds
		var text strings.Builder
		text.Grow(ids * 96)
		ends := make([]int, 0, ids*9)
		firsts := make([]int, ids)
		for id := range ids {
			firsts[id] = len(ends)
			realisticLabels(id).Range(func(l promlabels.Label) {
				text.WriteString(l.Value)
				ends = append(ends, text.Len())
			})
		}
		values := text.String()
		names := map[string]string{}
		slots := make([]mimirpb.PreallocTimeseries, series)
		setSlot := func(id int) {
			slot := &slots[id%series]
			if slot.TimeSeries == nil {
				slot.TimeSeries = &mimirpb.TimeSeries{Labels: make([]mimirpb.LabelAdapter, 0, 9), Samples: make([]mimirpb.Sample, 1)}
			}
			slot.Labels = slot.Labels[:0]
			at := firsts[id]
			realisticLabels(id).Range(func(l promlabels.Label) {
				name, ok := names[l.Name]
				if !ok {
					name = strings.Clone(l.Name)
					names[name] = name
				}
				start := 0
				if at > 0 {
					start = ends[at-1]
				}
				slot.Labels = append(slot.Labels, mimirpb.LabelAdapter{Name: name, Value: values[start:ends[at]]})
				at++
			})
		}
		for id := range series {
			setSlot(id)
		}
		// The heap past this is the engine's.
		runtime.GC()
		var base runtime.MemStats
		runtime.ReadMemStats(&base)
		dir := b.TempDir()
		engine, err := OpenEngine(dir, "tenant", EngineOptions{
			Shards:                shards,
			RetentionMs:           retentionHours * realisticHoursMs,
			IdleEvictionMs:        idleEvictionMs,
			SecondaryHashFunction: secondaryHash,
		})
		require.NoError(b, err)

		var compactCPU, compactWall float64
		var compactAlloc uint64
		compactions := 0
		first := 0
		for round := range rounds {
			if round > 0 {
				for id := first; id < first+churnPerRound; id++ {
					setSlot(id + series)
				}
				first += churnPerRound
			}
			ts := t0 + int64(round)*intervalMs
			simulatedNow.Store(ts)
			compactSteadyAppend(b, engine, slots, ts, round)
			measured := round >= measureFrom
			var before runtime.MemStats
			if measured {
				runtime.ReadMemStats(&before)
			}
			started, cpuStart := time.Now(), processCPU()
			require.NoError(b, engine.Compact(context.Background()))
			burstWaitMerges()
			if measured {
				compactWall += time.Since(started).Seconds()
				compactCPU += processCPU() - cpuStart
				var after runtime.MemStats
				runtime.ReadMemStats(&after)
				compactAlloc += after.TotalAlloc - before.TotalAlloc
				compactions++
			}
		}

		if path := os.Getenv("MIMIR_COMPACT_HEAP_PROFILE"); path != "" {
			runtime.GC()
			file, err := os.Create(path)
			require.NoError(b, err)
			require.NoError(b, pprof.Lookup("heap").WriteTo(file, 0))
			require.NoError(b, file.Close())
		}
		runtime.GC()
		runtime.GC()
		var with runtime.MemStats
		runtime.ReadMemStats(&with)
		inMemory := engine.NumSeries()
		runtime.KeepAlive(slots)
		runtime.KeepAlive(values)
		require.NoError(b, engine.Close())

		live := float64(with.HeapAlloc) - float64(base.HeapAlloc)
		b.ReportMetric(live/float64(inMemory), "live-heap-B/series")
		b.ReportMetric(live/(1<<20), "live-heap-MB")
		// Less the fixture's own.
		b.ReportMetric((float64(with.HeapInuse-with.HeapAlloc)-float64(base.HeapInuse-base.HeapAlloc))/(1<<20), "inuse-minus-alloc-MB")
		b.ReportMetric(float64(inMemory), "series")
		b.ReportMetric(compactCPU*1000/float64(compactions), "compact-cpu-ms/call")
		b.ReportMetric(compactWall*1000/float64(compactions), "compact-wall-ms/call")
		b.ReportMetric(float64(compactAlloc)/float64(compactions)/(1<<20), "compact-alloc-MB/call")
	}
}

// compactSteadyAppend appends the round's sample to every slot's series, from workers like the ingester's consumers.
func compactSteadyAppend(b *testing.B, engine *Engine, slots []mimirpb.PreallocTimeseries, ts int64, round int) {
	var (
		wg     sync.WaitGroup
		failed atomic.Value
	)
	fail := func(err error) {
		if err != nil {
			failed.CompareAndSwap(nil, err)
		}
	}
	for worker := range realisticWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			batch := make([]mimirpb.PreallocTimeseries, 0, realisticBatch)
			indices := make([]int, 0, realisticBatch)
			flush := func() {
				if len(batch) == 0 {
					return
				}
				leftover, _, err := engine.AppendFloats(batch, indices, nil, math.MinInt64, math.MaxInt64, 0, false, discardSink{})
				fail(err)
				if len(leftover) > 0 {
					app := engine.Appender(context.Background())
					for _, i := range leftover {
						sample := batch[i].Samples[0]
						_, err := app.Append(0, mimirpb.FromLabelAdaptersToLabels(batch[i].Labels), 0, sample.TimestampMs, sample.Value, nil, nil, storage.AppendV2Options{})
						fail(err)
					}
					fail(app.Commit())
				}
				batch, indices = batch[:0], indices[:0]
			}
			for n := worker; n < len(slots); n += realisticWorkers {
				_, v := realisticSample(n, round, 1)
				slots[n].Samples[0] = mimirpb.Sample{TimestampMs: ts + int64(n%25), Value: v}
				indices = append(indices, len(batch))
				batch = append(batch, slots[n])
				if len(batch) == realisticBatch {
					flush()
				}
			}
			flush()
		}()
	}
	wg.Wait()
	if err, ok := failed.Load().(error); ok {
		require.NoError(b, err)
	}
}
