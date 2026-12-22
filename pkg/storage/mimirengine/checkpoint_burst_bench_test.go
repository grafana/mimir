// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// burstDuty is the ingester's share of a snapshot's time it works.
const burstDuty = 0.1

// burstWindow is how long the benchmark's round of snapshots may spread over, a fraction of the ingester's interval.
const burstWindow = 3 * time.Second

// bigTenantWindow is the window of a round of one large tenant: long enough for its snapshot to spread over more
// than its duty does.
const bigTenantWindow = 20 * time.Second

// burstEngines opens engines with series of chunks over hours, a few of which head compactions turned into blocks,
// for a round of snapshots over them: one large tenant, or many small ones, as the ingester's.
func burstEngines(b *testing.B, tenants, series, shards int) []*Engine {
	engines := make([]*Engine, tenants)
	var wg sync.WaitGroup
	for tenant := range tenants {
		wg.Go(func() {
			e, err := OpenEngine(b.TempDir(), fmt.Sprintf("tenant-%d", tenant), EngineOptions{Shards: shards, TimelyCompaction: true, Checkpoints: true, MaxExemplars: 1000})
			if err != nil {
				panic(err)
			}
			const rounds, intervalMs = 140, 60_000
			for round := range rounds {
				app := e.Appender(context.Background())
				for n := range series {
					ts, v := realisticSample(n, round, intervalMs)
					if _, err := app.Append(0, realisticLabels(n), 0, ts, v, nil, nil, storage.AppendV2Options{}); err != nil {
						panic(err)
					}
				}
				if err := app.Commit(); err != nil {
					panic(err)
				}
				// Blocks, which the engine's state has a hash of every series of.
				if round%40 == 39 {
					if err := e.CompactHead(0, int64(round-20)*intervalMs); err != nil {
						panic(err)
					}
				}
			}
			engines[tenant] = e
		})
	}
	wg.Wait()
	b.Cleanup(func() {
		for _, e := range engines {
			_ = e.Close()
		}
	})
	return engines
}

// checkpointRound is the ingester's round of snapshots.
func checkpointRound(ctx context.Context, engines []*Engine, window time.Duration) error {
	var series uint64
	for _, e := range engines {
		series += e.NumSeries()
	}
	pacer := NewSnapshotPacer(burstDuty, window, series)
	for _, e := range engines {
		if err := pacer.Wait(ctx); err != nil {
			return err
		}
		if err := e.CheckpointPaced(ctx, []byte("offsets"), pacer); err != nil {
			return err
		}
	}
	return nil
}

// cpuSampler samples the process's CPU time, to find the busiest windows of a snapshot.
type cpuSampler struct {
	stop    chan struct{}
	done    chan struct{}
	times   []time.Time
	cpu     []float64
	started float64
}

func startCPUSampler() *cpuSampler {
	s := &cpuSampler{stop: make(chan struct{}), done: make(chan struct{}), started: processCPU()}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			s.times = append(s.times, time.Now())
			s.cpu = append(s.cpu, processCPU())
			select {
			case <-s.stop:
				return
			case <-ticker.C:
			}
		}
	}()
	return s
}

// finish returns the CPU seconds used, and the most cores used over each window.
func (s *cpuSampler) finish(windows ...time.Duration) (float64, []float64) {
	close(s.stop)
	<-s.done
	peaks := make([]float64, len(windows))
	for index, window := range windows {
		from := 0
		for to := range s.times {
			for s.times[to].Sub(s.times[from]) > window {
				from++
			}
			if elapsed := s.times[to].Sub(s.times[from]); elapsed >= window*9/10 {
				peaks[index] = max(peaks[index], (s.cpu[to]-s.cpu[from])/elapsed.Seconds())
			}
		}
	}
	return s.cpu[len(s.cpu)-1] - s.started, peaks
}

// BenchmarkEngineCheckpointBurst runs the ingester's round of paced head snapshots over one large tenant, or many
// small ones. Alone, it reports the round's CPU net of the process's when idle, its garbage collections, and the most
// cores it used over 100ms and over a second: pacing is meant to keep them low. With pushes and selects going on, it
// reports their p99 and longest latencies while the round runs.
func BenchmarkEngineCheckpointBurst(b *testing.B) {
	for _, shape := range []struct {
		name                    string
		tenants, series, shards int
	}{
		{"one-tenant", 1, 200_000, 32},
		{"many-tenants", 100, 2_000, 16},
	} {
		b.Run(shape.name, func(b *testing.B) {
			engines := burstEngines(b, shape.tenants, shape.series, shape.shards)
			b.Run("alone", func(b *testing.B) {
				benchmarkCheckpointAlone(b, engines, burstWindow)
			})
			b.Run("with-pushes-and-selects", func(b *testing.B) {
				benchmarkCheckpointUnderLoad(b, engines, shape.series, burstWindow)
			})
		})
	}
}

// BenchmarkEngineCheckpointBigTenant is BenchmarkEngineCheckpointBurst's round over the one large tenant an ingester
// holds most of its series for, over a longer window, and with the compactions the ingester runs meanwhile: it reports
// the longest a periodic compaction waited, and a forced one, like a flush's.
func BenchmarkEngineCheckpointBigTenant(b *testing.B) {
	const series = 400_000
	engines := burstEngines(b, 1, series, 64)
	// The compactions due after the head compactions, so the ones the benchmark runs have nothing to do.
	for range 10 {
		require.NoError(b, engines[0].Compact(b.Context()))
	}
	b.Run("alone", func(b *testing.B) {
		benchmarkCheckpointAlone(b, engines, bigTenantWindow)
	})
	b.Run("with-compactions", func(b *testing.B) {
		e := engines[0]
		stop := make(chan struct{})
		var wg sync.WaitGroup
		// Each compaction has nothing to do, so how long it takes is how long it waited.
		var periodic, forced time.Duration
		compactEvery := func(interval time.Duration, compact func(context.Context) error, longest *time.Duration) {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
				}
				start := time.Now()
				if err := compact(context.Background()); err != nil {
					panic(err)
				}
				*longest = max(*longest, time.Since(start))
			}
		}
		wg.Go(func() { compactEvery(100*time.Millisecond, e.Compact, &periodic) })
		wg.Go(func() { compactEvery(5*time.Second, e.CompactOOOHead, &forced) })
		started := time.Now()
		b.ResetTimer()
		for b.Loop() {
			require.NoError(b, checkpointRound(b.Context(), engines, bigTenantWindow))
		}
		b.StopTimer()
		close(stop)
		wg.Wait()
		b.ReportMetric(time.Since(started).Seconds()/float64(b.N), "wall-s/round")
		b.ReportMetric(float64(periodic.Milliseconds()), "compact-max-ms")
		b.ReportMetric(float64(forced.Milliseconds()), "forced-compact-max-ms")
	})
	// Last: its pushes move the head on.
	b.Run("with-pushes-and-selects", func(b *testing.B) {
		benchmarkCheckpointUnderLoad(b, engines, series, bigTenantWindow)
	})
}

// benchmarkCheckpointAlone runs rounds over the engines with nothing else going on.
func benchmarkCheckpointAlone(b *testing.B, engines []*Engine, window time.Duration) {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	gcs := stats.NumGC
	// The engines' background work and the sampler's own, which the round's CPU is net of.
	idle := startCPUSampler()
	time.Sleep(time.Second)
	idleCPU, _ := idle.finish()
	idleRate := idleCPU / time.Second.Seconds()
	sampler := startCPUSampler()
	started := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		require.NoError(b, checkpointRound(b.Context(), engines, window))
	}
	b.StopTimer()
	cpu, peaks := sampler.finish(100*time.Millisecond, time.Second)
	runtime.ReadMemStats(&stats)
	b.ReportMetric((cpu-idleRate*time.Since(started).Seconds())/float64(b.N), "cpu-s/round")
	b.ReportMetric(time.Since(started).Seconds()/float64(b.N), "wall-s/round")
	b.ReportMetric(float64(stats.NumGC-gcs)/float64(b.N), "gcs/round")
	b.ReportMetric(peaks[0], "peak-100ms-cores")
	b.ReportMetric(peaks[1], "peak-1s-cores")
}

func benchmarkCheckpointUnderLoad(b *testing.B, engines []*Engine, series int, window time.Duration) {
	ctx := b.Context()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var pushes, selects []time.Duration
	// The newest sample time of the engines' series, which the pushes go on from.
	ts := engines[0].MaxTime()
	wg.Go(func() {
		refs := make([][]storage.SeriesRef, len(engines))
		for round := 0; ; round++ {
			for index, e := range engines {
				select {
				case <-stop:
					return
				default:
				}
				if refs[index] == nil {
					refs[index] = make([]storage.SeriesRef, series)
				}
				start := time.Now()
				app := e.Appender(ctx)
				// A push to a few hundred series of every shard.
				for i := range min(series, 500) {
					n := (round*500 + i) % series
					// A scrape interval on from the last pass over the series.
					ref, err := app.Append(refs[index][n], realisticLabels(n), 0, ts+int64((round*500)/series+1)*15_000, 1, nil, nil, storage.AppendV2Options{})
					if err != nil {
						panic(err)
					}
					refs[index][n] = ref
				}
				if err := app.Commit(); err != nil {
					panic(err)
				}
				mu.Lock()
				pushes = append(pushes, time.Since(start))
				mu.Unlock()
				time.Sleep(200 * time.Microsecond)
			}
		}
	})
	wg.Go(func() {
		name := promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "http_requests_total")
		pod := promlabels.MustNewMatcher(promlabels.MatchEqual, "pod", "pod-7")
		for {
			for _, e := range engines {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				q, err := e.ChunkQuerier(0, 1<<62)
				if err != nil {
					panic(err)
				}
				set := q.Select(ctx, true, nil, name, pod)
				for set.Next() {
				}
				if err := set.Err(); err != nil {
					panic(err)
				}
				_ = q.Close()
				mu.Lock()
				selects = append(selects, time.Since(start))
				mu.Unlock()
				time.Sleep(200 * time.Microsecond)
			}
		}
	})
	b.ResetTimer()
	for b.Loop() {
		require.NoError(b, checkpointRound(ctx, engines, window))
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
	quantile := func(durations []time.Duration, q float64) float64 {
		if len(durations) == 0 {
			return 0
		}
		slices.Sort(durations)
		return float64(durations[int(q*float64(len(durations)-1))].Microseconds())
	}
	b.ReportMetric(quantile(pushes, 0.99), "push-p99-µs")
	b.ReportMetric(quantile(pushes, 1), "push-max-µs")
	b.ReportMetric(quantile(selects, 0.99), "select-p99-µs")
	b.ReportMetric(quantile(selects, 1), "select-max-µs")
}
