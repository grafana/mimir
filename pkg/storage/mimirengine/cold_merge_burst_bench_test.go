// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// BenchmarkColdMergeBurst is a compaction of a tenant whose shards all have cold blocks to merge, as every compaction
// after a few rounds of series leaving the head has. It reports how long Compact took, how long until the merges were
// done, the CPU, instructions and cycles they took in all and the CPU at the most in any second, and, with pushes and
// selects going on, their p99 and longest over the same window on both sides, which the paced merges take most of.
func BenchmarkColdMergeBurst(b *testing.B) {
	defer func(small int) { coldSmallSeries = small }(coldSmallSeries)
	coldSmallSeries = 0
	for _, run := range []struct {
		load, unpaced bool
	}{{false, false}, {true, false}, {false, true}} {
		load := run.load
		b.Run(fmt.Sprintf("load=%t/unpaced=%t", run.load, run.unpaced), func(b *testing.B) {
			// Unpaced, the merges' CPU is the same work's as at full speed, which is what CPUs that slow down while they
			// are mostly idle, such as a laptop's, make it look more than.
			if run.unpaced {
				defer burstUnpaced()()
			}
			var compactMs, wallMs, cpuMs, sysMs, gcs, instructions, cycles, peak, pushP99, pushMax, selectP99, selectMax float64
			b.StopTimer()
			for range b.N {
				engine := manyColdBlocks(b, 600_000, 15, 64)
				_, before := coldBlocks(engine)
				app := engine.Appender(context.Background())
				for n := range burstLiveSeries {
					_, err := app.Append(0, burstLive(n), 0, 9_000, 1, nil, nil, storage.AppendV2Options{})
					require.NoError(b, err)
				}
				require.NoError(b, app.Commit())
				stop := make(chan struct{})
				var wg sync.WaitGroup
				var mu sync.Mutex
				var pushes, selects []time.Duration
				if load {
					wg.Add(2)
					go func() {
						defer wg.Done()
						pushes = burstPushes(engine, stop, &mu)
					}()
					go func() {
						defer wg.Done()
						selects = burstSelects(engine, stop, &mu)
					}()
				}
				sampler := startMergeCPUSampler(50 * time.Millisecond)
				b.StartTimer()
				started := time.Now()
				cpuStarted, sysStarted := processCPU(), systemCPU()
				instructionsStarted, cyclesStarted := processCounters(b)
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				gcStarted := stats.NumGC
				require.NoError(b, engine.Compact(context.Background()))
				compactMs += float64(time.Since(started).Milliseconds())
				burstWaitMerges()
				cpuMs += (processCPU() - cpuStarted) * 1000
				instructionsDone, cyclesDone := processCounters(b)
				instructions += instructionsDone - instructionsStarted
				cycles += cyclesDone - cyclesStarted
				sysMs += (systemCPU() - sysStarted) * 1000
				runtime.ReadMemStats(&stats)
				gcs += float64(stats.NumGC - gcStarted)
				wallMs += float64(time.Since(started).Milliseconds())
				b.StopTimer()
				peak += sampler.stop(time.Second)
				if load {
					time.Sleep(time.Until(started.Add(burstLoadWindow)))
				}
				close(stop)
				wg.Wait()
				_, after := coldBlocks(engine)
				require.Less(b, after, before)
				mu.Lock()
				pushP99 += quantileMs(pushes, 0.99)
				pushMax += quantileMs(pushes, 1)
				selectP99 += quantileMs(selects, 0.99)
				selectMax += quantileMs(selects, 1)
				mu.Unlock()
				require.NoError(b, engine.Close())
			}
			b.StartTimer()
			n := float64(b.N)
			b.ReportMetric(compactMs/n, "compact-ms")
			b.ReportMetric(wallMs/n, "merged-after-ms")
			b.ReportMetric(cpuMs/n, "cpu-ms")
			b.ReportMetric(sysMs/n, "sys-cpu-ms")
			b.ReportMetric(gcs/n, "gcs")
			b.ReportMetric(peak/n, "peak-cores-1s")
			if instructions > 0 {
				b.ReportMetric(instructions/n/1e9, "G-instructions")
				b.ReportMetric(cycles/n/1e9, "G-cycles")
			}
			if load {
				b.ReportMetric(pushP99/n, "push-p99-ms")
				b.ReportMetric(pushMax/n, "push-max-ms")
				b.ReportMetric(selectP99/n, "select-p99-ms")
				b.ReportMetric(selectMax/n, "select-max-ms")
			}
		})
	}
}

const burstLiveSeries = 20_000

// burstLoadWindow is how long pushes and selects run from the compaction on, longer than the paced merges take.
const burstLoadWindow = 100 * time.Second

// processCounters is the instructions and cycles the process ran, read by the program BENCH_RUSAGE_HELPER names, or
// zero without one: CPU time alone counts work done on a core that runs slower, as a mostly idle one may, as more.
func processCounters(b *testing.B) (instructions, cycles float64) {
	helper := os.Getenv("BENCH_RUSAGE_HELPER")
	if helper == "" {
		return 0, 0
	}
	out, err := exec.Command(helper, strconv.Itoa(os.Getpid())).Output()
	require.NoError(b, err)
	_, err = fmt.Sscan(string(out), &instructions, &cycles)
	require.NoError(b, err)
	return instructions, cycles
}

func burstLive(n int) promlabels.Labels {
	return promlabels.FromStrings("__name__", fmt.Sprintf("live_%d", n%100), "pod", fmt.Sprintf("pod-%d", n))
}

// burstPushes pushes samples of the series that stay in the head until stop, a scrape's worth at a time, and returns how
// long each push took.
func burstPushes(engine *Engine, stop chan struct{}, mu *sync.Mutex) []time.Duration {
	var took []time.Duration
	ts := int64(10_000)
	for batch := 0; ; batch++ {
		select {
		case <-stop:
			return took
		default:
		}
		started := time.Now()
		app := engine.Appender(context.Background())
		for i := range 500 {
			n := (batch*500 + i) % burstLiveSeries
			if _, err := app.Append(0, burstLive(n), 0, ts, 1, nil, nil, storage.AppendV2Options{}); err != nil {
				panic(err)
			}
		}
		if err := app.Commit(); err != nil {
			panic(err)
		}
		mu.Lock()
		took = append(took, time.Since(started))
		mu.Unlock()
		if batch%(burstLiveSeries/500) == burstLiveSeries/500-1 {
			ts += 15_000
		}
		// A scrape interval's samples over a few hundred milliseconds, rather than hours of samples over the merges.
		time.Sleep(10 * time.Millisecond)
	}
}

// burstSelects selects a metric of the cold blocks until stop.
func burstSelects(engine *Engine, stop chan struct{}, mu *sync.Mutex) []time.Duration {
	var took []time.Duration
	for n := 0; ; n++ {
		select {
		case <-stop:
			return took
		default:
		}
		started := time.Now()
		q, err := engine.ChunkQuerier(0, 1<<40)
		if err != nil {
			panic(err)
		}
		set := q.Select(context.Background(), true, nil, promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", fmt.Sprintf("container_metric_%d", n%300)), promlabels.MustNewMatcher(promlabels.MatchEqual, "namespace", "namespace-3"))
		for set.Next() {
		}
		if err := set.Err(); err != nil {
			panic(err)
		}
		_ = q.Close()
		mu.Lock()
		took = append(took, time.Since(started))
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
}

func quantileMs(durations []time.Duration, q float64) float64 {
	if len(durations) == 0 {
		return 0
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)
	return float64(sorted[int(q*float64(len(sorted)-1))].Microseconds()) / 1000
}

// mergeCPUSampler samples the process' CPU time, for the most it took in any window.
type mergeCPUSampler struct {
	done    chan struct{}
	stopped chan struct{}
	times   []time.Time
	cpu     []float64
}

func startMergeCPUSampler(every time.Duration) *mergeCPUSampler {
	s := &mergeCPUSampler{done: make(chan struct{}), stopped: make(chan struct{})}
	s.times, s.cpu = append(s.times, time.Now()), append(s.cpu, processCPU())
	go func() {
		defer close(s.stopped)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-s.done:
				return
			case now := <-ticker.C:
				s.times, s.cpu = append(s.times, now), append(s.cpu, processCPU())
			}
		}
	}()
	return s
}

// stop returns the most cores the process used in any window, over the samples since start.
func (s *mergeCPUSampler) stop(window time.Duration) float64 {
	close(s.done)
	<-s.stopped
	s.times, s.cpu = append(s.times, time.Now()), append(s.cpu, processCPU())
	peak := 0.0
	from := 0
	for to := range s.times {
		for s.times[to].Sub(s.times[from]) > window {
			from++
		}
		// Windows shorter than window, at the start, count as a whole one.
		peak = max(peak, (s.cpu[to]-s.cpu[from])/window.Seconds())
	}
	return peak
}

// systemCPU is the process' CPU time in the kernel, in seconds.
func systemCPU() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6
}
