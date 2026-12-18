// SPDX-License-Identifier: AGPL-3.0-only
//go:build linux || darwin

package mimirengine

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/require"
)

// Count sparse files by allocated bytes and hard links only once.
func allocated(dir string) int64 {
	seen := map[uint64]bool{}
	var n int64
	filepath.Walk(dir, func(_ string, f os.FileInfo, err error) error {
		if err == nil && f.Mode().IsRegular() {
			s := f.Sys().(*syscall.Stat_t)
			if !seen[s.Ino] {
				seen[s.Ino] = true
				n += s.Blocks * 512
			}
		}
		return nil
	})
	return n
}

// Sampling can miss peaks shorter than 100ms.
func trackDisk(dir string) func(*testing.B) {
	start := allocated(dir)
	done := make(chan struct{})
	result := make(chan int64)
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		peak := start
		for {
			select {
			case <-t.C:
				peak = max(peak, allocated(dir))
			case <-done:
				result <- peak
				return
			}
		}
	}()
	return func(b *testing.B) {
		close(done)
		peak := <-result
		end := allocated(dir)
		b.ReportMetric(float64(start)/1048576, "source-MiB")
		b.ReportMetric(float64(max(peak, end))/1048576, "peak-MiB")
		b.ReportMetric(float64(end-start)/1048576, "extra-MiB")
	}
}

func BenchmarkMigratePrometheus(b *testing.B) {
	const series = 100000
	for _, samples := range []int{120, 360, 1560} {
		b.Run(fmt.Sprintf("%d_series_%d_samples", series, samples), func(b *testing.B) {
			dir := b.TempDir()
			src := tsdb.DefaultOptions()
			src.MaxBlockDuration = src.MinBlockDuration
			db, err := tsdb.Open(dir, nil, nil, src, nil)
			require.NoError(b, err)
			db.DisableCompactions()
			refs := make([]storage.SeriesRef, series)
			sets := make([]labels.Labels, series)
			for i := range sets {
				sets[i] = labels.FromStrings("__name__", "requests_total", "job", "api", "instance", strconv.Itoa(i))
			}
			for j := range samples {
				a := db.Appender(b.Context())
				for i, ls := range sets {
					refs[i], err = a.Append(refs[i], ls, int64(j)*30000, float64(i+j))
					if err != nil {
						b.Fatal(err)
					}
				}
				require.NoError(b, a.Commit())
				if (j+1)%240 == 0 {
					require.NoError(b, db.CompactHead(tsdb.NewRangeHead(db.Head(), int64(j-239)*30000, int64(j+1)*30000-1)))
					clear(refs)
				}
			}
			require.NoError(b, db.Close())
			for _, name := range []string{"TSDB", "Migration"} {
				b.Run(name, func(b *testing.B) {
					for b.Loop() {
						b.StopTimer()
						work := b.TempDir()
						require.NoError(b, os.CopyFS(work, os.DirFS(dir)))
						stop := trackDisk(work)
						b.StartTimer()
						if name == "TSDB" {
							db, err := tsdb.Open(work, nil, nil, src, nil)
							require.NoError(b, err)
							db.DisableCompactions()
							require.NoError(b, db.Compact(b.Context()))
							b.StopTimer()
							stop(b)
							require.EqualValues(b, series, db.Head().NumSeries())
							require.NoError(b, db.Close())
						} else {
							opts := EngineOptions{Checkpoints: true}
							require.NoError(b, MigratePrometheus(work, "tenant", opts, *src, nil, func() ([]byte, error) { return []byte("{}"), nil }))
							e, err := OpenEngine(work, "tenant", opts)
							require.NoError(b, err)
							require.NoError(b, e.Compact(b.Context()))
							b.StopTimer()
							stop(b)
							require.EqualValues(b, series, e.NumSeries())
							require.NoError(b, e.Abandon())
						}
						b.StartTimer()
					}
				})
			}
		})
	}
}
