// SPDX-License-Identifier: AGPL-3.0-only
//go:build linux || darwin

package mimirengine

import (
	"fmt"
	"math"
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
func allocated(b *testing.B, dir string) int64 {
	seen := map[uint64]bool{}
	var n int64
	err := filepath.Walk(dir, func(_ string, f os.FileInfo, err error) error {
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil && f.Mode().IsRegular() {
			s := f.Sys().(*syscall.Stat_t)
			if !seen[s.Ino] {
				seen[s.Ino] = true
				n += s.Blocks * 512
			}
		}
		return nil
	})
	if err != nil {
		b.Errorf("measure migration disk usage: %v", err)
	}
	return n
}

// Sampling can miss peaks shorter than 100ms.
func trackDisk(b *testing.B, dir string) func() {
	start := allocated(b, dir)
	done := make(chan struct{})
	result := make(chan int64)
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		peak := start
		for {
			select {
			case <-t.C:
				peak = max(peak, allocated(b, dir))
			case <-done:
				result <- peak
				return
			}
		}
	}()
	return func() {
		close(done)
		peak := <-result
		end := allocated(b, dir)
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
			cases := []string{"TSDB", "Migration"}
			if samples == 1560 {
				cases = append(cases, "MigrationLast3h", "MigrationLast9h")
			}
			for _, name := range cases {
				b.Run(name, func(b *testing.B) {
					for b.Loop() {
						b.StopTimer()
						work := b.TempDir()
						require.NoError(b, os.CopyFS(work, os.DirFS(dir)))
						stop := trackDisk(b, work)
						b.StartTimer()
						if name == "TSDB" {
							db, err := tsdb.Open(work, nil, nil, src, nil)
							require.NoError(b, err)
							db.DisableCompactions()
							require.NoError(b, db.Compact(b.Context()))
							b.StopTimer()
							stop()
							require.EqualValues(b, series, db.Head().NumSeries())
							require.NoError(b, db.Close())
						} else {
							opts := EngineOptions{Checkpoints: true}
							minTime := int64(math.MinInt64)
							switch name {
							case "MigrationLast9h":
								minTime = int64(samples-1080) * 30000
							case "MigrationLast3h":
								minTime = int64(samples-360) * 30000
							}
							e, err := OpenEngineWithMigration(work, "tenant", opts, *src, minTime, nil, func() ([]byte, error) { return []byte("{}"), nil })
							require.NoError(b, err)
							require.NoError(b, e.Compact(b.Context()))
							b.StopTimer()
							stop()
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
