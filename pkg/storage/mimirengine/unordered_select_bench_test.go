// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// BenchmarkSelectRecentUnordered queries the last minutes of a metric's series that have hours of chunks. A series
// with an out-of-order chunk has its chunk list read from the start on every query, where an ordered one's is read
// back from its end and stops at the first chunk before the range.
func BenchmarkSelectRecentUnordered(b *testing.B) {
	const (
		series   = 2_000
		scrapeMs = 15_000
		hours    = 13
		rangeMs  = 5 * 60_000
	)
	// How often each series gets a late sample, which the next out-of-order compaction writes out as a chunk of its own.
	for _, oooEvery := range []int64{0, 60 * 60_000, 10 * 60_000, 2 * 60_000} {
		ooo := oooEvery > 0
		b.Run(fmt.Sprintf("late-sample-every=%dm", oooEvery/60_000), func(b *testing.B) {
			e := openEngine(b, b.TempDir(), differentialOptions{oooWindowMs: 3_600_000}, nil)
			b.Cleanup(func() { require.NoError(b, e.Close()) })
			lsets := make([]promlabels.Labels, series)
			for n := range lsets {
				lsets[n] = promlabels.FromStrings("__name__", "metric", "job", fmt.Sprintf("job-%d", n%10), "pod", fmt.Sprintf("pod-%d", n))
			}
			refs := make([]storage.SeriesRef, series)
			end := int64(hours * 3_600_000)
			for ts := int64(scrapeMs); ts <= end; ts += scrapeMs {
				app := e.Appender(context.Background())
				for n := range series {
					ref, err := app.Append(refs[n], lsets[n], 0, ts, 1, nil, nil, storage.AppendV2Options{})
					require.NoError(b, err)
					refs[n] = ref
				}
				if ooo && ts%oooEvery == 0 {
					// A late sample, as a series whose writer retries or batches some samples gets now and then.
					for n := range series {
						_, err := app.Append(refs[n], lsets[n], 0, ts-scrapeMs/2, 1, nil, nil, storage.AppendV2Options{})
						require.NoError(b, err)
					}
				}
				require.NoError(b, app.Commit())
				if ooo && ts%oooEvery == 0 {
					e.compactOOOHead()
				}
			}
			chunkCount := 0
			for _, shard := range e.store.shards {
				if t := shard.tenant.Load(); t != nil {
					t.series.forEach(func(entry *seriesEntry) { chunkCount += len(entry.series.chunks.appendTo(nil)) })
				}
			}
			matcher := promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "metric")
			b.ReportAllocs()
			got := 0
			for b.Loop() {
				q, err := e.ChunkQuerier(end-rangeMs, end)
				if err != nil {
					b.Fatal(err)
				}
				selected, err := q.(*engineChunkQuerier).SelectStreamed(nil, matcher)
				if err != nil {
					b.Fatal(err)
				}
				got = len(selected)
				if err := q.Close(); err != nil {
					b.Fatal(err)
				}
			}
			require.Equal(b, series, got)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/series, "ns/series")
			b.ReportMetric(float64(chunkCount)/series, "chunks/series")
		})
	}
}
