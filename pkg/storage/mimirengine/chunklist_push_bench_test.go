// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"testing"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// BenchmarkSeriesPushChunks builds a series' chunk list one chunk at a time, as the head cuts them over a retention
// period: a dense series cuts hundreds.
func BenchmarkSeriesPushChunks(b *testing.B) {
	for _, count := range []int{26, 120, 500} {
		b.Run(fmt.Sprintf("chunks=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var series Series
				for n := range count {
					series.pushChunk(ChunkMeta{Ref: chunks.Ref(1 + n*4096), MinTime: int64(n) * 120_000, MaxTime: int64(n)*120_000 + 119_000, Len: 120})
				}
			}
		})
	}
}
