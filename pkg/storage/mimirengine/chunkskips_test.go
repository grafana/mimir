// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// TestChunkSkipsFindTheChunksOfARange checks that the chunks a query of a list that isn't in order finds from its
// skips are the ones decoding the whole list finds, for lists built by pushing chunks and by setting them.
func TestChunkSkipsFindTheChunksOfARange(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	for round := range 200 {
		count := 1 + random.Intn(300)
		lateEvery := 1 + random.Intn(20)
		metas := make([]ChunkMeta, 0, count)
		next := int64(0)
		for n := range count {
			meta := ChunkMeta{Ref: chunks.Ref(1 + n*100 + random.Intn(50)), Len: uint32(1 + random.Intn(200))}
			if n%lateEvery == lateEvery-1 {
				// A late chunk, anywhere in the last hours, as out-of-order compaction writes them.
				meta.MinTime = max(0, next-random.Int63n(4*3_600_000))
				meta.MaxTime = meta.MinTime + random.Int63n(600_000)
				meta.OutOfOrder = true
			} else {
				meta.MinTime = next
				meta.MaxTime = next + 1_800_000
				next += 1_800_000 + random.Int63n(60_000)
			}
			metas = append(metas, meta)
		}

		var pushed, set Series
		for _, meta := range metas {
			pushed.pushChunk(meta)
		}
		set.setChunks(metas)
		for _, series := range []*Series{&pushed, &set} {
			if series.chunksUnordered && count >= 2*chunkSkipEvery {
				require.NotNil(t, series.chunkSkips(), "round %d", round)
				require.Equal(t, count, series.chunkSkips().count)
			}
			for range 50 {
				start := random.Int63n(next + 3_600_000)
				end := start + random.Int63n(2*3_600_000)
				var want []ChunkMeta
				for _, meta := range metas {
					if meta.MinTime <= end && meta.MaxTime >= start {
						want = append(want, meta)
					}
				}
				got, _ := series.appendChunksOverlapping(nil, start, end)
				require.Equal(t, want, got, "round %d [%d, %d]", round, start, end)
				require.Equal(t, len(want) > 0, series.completedChunkIn(start, end), "round %d [%d, %d]", round, start, end)
			}
		}
	}
}

// TestChunkSkipsLeaveWithTheDisorder checks that a list set in order again keeps no skips, nor the extra state they
// took.
func TestChunkSkipsLeaveWithTheDisorder(t *testing.T) {
	var series Series
	metas := make([]ChunkMeta, 0, 3*chunkSkipEvery)
	for n := range 3 * chunkSkipEvery {
		metas = append(metas, ChunkMeta{Ref: chunks.Ref(n + 1), MinTime: int64(n) * 1000, MaxTime: int64(n)*1000 + 999, Len: 1, OutOfOrder: n == 0})
	}
	series.setChunks(metas)
	require.NotNil(t, series.chunkSkips())
	metas[0].OutOfOrder = false
	series.setChunks(metas)
	require.Nil(t, series.chunkSkips())
	require.Nil(t, series.extra)
}
