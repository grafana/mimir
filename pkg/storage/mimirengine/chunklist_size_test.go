// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
)

// Every stored series keeps its chunk list, so it takes exactly its encoded size.
func TestChunkListsTakeExactlyTheirEncodedSize(t *testing.T) {
	for _, count := range []int{1, 2, 26, 300} {
		metas := make([]ChunkMeta, 0, count)
		for index := range count {
			metas = append(metas, ChunkMeta{
				Ref:      chunks.Ref(uint64(index)<<32 | uint64(index*977)),
				MinTime:  int64(index)*1_800_000 - math.MaxInt32,
				MaxTime:  int64(index)*1_800_000 + int64(index*index),
				Len:      uint32(index * 131),
				Encoding: uint8(chunks.EncodingXOR),
			})
		}
		list := chunkListFromMetas(metas)
		require.Equal(t, len(list), cap(list), "%d chunks", count)
		require.Equal(t, metas, list.toSlice(), "%d chunks", count)
	}
}

// Pushing chunks one at a time encodes the list exactly as building it from all of them does, with at most a quarter
// more room than it takes.
func TestChunkListPushesEncodeLikeWholeLists(t *testing.T) {
	var metas []ChunkMeta
	var pushed chunkList
	for index := range 500 {
		meta := ChunkMeta{
			Ref:        chunks.Ref(uint64(index/7)<<32 | uint64((index*7919)%100_000)),
			MinTime:    int64(index)*15_000 - int64(index%3)*40_000,
			MaxTime:    int64(index)*15_000 + int64(index%11)*1_000,
			Len:        uint32(index * 37 % 2048),
			Encoding:   uint8(int(chunks.EncodingXOR) + index%3),
			OutOfOrder: index%5 == 0,
		}
		metas = append(metas, meta)
		pushed.push(meta)
		require.Equal(t, chunkListFromMetas(metas), pushed, "after %d chunks", index+1)
		require.LessOrEqual(t, cap(pushed), len(pushed)+len(pushed)/4+16)
	}
	require.Equal(t, metas, pushed.toSlice())
}

// A series' chunk list stays what building it from its chunks gives, whatever mixes of pushes,
// reassignments and retention it goes through: the kept tail is only used for the list it's from.
func TestSeriesChunksStayExactThroughPushesAndReplacements(t *testing.T) {
	var series Series
	var metas []ChunkMeta
	random := rand.New(rand.NewPCG(3, 4))
	for index := range 3_000 {
		switch random.IntN(10) {
		case 0:
			// Like a snapshot restore or a compaction rewriting chunks: the list is replaced, here by
			// one whose last chunk differs.
			metas = append([]ChunkMeta(nil), metas[:len(metas)/2]...)
			series.setChunks(metas)
		case 1:
			// Like retention: the oldest chunks go.
			cutoff := int64(index-50) * 15_000
			series.retainChunks(func(chunk *ChunkMeta) bool { return chunk.MaxTime >= cutoff })
			kept := metas[:0]
			for _, meta := range metas {
				if meta.MaxTime >= cutoff {
					kept = append(kept, meta)
				}
			}
			metas = kept
		default:
			meta := ChunkMeta{
				Ref:      chunks.Ref(uint64(index/9)<<32 | uint64(random.IntN(1<<20))),
				MinTime:  int64(index) * 15_000,
				MaxTime:  int64(index)*15_000 + int64(random.IntN(14_000)),
				Len:      uint32(random.IntN(1024)),
				Encoding: uint8(chunks.EncodingHistogram),
			}
			metas = append(metas, meta)
			series.pushChunk(meta)
		}
		require.Equal(t, chunkListFromMetas(metas), series.chunks, "step %d", index)
	}
}

// A query reads the chunks of its range only, which are the ones decoding the whole list gives that overlap it, in the
// list's order: with out-of-order chunks among the others, references going back, and values of every varint length.
func TestChunkListOverlappingIsTheDecodedChunksInTheRange(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 6))
	for list := range 300 {
		var metas []ChunkMeta
		minTime := random.Int64N(1<<40) - 1<<39
		for range random.IntN(40) {
			meta := ChunkMeta{
				Ref:        chunks.Ref(random.Uint64() >> random.IntN(64)),
				MinTime:    minTime,
				MaxTime:    minTime + random.Int64N(1<<uint(random.IntN(40))),
				Len:        uint32(random.Uint64() >> (32 + random.IntN(33))),
				Encoding:   uint8(random.IntN(3) + 1),
				OutOfOrder: random.IntN(4) == 0,
			}
			if meta.OutOfOrder {
				meta.MinTime -= random.Int64N(1 << 30)
			}
			metas = append(metas, meta)
			minTime += random.Int64N(1 << uint(random.IntN(33)))
		}
		encoded := chunkListFromMetas(metas)
		windows := [][2]int64{{math.MinInt64, math.MaxInt64}, {math.MaxInt64, math.MaxInt64}, {math.MinInt64, math.MinInt64}}
		for _, meta := range metas {
			windows = append(windows, [2]int64{meta.MinTime, meta.MinTime}, [2]int64{meta.MaxTime, meta.MaxTime}, [2]int64{meta.MaxTime + 1, math.MaxInt64}, [2]int64{math.MinInt64, meta.MinTime - 1})
		}
		for range 20 {
			start := minTime - random.Int64N(1<<34)
			windows = append(windows, [2]int64{start, start + random.Int64N(1<<34)})
		}
		for _, window := range windows {
			var expected []ChunkMeta
			for _, meta := range encoded.toSlice() {
				if meta.MinTime <= window[1] && meta.MaxTime >= window[0] {
					expected = append(expected, meta)
				}
			}
			require.Equal(t, expected, encoded.appendOverlappingFrom(nil, chunkSkip{}, window[0], window[1]), "list %d, window %v", list, window)
		}
	}
}

// A series reads the chunks of a range back from the end of its list while the list is in order, and from its start
// once a chunk isn't: whatever pushes, replacements and retention it goes through, it reads the chunks decoding the
// whole list gives that overlap the range, and finds whether there are any.
func TestSeriesChunksOverlappingAreTheDecodedChunksInTheRange(t *testing.T) {
	random := rand.New(rand.NewPCG(9, 10))
	for run := range 20 {
		var series Series
		var metas []ChunkMeta
		next := random.Int64N(1 << 40)
		inOrder := 0
		for step := range 400 {
			switch roll := random.IntN(100); {
			case roll < 3:
				metas = append([]ChunkMeta(nil), metas[:random.IntN(len(metas)+1)]...)
				series.setChunks(metas)
			case roll < 6:
				cutoff := next - random.Int64N(40*1_800_000)
				series.retainChunks(func(chunk *ChunkMeta) bool { return chunk.MaxTime >= cutoff })
				metas = slices.DeleteFunc(metas, func(meta ChunkMeta) bool { return meta.MaxTime < cutoff })
			default:
				meta := ChunkMeta{
					Ref:      chunks.Ref(uint64(step/50)<<32 | uint64(random.IntN(1<<30))),
					MinTime:  next,
					MaxTime:  next + random.Int64N(1_800_000),
					Len:      uint32(random.IntN(1 << 12)),
					Encoding: uint8(random.IntN(3) + 1),
				}
				switch {
				case roll < 8 && run%2 == 0:
					// A late sample's chunk, among the in-order ones.
					meta.OutOfOrder = true
					meta.MinTime -= random.Int64N(1 << 26)
				case roll < 10:
					// One that ends before the last: overlapping chunks of a series that has floats and histograms.
					meta.MinTime -= random.Int64N(1 << 26)
					meta.MaxTime = meta.MinTime + random.Int64N(1_000)
				default:
					next = meta.MaxTime + 1 + random.Int64N(30_000)
				}
				metas = append(metas, meta)
				series.pushChunk(meta)
			}
			require.Equal(t, chunkListFromMetas(metas), series.chunks, "run %d step %d", run, step)
			unordered := false
			for index := range metas {
				unordered = unordered || metas[index].OutOfOrder || index > 0 && metas[index].MaxTime < slices.MaxFunc(metas[:index], func(a, b ChunkMeta) int { return cmp.Compare(a.MaxTime, b.MaxTime) }).MaxTime
			}
			require.Equal(t, unordered, series.chunksUnordered, "run %d step %d", run, step)
			if !unordered && len(metas) > 1 {
				inOrder++
			}
			windows := [][2]int64{{math.MinInt64, math.MaxInt64}, {next, math.MaxInt64}, {math.MinInt64, next - 40*1_800_000}}
			for _, meta := range metas {
				windows = append(windows, [2]int64{meta.MinTime, meta.MinTime}, [2]int64{meta.MaxTime, meta.MaxTime}, [2]int64{meta.MaxTime + 1, math.MaxInt64}, [2]int64{meta.MaxTime + 1, meta.MaxTime + 300_000})
			}
			for range 10 {
				start := next - random.Int64N(48*1_800_000)
				windows = append(windows, [2]int64{start, start + random.Int64N(8*1_800_000)})
			}
			for _, window := range windows {
				var expected []ChunkMeta
				for _, meta := range metas {
					if meta.MinTime <= window[1] && meta.MaxTime >= window[0] {
						expected = append(expected, meta)
					}
				}
				got, it := series.appendChunksOverlapping(nil, window[0], window[1])
				if it.rest != nil {
					for _, want := range expected {
						meta, ok := it.next()
						if !ok || want != meta {
							t.Fatalf("streamed chunk %v, ok=%v, want %v", meta, ok, want)
						}
					}
					require.Empty(t, it.rest)
				}
				require.Equal(t, expected, got, "run %d step %d window %v", run, step, window)
				require.Equal(t, len(expected) > 0, series.completedChunkIn(window[0], window[1]), "run %d step %d window %v", run, step, window)
			}
		}
		require.Positive(t, inOrder)
	}
}

func BenchmarkSeriesPushChunk(b *testing.B) {
	for _, chunksPerSeries := range []int{10, 1_000} {
		b.Run(fmt.Sprintf("chunks=%d", chunksPerSeries), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				var series Series
				for index := range chunksPerSeries {
					series.pushChunk(ChunkMeta{Ref: chunks.Ref(index * 1_000), MinTime: int64(index) * 30_000, MaxTime: int64(index)*30_000 + 29_000, Len: 900})
				}
			}
		})
	}
}

func BenchmarkChunkListPush(b *testing.B) {
	for _, chunksPerSeries := range []int{10, 1_000} {
		b.Run(fmt.Sprintf("chunks=%d", chunksPerSeries), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				var list chunkList
				for index := range chunksPerSeries {
					list.push(ChunkMeta{Ref: chunks.Ref(index * 1_000), MinTime: int64(index) * 30_000, MaxTime: int64(index)*30_000 + 29_000, Len: 900})
				}
			}
		})
	}
}
