// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/stats/stats_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package stats

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestStats_WallTime(t *testing.T) {
	t.Run("add and load wall time", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddWallTime(time.Second)
		stats.AddWallTime(time.Second)

		assert.Equal(t, 2*time.Second, stats.LoadWallTime())
	})

	t.Run("add and load wall time nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddWallTime(time.Second)

		assert.Equal(t, time.Duration(0), stats.LoadWallTime())
	})
}

func TestStats_CardinalityEstimationAttempted(t *testing.T) {
	t.Run("set and load", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		assert.False(t, stats.LoadCardinalityEstimationAttempted())

		stats.SetCardinalityEstimationAttempted()
		assert.True(t, stats.LoadCardinalityEstimationAttempted())
	})

	t.Run("set and load nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.SetCardinalityEstimationAttempted()

		assert.False(t, stats.LoadCardinalityEstimationAttempted())
	})

	t.Run("merge does not copy it", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.SetCardinalityEstimationAttempted()

		assert.False(t, stats.Copy().LoadCardinalityEstimationAttempted())
	})
}

func TestStats_AddFetchedSeries(t *testing.T) {
	t.Run("add and load series", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddFetchedSeries(100)
		stats.AddFetchedSeries(50)

		assert.Equal(t, uint64(150), stats.LoadFetchedSeries())
	})

	t.Run("add and load series nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddFetchedSeries(50)

		assert.Equal(t, uint64(0), stats.LoadFetchedSeries())
	})
}

func TestStats_AddFetchedChunkBytes(t *testing.T) {
	t.Run("add and load bytes", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddFetchedChunkBytes(4096)
		stats.AddFetchedChunkBytes(4096)

		assert.Equal(t, uint64(8192), stats.LoadFetchedChunkBytes())
	})

	t.Run("add and load bytes nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddFetchedChunkBytes(1024)

		assert.Equal(t, uint64(0), stats.LoadFetchedChunkBytes())
	})
}

func TestStats_AddFetchedChunks(t *testing.T) {
	t.Run("add and load chunks", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddFetchedChunks(20)
		stats.AddFetchedChunks(22)

		assert.Equal(t, uint64(42), stats.LoadFetchedChunks())
	})

	t.Run("add and load chunks nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddFetchedChunks(3)

		assert.Equal(t, uint64(0), stats.LoadFetchedChunks())
	})
}

func TestStats_AddShardedQueries(t *testing.T) {
	t.Run("add and load sharded queries", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddShardedQueries(20)
		stats.AddShardedQueries(22)

		assert.Equal(t, uint32(42), stats.LoadShardedQueries())
	})

	t.Run("add and load sharded queries nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddShardedQueries(3)

		assert.Equal(t, uint32(0), stats.LoadShardedQueries())
	})
}

func TestStats_AddSplitQueries(t *testing.T) {
	t.Run("add and load split queries", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddSplitQueries(10)
		stats.AddSplitQueries(11)

		assert.Equal(t, uint32(21), stats.LoadSplitQueries())
	})

	t.Run("add and load split queries nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddSplitQueries(1)

		assert.Equal(t, uint32(0), stats.LoadSplitQueries())
	})
}

func TestStats_QueueTime(t *testing.T) {
	t.Run("add and load queue time", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddQueueTime(time.Second)
		stats.AddQueueTime(time.Second)

		assert.Equal(t, 2*time.Second, stats.LoadQueueTime())
	})

	t.Run("add and load queue time nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddQueueTime(time.Second)

		assert.Equal(t, time.Duration(0), stats.LoadQueueTime())
	})
}

func TestStats_SamplesProcessed(t *testing.T) {
	t.Run("add and load samples processed", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddSamplesProcessed(10)
		stats.AddSamplesProcessed(20)

		assert.Equal(t, uint64(30), stats.LoadSamplesProcessed())
	})

	t.Run("add and load samples processed nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddSamplesProcessed(10)

		assert.Equal(t, uint64(0), stats.LoadSamplesProcessed())
	})
}

func TestStats_AddRemoteExecutionRequests(t *testing.T) {
	t.Run("add and load requests", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddRemoteExecutionRequests(4096)
		stats.AddRemoteExecutionRequests(4096)

		assert.Equal(t, uint32(8192), stats.LoadRemoteExecutionRequestCount())
	})

	t.Run("add and load requests nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddRemoteExecutionRequests(1024)

		assert.Equal(t, uint32(0), stats.LoadRemoteExecutionRequestCount())
	})
}

func TestStats_EquivalentSamplesRead(t *testing.T) {
	t.Run("add and load equivalent samples read", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddEquivalentSamplesRead(10)
		stats.AddEquivalentSamplesRead(20)

		assert.Equal(t, uint64(30), stats.LoadEquivalentSamplesRead())
	})

	t.Run("add and load equivalent samples read nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddEquivalentSamplesRead(10)

		assert.Equal(t, uint64(0), stats.LoadEquivalentSamplesRead())
	})
}

func TestStats_PhysicalSamplesRead(t *testing.T) {
	t.Run("add and load physical samples read", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddPhysicalSamplesRead(10)
		stats.AddPhysicalSamplesRead(20)

		assert.Equal(t, uint64(30), stats.LoadPhysicalSamplesRead())
	})

	t.Run("add and load physical samples read nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddPhysicalSamplesRead(10)

		assert.Equal(t, uint64(0), stats.LoadPhysicalSamplesRead())
	})
}

func TestStats_AddRetries(t *testing.T) {
	t.Run("add and load retries", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddRetries(2)
		stats.AddRetries(3)

		assert.Equal(t, uint32(5), stats.LoadRetries())
	})

	t.Run("add and load retries nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddRetries(2)

		assert.Equal(t, uint32(0), stats.LoadRetries())
	})
}

func TestStats_SelectorCardinalities(t *testing.T) {
	t.Run("add and load selector cardinalities", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())

		sc1 := SelectorCardinality{
			Matchers:    []LabelMatcher{{Type: 0, Name: "__name__", Value: "foo"}},
			MinT:        100,
			MaxT:        200,
			SeriesCount: 10,
		}
		sc2 := SelectorCardinality{
			Matchers:    []LabelMatcher{{Type: 0, Name: "__name__", Value: "bar"}},
			MinT:        300,
			MaxT:        400,
			SeriesCount: 20,
		}

		stats.AddSeenSelectorCardinality(sc1)
		stats.AddSeenSelectorCardinality(sc2)

		assert.Equal(t, []SelectorCardinality{sc1, sc2}, stats.LoadSeenSelectorCardinalities())

		// Estimated cardinalities are tracked independently of seen cardinalities.
		stats.AddEstimatedSelectorCardinality(sc2)
		stats.AddEstimatedSelectorCardinality(sc1)

		assert.Equal(t, []SelectorCardinality{sc2, sc1}, stats.LoadEstimatedSelectorCardinalities())
		assert.Equal(t, []SelectorCardinality{sc1, sc2}, stats.LoadSeenSelectorCardinalities(), "adding estimated cardinalities must not affect seen cardinalities")
	})

	t.Run("load returns a copy that does not alias the underlying slice", func(t *testing.T) {
		stats, _ := ContextWithEmptyStats(context.Background())
		stats.AddSeenSelectorCardinality(SelectorCardinality{SeriesCount: 1})
		stats.AddEstimatedSelectorCardinality(SelectorCardinality{SeriesCount: 2})

		seen := stats.LoadSeenSelectorCardinalities()
		seen[0].SeriesCount = 999
		estimated := stats.LoadEstimatedSelectorCardinalities()
		estimated[0].SeriesCount = 999

		assert.Equal(t, uint64(1), stats.LoadSeenSelectorCardinalities()[0].SeriesCount)
		assert.Equal(t, uint64(2), stats.LoadEstimatedSelectorCardinalities()[0].SeriesCount)
	})

	t.Run("add and load selector cardinalities nil receiver", func(t *testing.T) {
		var stats *SafeStats
		stats.AddSeenSelectorCardinality(SelectorCardinality{SeriesCount: 1})
		stats.AddEstimatedSelectorCardinality(SelectorCardinality{SeriesCount: 1})

		assert.Nil(t, stats.LoadSeenSelectorCardinalities())
		assert.Nil(t, stats.LoadEstimatedSelectorCardinalities())
	})
}

func TestStats_Merge(t *testing.T) {
	t.Run("merge two stats objects", func(t *testing.T) {
		stats1 := &SafeStats{}
		stats1.AddWallTime(time.Millisecond)
		stats1.AddFetchedSeries(50)
		stats1.AddFetchedChunkBytes(42)
		stats1.AddFetchedChunks(10)
		stats1.AddShardedQueries(20)
		stats1.AddSplitQueries(10)
		stats1.AddQueueTime(5 * time.Second)
		stats1.AddSamplesProcessed(10)
		stats1.AddRemoteExecutionRequests(12)
		stats1.AddEquivalentSamplesRead(13)
		stats1.AddPhysicalSamplesRead(14)
		stats1.AddRetries(2)
		stats1.AddRemoteResponseSeriesCount(1)
		stats1.AddRemoteResponseSamplesCount(2)
		stats1.AddRemoteResponseSeriesBytes(3)
		stats1.AddRemoteResponseSamplesBytes(4)
		sc1 := SelectorCardinality{Matchers: []LabelMatcher{{Name: "__name__", Value: "foo"}}, MinT: 1, MaxT: 2, SeriesCount: 10}
		stats1.AddSeenSelectorCardinality(sc1)
		esc1 := SelectorCardinality{Matchers: []LabelMatcher{{Name: "__name__", Value: "foo"}}, MinT: 1, MaxT: 2, SeriesCount: 100}
		stats1.AddEstimatedSelectorCardinality(esc1)

		stats2 := &SafeStats{}
		stats2.AddWallTime(time.Second)
		stats2.AddFetchedSeries(60)
		stats2.AddFetchedChunkBytes(100)
		stats2.AddFetchedChunks(11)
		stats2.AddShardedQueries(21)
		stats2.AddSplitQueries(11)
		stats2.AddQueueTime(10 * time.Second)
		stats2.AddSamplesProcessed(20)
		stats2.AddRemoteExecutionRequests(14)
		stats2.AddEquivalentSamplesRead(15)
		stats2.AddPhysicalSamplesRead(16)
		stats2.AddRetries(3)
		stats2.AddRemoteResponseSeriesCount(10)
		stats2.AddRemoteResponseSamplesCount(20)
		stats2.AddRemoteResponseSeriesBytes(30)
		stats2.AddRemoteResponseSamplesBytes(40)
		sc2 := SelectorCardinality{Matchers: []LabelMatcher{{Name: "__name__", Value: "bar"}}, MinT: 3, MaxT: 4, SeriesCount: 20}
		stats2.AddSeenSelectorCardinality(sc2)
		esc2 := SelectorCardinality{Matchers: []LabelMatcher{{Name: "__name__", Value: "bar"}}, MinT: 3, MaxT: 4, SeriesCount: 200}
		stats2.AddEstimatedSelectorCardinality(esc2)

		stats1.Merge(stats2)

		assert.Equal(t, 1001*time.Millisecond, stats1.LoadWallTime())
		assert.Equal(t, uint64(110), stats1.LoadFetchedSeries())
		assert.Equal(t, uint64(142), stats1.LoadFetchedChunkBytes())
		assert.Equal(t, uint64(21), stats1.LoadFetchedChunks())
		assert.Equal(t, uint32(41), stats1.LoadShardedQueries())
		assert.Equal(t, uint32(21), stats1.LoadSplitQueries())
		assert.Equal(t, 15*time.Second, stats1.LoadQueueTime())
		assert.Equal(t, uint64(30), stats1.LoadSamplesProcessed())
		assert.Equal(t, uint32(26), stats1.LoadRemoteExecutionRequestCount())
		assert.Equal(t, uint64(28), stats1.LoadEquivalentSamplesRead())
		assert.Equal(t, uint64(30), stats1.LoadPhysicalSamplesRead())
		assert.Equal(t, uint32(5), stats1.LoadRetries())
		assert.Equal(t, uint64(11), stats1.LoadRemoteResponseSeriesCount())
		assert.Equal(t, uint64(22), stats1.LoadRemoteResponseSamplesCount())
		assert.Equal(t, uint64(33), stats1.LoadRemoteResponseSeriesBytes())
		assert.Equal(t, uint64(44), stats1.LoadRemoteResponseSamplesBytes())
		assert.Equal(t, []SelectorCardinality{sc1, sc2}, stats1.LoadSeenSelectorCardinalities())
		assert.Equal(t, []SelectorCardinality{esc1, esc2}, stats1.LoadEstimatedSelectorCardinalities())
	})

	t.Run("merge two nil stats objects", func(t *testing.T) {
		var stats1 *SafeStats
		var stats2 *SafeStats

		stats1.Merge(stats2)

		assert.Equal(t, time.Duration(0), stats1.LoadWallTime())
		stats1.AddRemoteResponseSeriesCount(1)
		stats1.AddRemoteResponseSamplesCount(2)
		stats1.AddRemoteResponseSeriesBytes(3)
		stats1.AddRemoteResponseSamplesBytes(4)
		assert.Zero(t, stats1.LoadRemoteResponseSeriesCount())
		assert.Zero(t, stats1.LoadRemoteResponseSamplesCount())
		assert.Zero(t, stats1.LoadRemoteResponseSeriesBytes())
		assert.Zero(t, stats1.LoadRemoteResponseSamplesBytes())
		assert.Equal(t, uint64(0), stats1.LoadFetchedSeries())
		assert.Equal(t, uint64(0), stats1.LoadFetchedChunkBytes())
		assert.Equal(t, uint64(0), stats1.LoadFetchedChunks())
		assert.Equal(t, uint32(0), stats1.LoadShardedQueries())
		assert.Equal(t, uint32(0), stats1.LoadSplitQueries())
		assert.Equal(t, time.Duration(0), stats1.LoadQueueTime())
		assert.Equal(t, uint64(0), stats1.LoadSamplesProcessed())
		assert.Equal(t, uint32(0), stats1.LoadRemoteExecutionRequestCount())
		assert.Equal(t, uint64(0), stats1.LoadEquivalentSamplesRead())
		assert.Equal(t, uint64(0), stats1.LoadPhysicalSamplesRead())
		assert.Equal(t, uint32(0), stats1.LoadRetries())
		assert.Nil(t, stats1.LoadSeenSelectorCardinalities())
		assert.Nil(t, stats1.LoadEstimatedSelectorCardinalities())
	})
}

func TestStats_Copy(t *testing.T) {
	//exhaustruct:enforce
	s1 := &SafeStats{
		Stats: Stats{
			WallTime:                    1,
			FetchedSeriesCount:          2,
			FetchedChunkBytes:           3,
			FetchedChunksCount:          4,
			ShardedQueries:              5,
			SplitQueries:                6,
			FetchedIndexBytes:           7,
			EstimatedSeriesCount:        8,
			QueueTime:                   9,
			EncodeTime:                  10,
			SamplesProcessed:            11,
			SpunOffSubqueries:           12,
			RemoteExecutionRequestCount: 13,
			SplitRangeVectors:           14,
			EquivalentSamplesRead:       15,
			PhysicalSamplesRead:         16,
			Retries:                     17,
			RemoteResponseSeriesCount:   21,
			RemoteResponseSamplesCount:  22,
			RemoteResponseSeriesBytes:   23,
			RemoteResponseSamplesBytes:  24,
			SeenSelectorCardinalities: []SelectorCardinality{
				{
					Matchers:    []LabelMatcher{{Type: 0, Name: "__name__", Value: "foo"}},
					MinT:        100,
					MaxT:        200,
					SeriesCount: 18,
				},
			},
			EstimatedSelectorCardinalities: []SelectorCardinality{
				{
					Matchers:    []LabelMatcher{{Type: 0, Name: "__name__", Value: "foo"}},
					MinT:        100,
					MaxT:        200,
					SeriesCount: 19,
				},
			},
		},

		selectorCardinalitiesMtx:       sync.Mutex{},
		cardinalityEstimationAttempted: atomic.Bool{},
	}
	s2 := s1.Copy()
	assert.NotSame(t, s1, s2)
	assert.EqualValues(t, s1, s2)

	assert.Nil(t, (*SafeStats)(nil).Copy())
}

func TestStats_ConcurrentMerge(t *testing.T) {
	// Create parent stats object (initially empty)
	parentStats := &SafeStats{}

	// Verify parent is initially empty
	assert.Equal(t, time.Duration(0), parentStats.LoadWallTime())
	assert.Equal(t, uint64(0), parentStats.LoadFetchedSeries())
	assert.Equal(t, uint64(0), parentStats.LoadFetchedChunkBytes())

	// Create 10 child stats objects with known values
	const numChildren = 10
	childStats := make([]*SafeStats, numChildren)

	for i := 0; i < numChildren; i++ {
		child := &SafeStats{}

		child.AddWallTime(100 * time.Millisecond)
		child.AddFetchedSeries(uint64(50))
		child.AddFetchedChunkBytes(uint64(1000))
		child.AddFetchedChunks(uint64(25))
		child.AddShardedQueries(uint32(5))
		child.AddSplitQueries(uint32(10))
		child.AddQueueTime(200 * time.Millisecond)
		child.AddSamplesProcessed(uint64(100))
		child.AddRemoteExecutionRequests(12)
		child.AddEquivalentSamplesRead(13)
		child.AddPhysicalSamplesRead(14)
		child.AddRetries(2)
		child.AddRemoteResponseSeriesCount(1)
		child.AddRemoteResponseSamplesCount(2)
		child.AddRemoteResponseSeriesBytes(3)
		child.AddRemoteResponseSamplesBytes(4)
		child.AddSeenSelectorCardinality(SelectorCardinality{SeriesCount: uint64(i)})
		child.AddEstimatedSelectorCardinality(SelectorCardinality{SeriesCount: uint64(i)})

		childStats[i] = child
	}

	// Channel to coordinate goroutine start
	start := make(chan struct{})
	var wg sync.WaitGroup

	// Launch goroutines to concurrently merge each child with parent
	for i := 0; i < numChildren; i++ {
		wg.Add(1)
		go func(childIndex int) {
			defer wg.Done()

			// Wait for all goroutines to be ready
			<-start

			// Merge this child's stats with parent
			parentStats.Merge(childStats[childIndex])
		}(i)
	}

	// Start all goroutines simultaneously
	close(start)

	// Wait for all goroutines to complete
	wg.Wait()

	// Calculate expected totals (same stats * numChildren)
	expectedWallTime := time.Duration(numChildren) * 100 * time.Millisecond
	expectedSeries := uint64(numChildren * 50)
	expectedChunkBytes := uint64(numChildren * 1000)
	expectedChunks := uint64(numChildren * 25)
	expectedShardedQueries := uint32(numChildren * 5)
	expectedSplitQueries := uint32(numChildren * 10)
	expectedQueueTime := time.Duration(numChildren) * 200 * time.Millisecond
	expectedSamplesProcessed := uint64(numChildren * 100)
	expectedRemoteExecutionRequestCount := uint32(numChildren * 12)
	expectedEquivalentSamplesRead := uint64(numChildren * 13)
	expectedPhysicalSamplesRead := uint64(numChildren * 14)
	expectedRetries := uint32(numChildren * 2)

	// Verify all values match expected totals
	assert.Equal(t, expectedWallTime, parentStats.LoadWallTime(), "WallTime should be sum of all children")
	assert.Equal(t, expectedSeries, parentStats.LoadFetchedSeries(), "FetchedSeries should be sum of all children")
	assert.Equal(t, expectedChunkBytes, parentStats.LoadFetchedChunkBytes(), "FetchedChunkBytes should be sum of all children")
	assert.Equal(t, expectedChunks, parentStats.LoadFetchedChunks(), "FetchedChunks should be sum of all children")
	assert.Equal(t, expectedShardedQueries, parentStats.LoadShardedQueries(), "ShardedQueries should be sum of all children")
	assert.Equal(t, expectedSplitQueries, parentStats.LoadSplitQueries(), "SplitQueries should be sum of all children")
	assert.Equal(t, expectedQueueTime, parentStats.LoadQueueTime(), "QueueTime should be sum of all children")
	assert.Equal(t, expectedSamplesProcessed, parentStats.LoadSamplesProcessed(), "SamplesProcessed should be sum of all children")
	assert.Equal(t, expectedRemoteExecutionRequestCount, parentStats.LoadRemoteExecutionRequestCount(), "RemoteExecutionRequestCount should be sum of all children")
	assert.Equal(t, expectedEquivalentSamplesRead, parentStats.LoadEquivalentSamplesRead(), "EquivalentSamplesRead should be sum of all children")
	assert.Equal(t, expectedPhysicalSamplesRead, parentStats.LoadPhysicalSamplesRead(), "PhysicalSamplesRead should be sum of all children")
	assert.Equal(t, expectedRetries, parentStats.LoadRetries(), "Retries should be sum of all children")
	assert.Equal(t, uint64(numChildren), parentStats.LoadRemoteResponseSeriesCount())
	assert.Equal(t, uint64(numChildren*2), parentStats.LoadRemoteResponseSamplesCount())
	assert.Equal(t, uint64(numChildren*3), parentStats.LoadRemoteResponseSeriesBytes())
	assert.Equal(t, uint64(numChildren*4), parentStats.LoadRemoteResponseSamplesBytes())
	assert.Len(t, parentStats.LoadSeenSelectorCardinalities(), numChildren, "SeenSelectorCardinalities should contain one entry per child")
	assert.Len(t, parentStats.LoadEstimatedSelectorCardinalities(), numChildren, "EstimatedSelectorCardinalities should contain one entry per child")
}
