// SPDX-License-Identifier: AGPL-3.0-only

package v2

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/usagetracker/clock"
)

// testNumShards is the shard count the tests build maps with: the map only uses it to turn a
// tenant-wide series limit into a per-shard one.
const testNumShards = 16

func TestMapStats(t *testing.T) {
	series := atomic.NewUint64(0)
	limit := atomic.NewUint64(1000)

	// Start small so that inserts force a rehash.
	m := New(8, testNumShards)

	s := m.Stats()
	require.Equal(t, uint32(0), s.Resident)
	require.Equal(t, uint32(0), s.Spilled)
	require.Equal(t, uint32(0), s.Rehashes)
	require.Greater(t, s.Length, 0)
	// The limit is always the number of groups times the target average group load.
	require.Equal(t, uint32(s.Length)*maxAvgGroupLoad, s.Limit)

	const inserted = 50
	for i := range inserted {
		created, rejected := m.Put(uint64(i+1), clock.Minutes(1), series, limit, false)
		require.True(t, created)
		require.False(t, rejected)
	}

	s = m.Stats()
	require.Equal(t, uint32(inserted), s.Resident)
	require.Equal(t, inserted, m.Count())
	// Spilled counts groups whose last slot is occupied, which depends on the layout, so only the bound is stable.
	require.LessOrEqual(t, s.Spilled, uint32(s.Length))
	// Inserting 50 elements into a map that started with capacity for 8 must have triggered rehashes.
	require.Greater(t, s.Rehashes, uint32(0))
	require.Equal(t, uint32(s.Length)*maxAvgGroupLoad, s.Limit)
}

func TestNextSize(t *testing.T) {
	t.Run("no limit grows by 1.25x resident", func(t *testing.T) {
		m := New(100, testNumShards)
		for i := uint64(0); i < 100; i++ {
			m.Load(i, 1)
		}
		resident := m.resident
		require.True(t, resident > 0)

		got := m.nextSize(0)
		expected := numGroups(resident * 5 / 4)
		require.Equal(t, expected, got)
	})

	t.Run("limit larger than 1.25x resident uses per-shard limit", func(t *testing.T) {
		m := New(100, testNumShards)
		for i := uint64(0); i < 100; i++ {
			m.Load(i, 1)
		}
		// Total limit across all shards, nextSize divides by testNumShards.
		const totalLimit = testNumShards * 1000
		got := m.nextSize(totalLimit)
		expected := numGroups(1000)
		require.Equal(t, expected, got)
	})

	t.Run("limit smaller than 1.25x resident uses 1.25x", func(t *testing.T) {
		m := New(100, testNumShards)
		for i := uint64(0); i < 100; i++ {
			m.Load(i, 1)
		}
		got := m.nextSize(10)
		expected := numGroups(m.resident * 5 / 4)
		require.Equal(t, expected, got)
	})
}

func TestMaxSpilledGroups(t *testing.T) {
	for _, size := range []uint32{1, 8, 100, 1000, 10000} {
		t.Run(fmt.Sprintf("size %d", size), func(t *testing.T) {
			m := New(size, testNumShards)
			groups := uint32(len(m.index))

			// A rehash packs entries at maxAvgGroupLoad per group, so at most limit/groupSize groups
			// can be full right afterwards. The threshold has to sit above that, otherwise a
			// compaction would immediately trigger another one.
			require.Greater(t, m.maxSpilledGroups(), m.limit/groupSize)

			// It also has to stay within reach: only a group can spill, so a threshold above the
			// number of groups would never be crossed.
			require.LessOrEqual(t, m.maxSpilledGroups(), groups)
		})
	}
}

func TestSpillTriggeredRehashCompacts(t *testing.T) {
	// A spill rehash has to re-pack at the same size, not resize: the groups that spill are dead
	// slots left behind by Cleanup, so growing would waste memory and shrinking would fight the
	// growth path. Build the state directly, because spilled only crosses the threshold after
	// accumulating over several track and cleanup rounds.
	m := New(groupSize*2, testNumShards)
	groups := uint32(len(m.index))
	for g := range m.index {
		m.index[g][last] = spillmark
		m.data[g][last] = spillmark
	}
	m.spilled = groups
	require.Greater(t, m.spilled, m.maxSpilledGroups(), "the test setup must cross the spill threshold")
	require.Less(t, m.resident, m.limit, "the growth trigger must not fire instead")

	before := m.Stats()
	created, rejected := m.Put(1, 10, nil, nil, false)
	require.True(t, created)
	require.False(t, rejected)

	after := m.Stats()
	require.Equal(t, before.Length, after.Length, "a spill rehash must keep the same number of groups")
	require.Equal(t, before.Rehashes+1, after.Rehashes)
	require.Zero(t, after.Spilled, "re-packing must drop the spillmarks")
	require.Equal(t, 1, m.Count())
}

func TestLimitAwareGrowth(t *testing.T) {
	// A whole number of blocks at maxAvgGroupLoad, so that the map is exactly full.
	const perShard uint64 = 32 * groupsPerBlock * maxAvgGroupLoad
	m := New(uint32(perShard), testNumShards)
	total := atomic.NewUint64(0)

	for i := uint64(0); i < perShard; i++ {
		m.Put(i, 1, total, nil, false)
	}
	groupsBefore := len(m.index)

	// Trigger a rehash by adding one more element (no series limit check since limit arg is nil).
	m.Put(perShard, 1, total, nil, false)
	groupsAfter := len(m.index)
	require.Greater(t, groupsAfter, groupsBefore, "one more element than the limit must grow the map")

	// Without limit-aware growth the map would double.
	// With limit-aware growth it should grow to ~1.25x, not 2x.
	require.Less(t, groupsAfter, groupsBefore*2,
		"expected limit-aware growth to be less than 2x: before=%d after=%d", groupsBefore, groupsAfter)

	// When per-shard limit > 1.25x resident, the limit is used.
	m2 := New(uint32(perShard), testNumShards)
	for i := uint64(0); i < perShard; i++ {
		m2.Load(i, 1)
	}
	bigLimit := uint64(m2.resident) * 2 * testNumShards
	got := m2.nextSize(bigLimit)
	expected := numGroups(uint32(bigLimit / testNumShards))
	require.Equal(t, expected, got)
}

func TestMapCleanup(t *testing.T) {
	// itemsMap is a helper that collects the series of m into a map.
	itemsMap := func(t *testing.T, m *Map) map[uint64]clock.Minutes {
		t.Helper()
		got := map[uint64]clock.Minutes{}
		m.Iterate(func(key uint64, value clock.Minutes) { got[key] = value })
		return got
	}

	t.Run("spillmark avoidance with empty slots in group", func(t *testing.T) {
		// With maxAvgGroupLoad=4 and groupSize=8, a small map will have groups
		// that are partially full, so cleanup should avoid spillmarks.
		m := New(4, testNumShards) // 1 group, limit=4
		m.Load(1, 10)
		m.Load(2, 50)

		removed := m.Cleanup(10, nil) // expire key=1
		require.Equal(t, 1, removed)
		require.Equal(t, 1, m.Count())
		require.Zero(t, m.spilled, "should not create spillmarks when group has empty slots")
		require.Equal(t, uint32(1), m.resident)
	})

	t.Run("element expiring at the beginning of a full group becomes empty again", func(t *testing.T) {
		// Force a full group by directly populating all 8 slots.
		m := New(1, testNumShards) // 1 group
		// Fill all groupSize slots directly.
		for j := uint32(0); j < groupSize; j++ {
			m.index[0][j] = prefix(j + prefixOffset)
			m.keys[0][j] = uint64(j + 1)
			if j == 0 {
				m.data[0][j] = xor(10) // will expire
			} else {
				m.data[0][j] = xor(50) // won't expire
			}
			m.resident++
		}
		// We have spilled one group.
		m.spilled++

		removed := m.Cleanup(10, nil) // expire entry at slot 0
		require.Equal(t, 1, removed)
		require.Zero(t, m.rehashes, "Should not have been rehashed")
		require.Equal(t, prefix(empty), m.index[0][0])
		require.Equal(t, xorData(empty), m.data[0][0])
	})

	t.Run("spillmark created when last group element is expired", func(t *testing.T) {
		// Force a full group by directly populating all 8 slots.
		m := New(1, testNumShards) // 1 group
		// Fill all groupSize slots directly.
		for j := uint32(0); j < groupSize; j++ {
			m.index[0][j] = prefix(j + prefixOffset)
			m.keys[0][j] = uint64(j + 1)
			if j == last {
				m.data[0][j] = xor(10) // will expire
			} else {
				m.data[0][j] = xor(50) // won't expire
			}
			m.resident++
		}
		// We have spilled one group.
		m.spilled++

		removed := m.Cleanup(10, nil) // expire entry at slot 0
		require.Equal(t, 1, removed)
		require.Zero(t, m.rehashes, "Should not have been rehashed")
		require.Equal(t, prefix(spillmark), m.index[0][last], "Last element in the group should be a spillmark after cleanup of a group with full last element")
		require.Equal(t, xorData(spillmark), m.data[0][last], "Last element in the group should be a spillmark after cleanup of a group with full last element")
	})

	t.Run("expire last element clears to empty", func(t *testing.T) {
		// Set up a group with 2 elements: slots [0] and [1] occupied, rest empty.
		// Expire element at slot [1] (the last). This should hit the e == j+1 path.
		m := New(1, testNumShards)
		m.index[0][0] = prefix(prefixOffset + 10)
		m.keys[0][0] = 100
		m.data[0][0] = xor(50) // won't expire
		m.index[0][1] = prefix(prefixOffset + 20)
		m.keys[0][1] = 200
		m.data[0][1] = xor(10) // will expire
		m.resident = 2

		removed := m.Cleanup(10, nil)
		require.Equal(t, 1, removed)
		require.Equal(t, uint32(1), m.resident)
		require.Zero(t, m.spilled)
		// Slot 1 should be empty now.
		require.Equal(t, prefix(empty), m.index[0][1])
		require.Equal(t, xorData(empty), m.data[0][1])
		// Slot 0 should still have its data.
		require.Equal(t, prefix(prefixOffset+10), m.index[0][0])
		require.Equal(t, uint64(100), m.keys[0][0])
	})

	t.Run("multiple expirations in same group with shifts", func(t *testing.T) {
		// 4 elements: [0]=expire, [1]=survive, [2]=expire, [3]=survive
		// After expiring [0]: [3] swapped to [0], group is [3-data, 1-data, 2-data]
		// Then [1] is checked (survive), then [2] is checked (expire):
		//   [2] is last element, so e==j+1 path clears it.
		// Result: 2 elements at [0] and [1].
		m := New(1, testNumShards)
		m.index[0][0] = prefix(prefixOffset + 10)
		m.keys[0][0] = 100
		m.data[0][0] = xor(10) // expire

		m.index[0][1] = prefix(prefixOffset + 20)
		m.keys[0][1] = 200
		m.data[0][1] = xor(50) // survive

		m.index[0][2] = prefix(prefixOffset + 30)
		m.keys[0][2] = 300
		m.data[0][2] = xor(10) // expire

		m.index[0][3] = prefix(prefixOffset + 40)
		m.keys[0][3] = 400
		m.data[0][3] = xor(50) // survive
		m.resident = 4

		removed := m.Cleanup(10, nil)
		require.Equal(t, 2, removed)
		require.Equal(t, uint32(2), m.resident)
		require.Zero(t, m.spilled)
		require.Equal(t, 2, m.Count())
	})

	t.Run("expire all elements in partially full group", func(t *testing.T) {
		m := New(1, testNumShards)
		m.index[0][0] = prefix(prefixOffset + 10)
		m.keys[0][0] = 100
		m.data[0][0] = xor(10)

		m.index[0][1] = prefix(prefixOffset + 20)
		m.keys[0][1] = 200
		m.data[0][1] = xor(10)

		m.index[0][2] = prefix(prefixOffset + 30)
		m.keys[0][2] = 300
		m.data[0][2] = xor(10)
		m.resident = 3

		removed := m.Cleanup(10, nil)
		require.Equal(t, 3, removed)
		require.Zero(t, m.resident)
		require.Zero(t, m.spilled)
		require.Equal(t, 0, m.Count())
	})

	t.Run("cleanup shrinks the map when it is far above the limit", func(t *testing.T) {
		m := New(200, testNumShards) // 50 groups
		for i := uint64(0); i < 200; i++ {
			m.Load(i, 10)
		}
		before := m.Stats()

		require.Equal(t, 200, m.Cleanup(10, atomic.NewUint64(1000)))
		require.Zero(t, m.Count())

		after := m.Stats()
		require.Less(t, after.Length, before.Length)
		require.Equal(t, int(numGroups(1000/testNumShards)), after.Length)
		require.Equal(t, before.Rehashes+1, after.Rehashes)
	})

	t.Run("cleanup keeps the size when it is within 2x of the limit", func(t *testing.T) {
		m := New(200, testNumShards) // 50 groups
		for i := uint64(0); i < 200; i++ {
			m.Load(i, 10)
		}
		before := m.Stats()

		// 2400/testNumShards = 150 series per shard, i.e. 38 groups, and 50 groups is less than 2x that.
		require.Equal(t, 200, m.Cleanup(10, atomic.NewUint64(2400)))
		require.Zero(t, m.Count())

		after := m.Stats()
		require.Equal(t, before.Length, after.Length)
		require.Equal(t, before.Rehashes, after.Rehashes)
	})

	t.Run("cleanup never shrinks below the live entries", func(t *testing.T) {
		// Load() ignores limits, so a shard can hold more than its share of the series: a limit that
		// drops must not shrink the map below what is still resident.
		m := New(2000, testNumShards) // 500 groups
		for i := uint64(0); i < 200; i++ {
			m.Load(i, 50) // survives the watermark below
		}
		before := m.Stats()

		require.Zero(t, m.Cleanup(10, atomic.NewUint64(testNumShards))) // 1 series per shard
		require.Equal(t, 200, m.Count())

		after := m.Stats()
		require.Less(t, after.Length, before.Length)
		require.GreaterOrEqual(t, after.Limit, uint32(200))

		got := itemsMap(t, m)
		require.Len(t, got, 200)
		for i := uint64(0); i < 200; i++ {
			require.Equal(t, clock.Minutes(50), got[i])
		}
	})

	// fullGroupWithExpiredLastSlot fills the first group completely with sequential keys, all of
	// which probe from group 0, and then expires only the entry in the last slot. The spillmark it
	// leaves behind then sits next to an occupied slot, which is the layout that actually
	// distinguishes a correct scan from a broken one: a spillmark that follows an empty slot is
	// reported as empty by the byte tricks anyway, so it hides the difference.
	fullGroupWithExpiredLastSlot := func(t *testing.T) (*Map, map[uint64]clock.Minutes) {
		t.Helper()
		m := New(groupSize*2, testNumShards)
		survivors := map[uint64]clock.Minutes{}
		for i := uint64(0); i < groupSize; i++ {
			val := clock.Minutes(50)
			if i == groupSize-1 {
				val = 10 // expires below, and lands in the last slot of the group
			} else {
				survivors[i] = val
			}
			m.Load(i, val)
		}
		require.Equal(t, uint32(1), m.spilled, "the first group must be full")

		require.Equal(t, 1, m.Cleanup(10, nil))
		require.Equal(t, prefix(spillmark), m.index[0][last])
		require.NotEqual(t, prefix(empty), m.index[0][last-1], "the slot before the spillmark must stay occupied")
		return m, survivors
	}

	t.Run("repeated cleanup at the same watermark is a no-op", func(t *testing.T) {
		// A spillmark decodes to a clock value that reads as long expired, so a scan that mistakes
		// one for a live entry removes it again on every pass, underflowing the resident counter.
		m, survivors := fullGroupWithExpiredLastSlot(t)
		count, resident, spilled := m.Count(), m.resident, m.spilled

		for range 3 {
			require.Zero(t, m.Cleanup(10, nil))
			require.Equal(t, count, m.Count())
			require.Equal(t, resident, m.resident)
			require.Equal(t, spilled, m.spilled)
			require.Equal(t, survivors, itemsMap(t, m))
		}
	})

	t.Run("rehash after cleanup does not resurrect expired entries", func(t *testing.T) {
		// Cleanup leaves the keys of removed entries in place on purpose, because writing them
		// costs a cache line per removal. A rehash must skip those slots instead of reloading them.
		m, survivors := fullGroupWithExpiredLastSlot(t)

		m.rehash(uint32(len(m.index)))

		require.Equal(t, len(survivors), m.Count())
		require.Equal(t, survivors, itemsMap(t, m))
	})

	t.Run("spilled accounting", func(t *testing.T) {
		m := New(groupSize*2, testNumShards)
		groups := uint32(len(m.index))

		// Nothing is full yet, so nothing has spilled.
		require.Zero(t, m.Stats().Spilled)

		// Sequential keys all probe from group 0, so groups fill up one after another.
		for g := uint32(0); g < groups; g++ {
			for j := uint32(0); j < groupSize; j++ {
				m.Load(uint64(g*groupSize+j), 10)
			}
			require.Equal(t, g+1, m.Stats().Spilled, "every full group spills into the next one")
		}

		// Cleanup replaces the last slot of a full group with a spillmark, which keeps the group
		// spilling: probing must still walk past it.
		require.Equal(t, int(groups*groupSize), m.Cleanup(10, nil))
		require.Equal(t, groups, m.Stats().Spilled)

		// Writing over a spillmark does not add a new spill either.
		for g := uint32(0); g < groups; g++ {
			for j := uint32(0); j < groupSize; j++ {
				m.Load(uint64(g*groupSize+j), 20)
			}
		}
		require.Equal(t, groups, m.Stats().Spilled)
	})

}

func TestMapIterate(t *testing.T) {
	// newFilled returns a map with n series and what Iterate should yield for it.
	newFilled := func(n int, value clock.Minutes) (*Map, map[uint64]clock.Minutes) {
		m := New(uint32(n), testNumShards)
		want := make(map[uint64]clock.Minutes, n)
		r := rand.New(rand.NewSource(int64(n)))
		for len(want) < n {
			key := r.Uint64()
			if _, ok := want[key]; ok {
				continue
			}
			m.Load(key, value)
			want[key] = value
		}
		return m, want
	}

	t.Run("yields every series once with the lock released", func(t *testing.T) {
		m, want := newFilled(10_000, 7)
		for _, groupsPerLock := range []int{1, 7, 64, 1 << 20} {
			t.Run(fmt.Sprintf("groupsPerLock=%d", groupsPerLock), func(t *testing.T) {
				got := map[uint64]clock.Minutes{}
				yielded := 0
				m.iterate(groupsPerLock, func(key uint64, value clock.Minutes) {
					got[key] = value
					yielded++
					if yielded == 1 {
						if !m.TryLock() {
							t.Fatal("yield should be called with the lock released")
						}
						m.Unlock() // +checklocksforce: checklocks does not track TryLock.
					}
				})
				require.Equal(t, want, got)
				require.Equal(t, len(want), yielded, "every series should be yielded exactly once")
			})
		}
	})

	t.Run("empty map", func(t *testing.T) {
		m := New(0, testNumShards)
		m.iterate(1, func(uint64, clock.Minutes) { t.Fatal("unexpected series") })
	})

	t.Run("keeps reading the old arrays when the map is rehashed", func(t *testing.T) {
		m, want := newFilled(10_000, 7)
		got := map[uint64]clock.Minutes{}
		m.iterate(1, func(key uint64, value clock.Minutes) {
			_, seen := got[key]
			require.False(t, seen, "series %d yielded twice", key)
			got[key] = value
			if len(got) == 1 {
				// yield runs with the lock released, so the map can be changed from here.
				m.EnsureCapacity(uint32(len(m.index)) * maxAvgGroupLoad * 2)
				m.Load(1, 1)
			}
		})
		require.Equal(t, want, got, "the series loaded after the rehash should not be yielded")
	})

	t.Run("concurrent puts and cleanups", func(t *testing.T) {
		// The series in want have a value above the cleanup watermark, so they stay for the whole test.
		// A writer keeps inserting churn series below the watermark and cleaning them up while Iterate runs.
		const n, stay, churn, watermark = 20_000, clock.Minutes(50), clock.Minutes(10), clock.Minutes(20)
		m, want := newFilled(n, stay)
		// Make room for the churn, so that the map is not rehashed.
		m.EnsureCapacity(4 * n)
		series, limit := atomic.NewUint64(n), atomic.NewUint64(100*n)

		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			r := rand.New(rand.NewSource(0))
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				m.Lock()
				for range 100 {
					// Churn keys are odd, want keys were drawn at random, so collisions are not a concern for the assertions below.
					m.Put(r.Uint64()|1, churn, series, limit, true)
				}
				if i%10 == 0 {
					series.Sub(uint64(m.Cleanup(watermark, nil)))
				}
				m.Unlock()
			}
		}()

		for range 5 {
			got := map[uint64]clock.Minutes{}
			m.iterate(8, func(key uint64, value clock.Minutes) {
				_, seen := got[key]
				require.False(t, seen, "series %d yielded twice", key)
				got[key] = value
			})
			for key, value := range want {
				require.Equal(t, value, got[key], "series %d should have been yielded with its value", key)
			}
			for key, value := range got {
				if _, ok := want[key]; !ok {
					require.Equal(t, churn, value, "unexpected value for churn series %d", key)
				}
			}
		}
		close(stop)
		<-done
	})
}

func BenchmarkMapRehash(b *testing.B) {
	for _, size := range []uint32{1e6, 10e6} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			m := New(size, testNumShards)
			r := rand.New(rand.NewSource(1))
			for i := 0; i < int(size); i++ {
				m.Put(r.Uint64(), clock.Minutes(i%128), nil, nil, false)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.rehash(numGroups(size))
			}
		})
	}
}

func BenchmarkMapCleanup(b *testing.B) {
	const idleTimeout = 20 * time.Minute

	const size = 1e6

	// spread spreads the series over 4/3 of the idle timeout, so that about 25% of them expire in one cleanup.
	// That is a corner case, like a deployment that stops a quarter of a tenant's series in the same minute.
	spread := func(r *rand.Rand, now time.Time) time.Time {
		return now.Add(time.Duration(-r.Float64() * float64(idleTimeout) / 3 * 4))
	}
	// churn looks like production: a tenant churns 1/3 to 2/3 of its series every 2h, and the watermark moves
	// once a minute, so a cleanup removes at most one minute of stopped series, 1/360 to 1/180 of them.
	// The other series are active. A cleanup that runs before the watermark moves again removes nothing.
	churn := func(expired float64) func(r *rand.Rand, now time.Time) time.Time {
		return func(r *rand.Rand, now time.Time) time.Time {
			if r.Float64() < expired {
				// Seen for the last time exactly idleTimeout ago, so it expires in this cleanup.
				return now.Add(-idleTimeout)
			}
			return now
		}
	}

	for _, tc := range []struct {
		name     string
		now      time.Time
		lastSeen func(r *rand.Rand, now time.Time) time.Time
	}{
		// The watermark and all the series are before the same two-hour boundary.
		{name: "same-period", now: time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC), lastSeen: spread},
		// The watermark is before a two-hour boundary, and the series are on both sides of it.
		{name: "across-boundary", now: time.Date(2025, 12, 1, 0, 10, 0, 0, time.UTC), lastSeen: spread},
		// Production churn: 2/3 and 1/3 of the series every 2h, and a cleanup with nothing to remove.
		{name: "churn=2of3", now: time.Date(2025, 12, 1, 0, 30, 0, 0, time.UTC), lastSeen: churn(1.0 / 180)},
		{name: "churn=1of3", now: time.Date(2025, 12, 1, 0, 30, 0, 0, time.UTC), lastSeen: churn(1.0 / 360)},
		{name: "churn=0", now: time.Date(2025, 12, 1, 0, 30, 0, 0, time.UTC), lastSeen: churn(0)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			maps := make([]*Map, b.N)
			for i := range maps {
				maps[i] = New(size, testNumShards)
			}
			r := rand.New(rand.NewSource(1))
			for _, m := range maps {
				for i := 0; i < size; i++ {
					ts := tc.lastSeen(r, tc.now)
					m.Put(r.Uint64(), clock.ToMinutes(ts), nil, nil, false)
				}
			}
			b.ResetTimer()
			watermark := tc.now.Add(-idleTimeout)
			removed := 0
			for i := 0; i < b.N; i++ {
				removed += maps[i].Cleanup(clock.ToMinutes(watermark), nil)
			}
			b.ReportMetric(float64(removed)/float64(b.N), "removed/op")
		})
	}
}

func BenchmarkMapTrackCleanupGarbage(b *testing.B) {
	const series = 100e3
	r := rand.New(rand.NewSource(1))
	hashes := make([]uint64, 3*series)
	for i := 0; i < 3*series; i++ {
		hashes[i] = r.Uint64()
	}

	m := New(series, testNumShards)
	now := time.Now()
	for i := 0; i < 3; i++ {
		t := clock.ToMinutes(now)
		for j := 0; j < series; j++ {
			m.Put(hashes[i*series+j], t, nil, nil, false)
		}
		now = now.Add(time.Minute)
	}
	m.Cleanup(clock.ToMinutes(now.Add(-3*time.Minute)), nil)
	for i := 0; i < b.N; i++ {
		t := clock.ToMinutes(now)
		offset := i % 3
		for j := 0; j < series; j++ {
			m.Put(hashes[offset*series+j], t, nil, nil, false)
		}
		now = now.Add(time.Minute)
		m.Cleanup(clock.ToMinutes(now.Add(-3*time.Minute)), nil)
	}
	b.Logf("Rehashes: %d, rehashes per iteration %.2f", m.rehashes, float64(m.rehashes)/float64(b.N))
}

func BenchmarkMapPutBatch(b *testing.B) {
	const requestShardBatch = 64

	for _, size := range []uint32{10e3, 1e6, 10e6} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			r := rand.New(rand.NewSource(1))
			keys := make([]uint64, size)
			for i := range keys {
				keys[i] = r.Uint64()
			}

			newFilled := func() (*Map, *atomic.Uint64, *atomic.Uint64) {
				m := New(size, testNumShards)
				series := atomic.NewUint64(0)
				limit := atomic.NewUint64(uint64(size) * 2 * testNumShards)
				for _, k := range keys {
					m.Put(k, 1, series, limit, true)
				}
				return m, series, limit
			}

			b.Run("workload=hit-same-minute", func(b *testing.B) {
				m, series, limit := newFilled()
				b.Run("method=Put", func(b *testing.B) {
					off := 0
					for b.Loop() {
						if off+requestShardBatch > len(keys) {
							off = 0
						}
						for _, k := range keys[off : off+requestShardBatch] {
							m.Put(k, 1, series, limit, true)
						}
						off += requestShardBatch
					}
				})
				b.Run("method=PutBatch", func(b *testing.B) {
					var created, rejected []uint64
					off := 0
					for b.Loop() {
						if off+requestShardBatch > len(keys) {
							off = 0
						}
						created, rejected = m.PutBatch(keys[off:off+requestShardBatch], 1, series, limit, true, created[:0], rejected[:0])
						off += requestShardBatch
					}
				})
			})

			b.Run("workload=hit-new-minute", func(b *testing.B) {
				m, series, limit := newFilled()
				b.Run("method=Put", func(b *testing.B) {
					off := 0
					ts := clock.Minutes(2)
					for b.Loop() {
						if off+requestShardBatch > len(keys) {
							off = 0
							ts = (ts + 1) % 120
						}
						for _, k := range keys[off : off+requestShardBatch] {
							m.Put(k, ts, series, limit, true)
						}
						off += requestShardBatch
					}
				})
				b.Run("method=PutBatch", func(b *testing.B) {
					var created, rejected []uint64
					off := 0
					ts := clock.Minutes(2)
					for b.Loop() {
						if off+requestShardBatch > len(keys) {
							off = 0
							ts = (ts + 1) % 120
						}
						created, rejected = m.PutBatch(keys[off:off+requestShardBatch], ts, series, limit, true, created[:0], rejected[:0])
						off += requestShardBatch
					}
				})
			})

			b.Run("workload=spilled-and-churn", func(b *testing.B) {
				// Expire 25% of entries so groups carry spillmarks, and replace 5% of each batch with new keys.
				buildChurn := func() (*Map, *atomic.Uint64, *atomic.Uint64, []uint64) {
					m := New(size*2, testNumShards)
					series := atomic.NewUint64(0)
					limit := atomic.NewUint64(uint64(size) * 4 * testNumShards)
					for i, k := range keys {
						ts := clock.Minutes(20)
						if i%4 == 0 {
							ts = 5
						}
						m.Put(k, ts, series, limit, true)
					}
					series.Sub(uint64(m.Cleanup(10, nil)))

					input := make([]uint64, len(keys))
					cr := rand.New(rand.NewSource(2))
					for i, k := range keys {
						if i%20 == 0 {
							input[i] = cr.Uint64()
						} else {
							input[i] = k
						}
					}
					return m, series, limit, input
				}

				b.Run("method=Put", func(b *testing.B) {
					m, series, limit, input := buildChurn()
					off := 0
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if off+requestShardBatch > len(input) {
							off = 0
						}
						for _, k := range input[off : off+requestShardBatch] {
							m.Put(k, 20, series, limit, true)
						}
						off += requestShardBatch
					}
				})
				b.Run("method=PutBatch", func(b *testing.B) {
					m, series, limit, input := buildChurn()
					var created, rejected []uint64
					off := 0
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if off+requestShardBatch > len(input) {
							off = 0
						}
						created, rejected = m.PutBatch(input[off:off+requestShardBatch], 20, series, limit, true, created[:0], rejected[:0])
						off += requestShardBatch
					}
				})
			})
		})
	}
}

func TestIndexMatchEmptyOrSpillmark(t *testing.T) {
	t.Run("all empty", func(t *testing.T) {
		var idx index
		set := idx.matchEmptyOrSpillmark()
		for i := 0; i < groupSize; i++ {
			require.Equal(t, uint32(i), nextMatch(&set))
		}
	})
	t.Run("first busy", func(t *testing.T) {
		var idx index
		idx[0] = prefix(42)
		busy := map[uint32]bool{0: true}
		set := idx.matchEmptyOrSpillmark()
		for i := uint32(0); i < groupSize; i++ {
			if busy[i] {
				continue
			}
			require.Equal(t, i, nextMatch(&set))
		}
	})
	t.Run("alternative", func(t *testing.T) {
		var idx index
		idx[0] = prefix(42)
		idx[2] = prefix(43)
		idx[4] = prefix(44)
		idx[5] = prefix(44)
		busy := map[uint32]bool{0: true, 2: true, 4: true, 5: true}
		set := idx.matchEmptyOrSpillmark()
		for i := uint32(0); i < groupSize; i++ {
			if busy[i] {
				continue
			}
			require.Equal(t, i, nextMatch(&set))
		}
	})
	t.Run("full", func(t *testing.T) {
		var idx index
		for i := 0; i < groupSize; i++ {
			idx[i] = prefix(2 + i)
		}
		set := idx.matchEmptyOrSpillmark()
		require.Zero(t, set)
	})
	t.Run("last is a spillmark", func(t *testing.T) {
		var idx index
		for i := 0; i < groupSize; i++ {
			idx[i] = prefix(2 + i)
		}
		idx[last] = spillmark
		set := idx.matchEmptyOrSpillmark()
		require.NotZero(t, set)
		require.Equal(t, uint32(last), nextMatch(&set))
	})
}

func TestMatchOccupied(t *testing.T) {
	t.Run("all empty", func(t *testing.T) {
		var idx index
		set := idx.matchOccupied()
		require.Zero(t, set)
	})
	t.Run("first busy", func(t *testing.T) {
		var idx index
		idx[0] = prefix(42)
		set := idx.matchOccupied()
		require.NotZero(t, set)
		require.Equal(t, uint32(0), nextMatch(&set))
		require.Zero(t, set)
	})
	t.Run("alternative", func(t *testing.T) {
		var idx index
		idx[0] = prefix(42)
		idx[2] = prefix(43)
		idx[4] = prefix(44)
		idx[5] = prefix(44)

		set := idx.matchOccupied()
		require.NotZero(t, set)
		require.Equal(t, uint32(0), nextMatch(&set))
		require.Equal(t, uint32(2), nextMatch(&set))
		require.Equal(t, uint32(4), nextMatch(&set))
		require.Equal(t, uint32(5), nextMatch(&set))
		require.Zero(t, set)
	})
	t.Run("full", func(t *testing.T) {
		var idx index
		for i := 0; i < groupSize; i++ {
			idx[i] = prefix(2 + i)
		}
		set := idx.matchOccupied()
		for i := 0; i < groupSize; i++ {
			require.NotZero(t, set)
			require.Equal(t, uint32(i), nextMatch(&set))
		}
		require.Zero(t, set)
	})
	t.Run("last is a spillmark", func(t *testing.T) {
		var idx index
		for i := 0; i < groupSize; i++ {
			idx[i] = prefix(2 + i)
		}
		idx[last] = spillmark
		set := idx.matchOccupied()
		for i := 0; i < last; i++ {
			require.NotZero(t, set)
			require.Equal(t, uint32(i), nextMatch(&set))
		}
		require.Zero(t, set)
	})
}

// referenceCleanupGroup is the slot by slot definition of what Cleanup does to a group, which the implementation
// is checked against.
func referenceCleanupGroup(idx *index, d *data, watermark clock.Minutes) int {
	removed := 0
	for j := range groupSize {
		if d[j] == empty || d[j] == spillmark {
			continue
		}
		if !watermark.GreaterOrEqualThan(d[j].clockMinutes()) {
			continue
		}
		removed++
		if j == last {
			idx[j], d[j] = spillmark, spillmark
		} else {
			idx[j], d[j] = empty, empty
		}
	}
	return removed
}

func TestMapCleanupBlock(t *testing.T) {
	m := New(1, testNumShards)
	require.Len(t, m.index, groupsPerBlock, "a map always has whole blocks of groups")
	const resident = 1000

	// check runs Cleanup on a one-block map that holds idx and d, and compares the result with
	// referenceCleanupGroup applied to every group of the block.
	check := func(t *testing.T, idx [groupsPerBlock]index, d [groupsPerBlock]data, watermark clock.Minutes) {
		t.Helper()
		wantIdx, wantData := idx, d
		wantRemoved := 0
		for g := range groupsPerBlock {
			wantRemoved += referenceCleanupGroup(&wantIdx[g], &wantData[g], watermark)
		}
		copy(m.index, idx[:])
		copy(m.data, d[:])
		m.resident = resident
		gotRemoved := m.Cleanup(watermark, nil)
		gotIdx, gotData := [groupsPerBlock]index(m.index), [groupsPerBlock]data(m.data)
		if gotRemoved != wantRemoved || gotIdx != wantIdx || gotData != wantData || m.resident != resident-uint32(wantRemoved) {
			t.Fatalf("watermark %d, index %v, data %v:\ngot  removed %d, index %v, data %v, resident %d\nwant removed %d, index %v, data %v, resident %d",
				watermark, idx, d, gotRemoved, gotIdx, gotData, m.resident, wantRemoved, wantIdx, wantData, resident-wantRemoved)
		}
	}

	t.Run("one entry", func(t *testing.T) {
		// Every value that Put accepts against every watermark byte, in every slot, and in every group
		// of the block, since Cleanup has one unrolled copy of the code per group. This includes bytes
		// that clock.ToMinutes never produces, so that Cleanup matches GreaterOrEqualThan for any input,
		// not only for valid minutes.
		for w := range 256 {
			watermark := clock.Minutes(w)
			for v := range 0xfe {
				value := clock.Minutes(v)
				g := (w + v) % groupsPerBlock
				for j := range groupSize {
					var idx [groupsPerBlock]index
					var d [groupsPerBlock]data
					idx[g][j], d[g][j] = prefix(prefixOffset+j), xor(value)
					check(t, idx, d, watermark)
				}
			}
		}
	})

	t.Run("random blocks", func(t *testing.T) {
		r := rand.New(rand.NewSource(1))
		for range 100_000 {
			var idx [groupsPerBlock]index
			var d [groupsPerBlock]data
			for g := range groupsPerBlock {
				for j := range groupSize {
					switch p := r.Intn(10); {
					case p < 3:
						// Leave the slot empty.
					case p < 4:
						idx[g][j], d[g][j] = spillmark, spillmark
					default:
						idx[g][j], d[g][j] = prefix(prefixOffset+r.Intn(128)), xor(clock.Minutes(r.Intn(0xfe)))
					}
				}
			}
			check(t, idx, d, clock.Minutes(r.Intn(256)))
		}
	})
}
