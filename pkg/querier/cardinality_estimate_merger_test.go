// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/limiter"
)

func TestEstimateMerger(t *testing.T) {
	type add struct {
		value  string
		count  int64
		hashes []uint64
	}
	for name, tc := range map[string]struct {
		dedup     bool
		adds      []add
		wantCount map[string]int64
	}{
		"counts of sources that share no series are added up": {
			adds: []add{
				{value: "up", count: 1},
				{value: "up", count: 3},
				{value: "x", count: 5},
			},
			wantCount: map[string]int64{"up": 4, "x": 5},
		},
		"hashes are unioned, so a series in two sources counts once": {
			dedup: true,
			adds: []add{
				{value: "up", hashes: []uint64{1, 2, 3}},
				{value: "up", hashes: []uint64{3, 4}},
			},
			wantCount: map[string]int64{"up": 4},
		},
		"a group sent in parts by one source is unioned with itself and the others": {
			dedup: true,
			adds: []add{
				{value: "up", hashes: []uint64{1, 2}},
				{value: "up", hashes: []uint64{3}},
				{value: "up", hashes: []uint64{3, 4}},
				{value: "up", hashes: []uint64{5}},
			},
			wantCount: map[string]int64{"up": 5},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newEstimateMerger(context.Background(), tc.dedup)
			for _, a := range tc.adds {
				require.NoError(t, m.add(a.value, a.count, a.hashes))
			}
			var res CardinalityEstimateResult
			require.NoError(t, m.finish(&res))
			assert.Equal(t, tc.wantCount, res.Counts)
		})
	}
}

// A deduplicating group is its own hash set, so many small groups must reach the memory limit at what the sets hold.
func TestEstimateMerger_ChargesHashGroupsAsSets(t *testing.T) {
	// 1,000 one-hash groups take 1,000 * (GroupBytes + 5 + HashBytes) = 221,000 bytes; 64 per group would be 93,000.
	tracker := limiter.NewMemoryConsumptionTracker(context.Background(), 150_000, prometheus.NewCounter(prometheus.CounterOpts{Name: "rejected"}), "test")
	m := newEstimateMerger(limiter.AddMemoryTrackerToContext(context.Background(), tracker), true)
	var err error
	for i := 0; i < 1000 && err == nil; i++ {
		err = m.add(fmt.Sprintf("m%04d", i), 0, []uint64{uint64(i)})
	}
	require.Error(t, err)
	assert.LessOrEqual(t, tracker.CurrentEstimatedMemoryConsumptionBytes(), uint64(150_000))
}
