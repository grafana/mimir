// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFindMostCommonInterval(t *testing.T) {
	tests := map[string]struct {
		intervalCounts map[int64]int64
		expected       int64
	}{
		"no intervals": {
			intervalCounts: map[int64]int64{},
			expected:       0,
		},
		"single interval": {
			intervalCounts: map[int64]int64{15: 479},
			expected:       15,
		},
		"count of the most common interval is higher than every interval": {
			intervalCounts: map[int64]int64{15: 470, 120: 2},
			expected:       15,
		},
		"count of the most common interval is lower than a less common interval": {
			intervalCounts: map[int64]int64{300: 20, 900: 1},
			expected:       300,
		},
		"count of a less common interval is higher than the most common interval": {
			intervalCounts: map[int64]int64{2: 10, 30: 5},
			expected:       2,
		},
		"equally common intervals": {
			intervalCounts: map[int64]int64{60: 5, 30: 5, 120: 5},
			expected:       30,
		},
		"zero interval is as common as other intervals": {
			intervalCounts: map[int64]int64{0: 5, 30: 5, 15: 5},
			expected:       15,
		},
		"zero interval is the most common": {
			intervalCounts: map[int64]int64{0: 6, 15: 5},
			expected:       0,
		},
		"only a zero interval": {
			intervalCounts: map[int64]int64{0: 3},
			expected:       0,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// The result must not depend on the map iteration order, which changes between runs.
			for i := 0; i < 100; i++ {
				require.Equal(t, tc.expected, findMostCommonInterval(tc.intervalCounts))
			}
		})
	}
}

func TestGapThresholdForInterval(t *testing.T) {
	require.Equal(t, int64(22500), gapThresholdForInterval(15))
	require.Equal(t, int64(1500), gapThresholdForInterval(1))

	// Samples less than 500ms apart have an interval of 0s. The threshold must stay positive,
	// because it's used as a divisor when counting the missed samples of a gap.
	require.Equal(t, int64(1500), gapThresholdForInterval(0))
}
