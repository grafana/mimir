// SPDX-License-Identifier: AGPL-3.0-only

package schedulerpb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJobSpec_Ranges(t *testing.T) {
	tests := map[string]struct {
		spec     JobSpec
		expected map[int32]OffsetRange
	}{
		"returns the explicit offset ranges when set": {
			spec: JobSpec{OffsetRanges: map[int32]OffsetRange{
				0: {StartOffset: 5, EndOffset: 9},
				1: {StartOffset: 10, EndOffset: 15},
			}},
			expected: map[int32]OffsetRange{
				0: {StartOffset: 5, EndOffset: 9},
				1: {StartOffset: 10, EndOffset: 15},
			},
		},
		"derives a single cluster-zero range from start/end offsets": {
			spec:     JobSpec{StartOffset: 42, EndOffset: 100},
			expected: map[int32]OffsetRange{0: {StartOffset: 42, EndOffset: 100}},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, tc.spec.Ranges())
		})
	}
}

func TestJobSpec_RangesString(t *testing.T) {
	tests := map[string]struct {
		spec     JobSpec
		expected string
	}{
		"non-compartment renders a single range without a cluster prefix": {
			spec:     JobSpec{StartOffset: 42, EndOffset: 100},
			expected: "[42,100)",
		},
		"compartment renders one range per cluster, sorted by cluster ID": {
			spec: JobSpec{OffsetRanges: map[int32]OffsetRange{
				1: {StartOffset: 500, EndOffset: 700},
				0: {StartOffset: 100, EndOffset: 200},
			}},
			expected: "0:[100,200) 1:[500,700)",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, tc.spec.RangesString())
		})
	}
}

func TestJobSpec_Validate(t *testing.T) {
	tests := map[string]struct {
		spec                JobSpec
		compartmentsEnabled bool
		numClusters         int
		expectedErr         string
	}{
		"disabled: accepts a single start/end range": {
			spec:                JobSpec{StartOffset: 1, EndOffset: 5},
			compartmentsEnabled: false,
			numClusters:         1,
		},
		"disabled: accepts start/end offsets starting at offset 0": {
			spec:                JobSpec{StartOffset: 0, EndOffset: 5},
			compartmentsEnabled: false,
			numClusters:         1,
		},
		"disabled: accepts an offset range for cluster 0": {
			spec:                JobSpec{OffsetRanges: map[int32]OffsetRange{0: {StartOffset: 1, EndOffset: 5}}},
			compartmentsEnabled: false,
			numClusters:         1,
		},
		"disabled: rejects an offset range for a cluster other than 0": {
			spec:                JobSpec{OffsetRanges: map[int32]OffsetRange{1: {StartOffset: 1, EndOffset: 5}}},
			compartmentsEnabled: false,
			numClusters:         1,
			expectedErr:         "invalid compartment id",
		},
		"disabled: rejects offset ranges combined with start/end offsets": {
			spec: JobSpec{
				StartOffset:  1,
				EndOffset:    5,
				OffsetRanges: map[int32]OffsetRange{0: {StartOffset: 1, EndOffset: 5}},
			},
			compartmentsEnabled: false,
			numClusters:         1,
			expectedErr:         "offset_ranges should not be set",
		},
		"enabled: accepts offset ranges with valid cluster IDs": {
			spec: JobSpec{OffsetRanges: map[int32]OffsetRange{
				0: {StartOffset: 1, EndOffset: 5},
				3: {StartOffset: 2, EndOffset: 8},
			}},
			compartmentsEnabled: true,
			numClusters:         4,
		},
		"enabled: accepts start/end offsets with one cluster": {
			spec:                JobSpec{StartOffset: 1, EndOffset: 5},
			compartmentsEnabled: true,
			numClusters:         1,
		},
		"enabled: accepts start/end offsets with more than one cluster": {
			spec:                JobSpec{StartOffset: 1, EndOffset: 5},
			compartmentsEnabled: true,
			numClusters:         2,
		},
		"enabled: rejects offset ranges combined with start/end offsets": {
			spec: JobSpec{
				StartOffset:  1,
				EndOffset:    5,
				OffsetRanges: map[int32]OffsetRange{0: {StartOffset: 1, EndOffset: 5}},
			},
			compartmentsEnabled: true,
			numClusters:         4,
			expectedErr:         "start/end_offsets should not be set",
		},
		"enabled: rejects a cluster ID outside the valid range": {
			spec:                JobSpec{OffsetRanges: map[int32]OffsetRange{4: {StartOffset: 1, EndOffset: 5}}},
			compartmentsEnabled: true,
			numClusters:         4,
			expectedErr:         "invalid compartment id",
		},
		"enabled: rejects a negative cluster ID": {
			spec:                JobSpec{OffsetRanges: map[int32]OffsetRange{-1: {StartOffset: 1, EndOffset: 5}}},
			compartmentsEnabled: true,
			numClusters:         4,
			expectedErr:         "invalid compartment id",
		},
		"enabled: rejects empty range": {
			spec:                JobSpec{OffsetRanges: map[int32]OffsetRange{}},
			compartmentsEnabled: true,
			numClusters:         4,
			expectedErr:         "offset_ranges should not be empty when compartments is enabled",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := tc.spec.Validate(tc.compartmentsEnabled, tc.numClusters)
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.expectedErr)
		})
	}
}
