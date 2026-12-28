// SPDX-License-Identifier: AGPL-3.0-only

package schedulerpb

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Ranges returns the offset ranges to consume keyed by cluster ID. In non-compartment mode,
// cluster ID is set to zero.
func (m JobSpec) Ranges() map[int32]OffsetRange {
	if len(m.OffsetRanges) > 0 {
		return m.OffsetRanges
	}
	return map[int32]OffsetRange{0: {StartOffset: m.StartOffset, EndOffset: m.EndOffset}}
}

// RangesString returns a compact, log-friendly rendering of the offset ranges. In non-compartment
// mode it is "[start,end)"; in compartment mode it is "clusterID:[start,end)" per cluster, sorted
// by cluster ID (e.g. "0:[100,200) 1:[500,700)").
func (m JobSpec) RangesString() string {
	if len(m.OffsetRanges) == 0 {
		return fmt.Sprintf("[%d,%d)", m.StartOffset, m.EndOffset)
	}
	clusters := make([]int32, 0, len(m.OffsetRanges))
	for clusterID := range m.OffsetRanges {
		clusters = append(clusters, clusterID)
	}
	slices.Sort(clusters)
	var b strings.Builder
	for i, clusterID := range clusters {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%d:[%d,%d)", clusterID, m.OffsetRanges[clusterID].StartOffset, m.OffsetRanges[clusterID].EndOffset)
	}
	return b.String()
}

// Validate checks that the spec can be consumed from numClusters Kafka clusters. A spec has either
// start/end offsets, which describe cluster 0 only, or offset ranges.
func (m JobSpec) Validate(numClusters int) error {
	hasStartEnd := m.StartOffset != 0 || m.EndOffset != 0
	hasRanges := len(m.OffsetRanges) > 0

	switch {
	case hasStartEnd && hasRanges:
		return errors.New("start/end_offsets and offset_ranges should not both be set")
	case !hasStartEnd && !hasRanges:
		return errors.New("offset_ranges should not be empty")
	}

	for id := range m.OffsetRanges {
		if int(id) >= numClusters || id < 0 {
			return fmt.Errorf("invalid compartment id, expecting id between [0,%d) got: %d", numClusters, id)
		}
	}
	return nil
}
