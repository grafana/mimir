// SPDX-License-Identifier: AGPL-3.0-only

package index

import (
	"context"
	"strings"
)

// PostingsEstimate bounds the data covered by candidate postings-offset pages.
// It excludes caching, transport read-ahead and request coalescing. PostingsBytes
// includes list framing and padding, not series data or an intersection estimate.
// Equality and prefix matches can select fewer entries than these page bounds.
type PostingsEstimate struct {
	Pages         uint64
	OffsetBytes   uint64
	PostingsBytes uint64
}

// PostingsEstimator optionally estimates reads from an already loaded directory.
// After directory initialization, estimating performs no page or postings reads.
// A nil values slice selects a prefix range; a non-nil slice selects exact values
// and ignores prefix. The result counts each candidate page once. A false supported
// result means the format cannot provide estimates, not that the match is empty.
type PostingsEstimator interface {
	EstimatePostings(ctx context.Context, name, prefix string, values []string) (estimate PostingsEstimate, supported bool, err error)
}

// EstimatePostings implements PostingsEstimator using only SparsePostingsDirectoryV4 metadata.
func (r *pagedPostingsTable) EstimatePostings(ctx context.Context, name, prefix string, values []string) (PostingsEstimate, bool, error) {
	var estimate PostingsEstimate
	if err := ctx.Err(); err != nil {
		return estimate, true, err
	}
	g := r.dir.lookupGroup(name)
	if g < 0 {
		return estimate, true, nil
	}
	if values != nil && len(values) == 0 {
		return estimate, true, nil
	}

	grp := &r.dir.groups[g]
	if grp.spanCount == 0 {
		target := r.dir.groupCommonPrefix(g)
		matched := false
		if values == nil {
			matched = strings.HasPrefix(target, prefix)
		} else {
			for _, value := range values {
				if err := ctx.Err(); err != nil {
					return PostingsEstimate{}, true, err
				}
				if value == target {
					matched = true
					break
				}
			}
		}
		if matched {
			// Single-value groups resolve from RAM without fetching offset pages (OffsetBytes == 0),
			// while Pages == 1 signals non-emptiness to query planners.
			estimate.Pages = 1
			estimate.PostingsBytes = grp.postingsEnd - grp.firstPostingsOffset
		}
		return estimate, true, nil
	}

	addSpan := func(si int) {
		_, offsetBytes := r.dir.spanPageRange(g, si)
		postStart, postEnd := r.dir.spanPostingsRange(g, si)
		estimate.Pages += uint64(r.dir.spanPageCount(g, si))
		estimate.OffsetBytes += offsetBytes
		estimate.PostingsBytes += postEnd - postStart
	}

	if values == nil {
		first, last := r.dir.prefixSpans(g, prefix)
		for si := first; si < last; si++ {
			if err := ctx.Err(); err != nil {
				return PostingsEstimate{}, true, err
			}
			addSpan(si)
		}
		return estimate, true, nil
	}

	m := int(grp.spanCount)
	seen := make(map[int]struct{}, len(values))
	for _, value := range values {
		if err := ctx.Err(); err != nil {
			return PostingsEstimate{}, true, err
		}
		si := r.dir.valueSpan(g, value)
		if si == m {
			continue
		}
		if _, ok := seen[si]; ok {
			continue
		}
		seen[si] = struct{}{}
		addSpan(si)
	}
	return estimate, true, nil
}
