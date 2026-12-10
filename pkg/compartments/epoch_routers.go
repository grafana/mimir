// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"math"
	"sort"

	"github.com/prometheus/prometheus/model/labels"
)

// EpochRouters holds a Router for each compartment epoch, to find the read compartments of the
// compartment epochs that the time range of a query overlaps.
type EpochRouters struct {
	// starts holds the start of each compartment epoch, in milliseconds. The first compartment epoch
	// has no start, so its value is math.MinInt64.
	starts  []int64
	routers []*Router
}

// NewEpochRouters creates the routers of the given compartment epochs. The compartment epochs must be
// valid and there must be at least one.
func NewEpochRouters(epochs Epochs) *EpochRouters {
	r := &EpochRouters{
		starts:  make([]int64, len(epochs)),
		routers: make([]*Router, len(epochs)),
	}
	for i, epoch := range epochs {
		r.starts[i] = math.MinInt64
		if i > 0 {
			r.starts[i] = epoch.Start.UnixMilli()
		}
		r.routers[i] = NewEpochRouter(epoch)
	}
	return r
}

// CompartmentsForMatchers returns the read compartments that may hold series that match the given
// matchers and have samples between minT and maxT, in milliseconds. It returns the read compartments
// of each compartment epoch that the time range overlaps. See Router.CompartmentsForMatchers.
func (r *EpochRouters) CompartmentsForMatchers(userID string, minT, maxT int64, matchers []*labels.Matcher) []int {
	first, last := r.epochAt(minT), r.epochAt(maxT)
	if first >= last {
		return r.routers[last].CompartmentsForMatchers(userID, matchers)
	}

	var (
		compartments []int
		found        [MaxReadCompartments]bool
	)
	for _, router := range r.routers[first : last+1] {
		for _, c := range router.CompartmentsForMatchers(userID, matchers) {
			if !found[c] {
				found[c] = true
				compartments = append(compartments, c)
			}
		}
	}
	return compartments
}

// epochAt returns the index of the compartment epoch that contains the timestamp t, in milliseconds.
func (r *EpochRouters) epochAt(t int64) int {
	// The first start is math.MinInt64, so the result is never negative.
	return sort.Search(len(r.starts), func(i int) bool { return r.starts[i] > t }) - 1
}
