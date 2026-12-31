// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"math"
	"sort"

	"github.com/prometheus/prometheus/model/labels"
)

// EpochRouters holds a Router for each compartment epoch. It finds the read compartments of the
// compartment epochs that the time range of a query overlaps, and the Router and the time range of the
// compartment epoch of a sample timestamp.
type EpochRouters struct {
	epochs []routerWithStart
}

// routerWithStart holds the Router of a compartment epoch and the start of the compartment epoch.
type routerWithStart struct {
	// start is the start of the compartment epoch, in milliseconds. The first compartment epoch has no
	// start, so its value is math.MinInt64.
	start  int64
	router *Router
}

// NewEpochRouters creates the routers of the given compartment epochs. The compartment epochs must be
// valid and there must be at least one.
func NewEpochRouters(epochs Epochs) *EpochRouters {
	r := &EpochRouters{epochs: make([]routerWithStart, len(epochs))}
	for i, epoch := range epochs {
		start := int64(math.MinInt64)
		if i > 0 {
			start = epoch.Start.UnixMilli()
		}
		r.epochs[i] = routerWithStart{start: start, router: NewEpochRouter(epoch)}
	}
	return r
}

// CompartmentsForMatchers returns the read compartments that may hold series that match the given
// matchers and have samples between minT and maxT, in milliseconds. It returns the read compartments
// of each compartment epoch that the time range overlaps. See Router.CompartmentsForMatchers.
func (r *EpochRouters) CompartmentsForMatchers(userID string, minT, maxT int64, matchers []*labels.Matcher) []int {
	first, last := r.epochAt(minT), r.epochAt(maxT)
	if first >= last {
		return r.epochs[last].router.CompartmentsForMatchers(userID, matchers)
	}

	var (
		compartments []int
		found        [MaxReadCompartments]bool
	)
	for _, epoch := range r.epochs[first : last+1] {
		for _, c := range epoch.router.CompartmentsForMatchers(userID, matchers) {
			if !found[c] {
				found[c] = true
				compartments = append(compartments, c)
			}
		}
	}
	return compartments
}

// RouterAt returns the Router of the compartment epoch that contains the timestamp t, in
// milliseconds. It returns the same Router for all the timestamps of a compartment epoch.
func (r *EpochRouters) RouterAt(t int64) *Router {
	return r.epochs[r.epochAt(t)].router
}

// EpochTimeRangeAt returns the earliest and the latest timestamp, in milliseconds, of the compartment
// epoch that contains the timestamp t. The first compartment epoch starts at math.MinInt64, and the
// last compartment epoch ends at math.MaxInt64.
func (r *EpochRouters) EpochTimeRangeAt(t int64) (minT, maxT int64) {
	i := r.epochAt(t)
	minT, maxT = r.epochs[i].start, math.MaxInt64
	if i+1 < len(r.epochs) {
		maxT = r.epochs[i+1].start - 1
	}
	return minT, maxT
}

// NumEpochs returns the number of compartment epochs. It is at least 1.
func (r *EpochRouters) NumEpochs() int {
	return len(r.epochs)
}

// MaxNumCompartments returns the highest number of read compartments of all the compartment epochs.
// All the read compartment IDs that the routers return are lower than it.
func (r *EpochRouters) MaxNumCompartments() int {
	// The number of read compartments never decreases from one valid compartment epoch to the next.
	return r.epochs[len(r.epochs)-1].router.NumCompartments()
}

// epochAt returns the index of the compartment epoch that contains the timestamp t, in milliseconds.
func (r *EpochRouters) epochAt(t int64) int {
	// The first start is math.MinInt64, so the result is never negative.
	return sort.Search(len(r.epochs), func(i int) bool { return r.epochs[i].start > t }) - 1
}
