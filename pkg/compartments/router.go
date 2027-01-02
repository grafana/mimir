// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"slices"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/grafana/mimir/pkg/mimirpb"
)

// numSlots is the number of slots of a slot table. A key's slot is the top 16 bits of its mixed hash.
const numSlots = 1 << 16

// slotTable gives the read compartment of each slot.
type slotTable [numSlots]uint8

// Router assigns a tenant's metric to a read compartment, based on a hash of the user ID and metric name
// (with classic histogram suffixes _bucket, _sum, and _count stripped so all series of a classic histogram
// route to the same compartment).
// The hash selects one of numSlots slots, and a slot table gives the read compartment of the slot.
type Router struct {
	numCompartments int

	// from and to are the tables of the read compartment counts before and after a migration epoch.
	// A series can be in from[slot] or in to[slot], so queries read both. For a static epoch, the two
	// tables are the same.
	from, to *slotTable

	// migratedPercent is the percentage of the series of the moving slots that go to to[slot].
	migratedPercent uint32

	// allReadCompartmentIDs holds every read compartment ID.
	allReadCompartmentIDs []int
}

// NewRouter creates a Router for a static epoch with the given number of read compartments.
func NewRouter(numReadCompartments int) *Router {
	return NewEpochRouter(Epoch{Type: EpochTypeStatic, ReadCompartments: numReadCompartments})
}

// NewEpochRouter creates a Router for the given epoch. The epoch must be valid.
func NewEpochRouter(epoch Epoch) *Router {
	r := &Router{}
	if epoch.Type == EpochTypeMigration {
		r.numCompartments = epoch.ToReadCompartments
		r.from = buildSlotTable(epoch.FromReadCompartments)
		r.to = buildSlotTable(epoch.ToReadCompartments)
		r.migratedPercent = uint32(epoch.MigratedPercent)
	} else {
		r.numCompartments = epoch.ReadCompartments
		r.from = buildSlotTable(epoch.ReadCompartments)
		r.to = r.from
	}

	r.allReadCompartmentIDs = make([]int, r.numCompartments)
	for id := range r.allReadCompartmentIDs {
		r.allReadCompartmentIDs[id] = id
	}
	return r
}

// buildSlotTable returns the slot table for n read compartments. It starts with all slots in
// compartment 0, and adds the compartments one by one. Each new compartment takes slots, from the
// highest slot down, from the compartments that have more than their new fair share, until it has
// its own fair share. So going from n to n+1 compartments moves the minimum number of slots, and
// only into the new compartment. It uses only integers, so it gives the same table on every
// architecture.
func buildSlotTable(n int) *slotTable {
	table := new(slotTable)
	var count [MaxReadCompartments]int
	count[0] = numSlots

	for c := 1; c < n; c++ {
		k := c + 1
		fairShare := func(id int) int {
			// When the division has a remainder, the compartments with the lowest IDs get one slot more.
			if id < numSlots%k {
				return numSlots/k + 1
			}
			return numSlots / k
		}
		for s := numSlots - 1; s >= 0 && count[c] < fairShare(c); s-- {
			if owner := int(table[s]); count[owner] > fairShare(owner) {
				table[s] = uint8(c)
				count[owner]--
				count[c]++
			}
		}
	}
	return table
}

// mix32 is the 32-bit finalizer of MurmurHash3. FNV-1 doesn't change the top bits of the hash with
// the last byte, so without it metric names that differ only in the last byte would share a slot.
func mix32(h uint32) uint32 {
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

// routingMetricName strips a trailing classic histogram suffix (_bucket, _sum, or _count) when a
// non-empty base name remains, so all series of a classic histogram and its base name route together.
func routingMetricName(metricName string) string {
	n := len(metricName)
	if n <= 4 {
		return metricName
	}
	// Dispatch on the last byte so non-histogram names reject in one byte load, keeping the function
	// under Go's inline budget (cost 74 <= 80) with zero bounds checks or memequal calls.
	switch metricName[n-1] {
	case 't':
		if n > 7 && metricName[n-7:] == "_bucket" {
			return metricName[:n-7]
		}
		if n > 6 && metricName[n-6:] == "_count" {
			return metricName[:n-6]
		}
	case 'm':
		if metricName[n-4:] == "_sum" {
			return metricName[:n-4]
		}
	}
	return metricName
}

func slotForMetric(userID, metricName string) uint16 {
	return uint16(mix32(mimirpb.ShardByMetricName(userID, routingMetricName(metricName))) >> 16)
}

// CompartmentForMetric returns the read compartment ID for the given tenant's metric name, for data
// that has no series labels, such as metadata. During a migration epoch it returns the compartment
// of the old count until the migration reaches 100%. The metricName is only hashed and never
// retained, so it is safe to pass an unsafe (pooled) string.
func (r *Router) CompartmentForMetric(userID, metricName string) int {
	slot := slotForMetric(userID, metricName)
	if r.migratedPercent >= 100 {
		return int(r.to[slot])
	}
	return int(r.from[slot])
}

// CompartmentForSeries returns the read compartment ID that a series of the given tenant goes to.
// During a migration epoch, the series of a moving metric name are split between the compartments of
// both counts by a hash of the series labels, so a metric name with many series moves step by step.
// The strings are only hashed and never retained, so it is safe to pass unsafe (pooled) strings.
func (r *Router) CompartmentForSeries(userID, metricName string, series []mimirpb.LabelAdapter) int {
	return r.compartmentForSlot(slotForMetric(userID, metricName), func() uint32 { return migrationThreshold(userID, series) })
}

// compartmentForSlot returns the read compartment ID that a series in the given slot goes to. It calls
// threshold, which returns the migrationThreshold of the series, only when the read compartment depends
// on it, because the threshold is a hash of all the labels.
func (r *Router) compartmentForSlot(slot uint16, threshold func() uint32) int {
	from, to := r.from[slot], r.to[slot]
	switch {
	case from == to, r.migratedPercent == 0:
		return int(from)
	case r.migratedPercent >= 100:
		return int(to)
	}
	if threshold() < r.migratedPercent {
		return int(to)
	}
	return int(from)
}

// migrationThreshold returns the threshold of a series, from 0 to 99. A series of a moving slot moves when
// the migrated percentage is greater than its threshold. The threshold of each series is fixed, so a
// series that moves at a lower percentage also moves at a higher one.
func migrationThreshold(userID string, series []mimirpb.LabelAdapter) uint32 {
	return mix32(mimirpb.ShardByAllLabelAdapters(userID, series)) % 100
}

// CompartmentsForMatchers returns the read compartments that may hold series matching the given matchers
// (series shard across compartments by metric name). It returns all compartments when it can't restrict
// the query.
//
// It restricts the query using __name__ matchers: an exact equality matcher maps to a single compartment,
// and a regexp whose match set is enumerable (for example "a|b") maps to the compartments of those names.
//
// It covers only the router's epoch: during a migration epoch it returns the compartments of both
// counts, but a query across epochs needs the compartments of each epoch.
func (r *Router) CompartmentsForMatchers(userID string, matchers []*labels.Matcher) []int {
	var (
		exactName  string
		setMatches []string
	)

	// Find the most restrictive enumerable set of candidate metric names from the __name__ matchers. An
	// exact matcher fully determines the name, so it always wins over a regexp's match set.
	for _, m := range matchers {
		if m.Name != model.MetricNameLabel {
			continue
		}

		switch m.Type {
		case labels.MatchEqual:
			// The first exact name fully determines the compartment. A different second exact name would
			// match no series, so whichever compartment we pick is safe (the query returns nothing anyway).
			if exactName == "" {
				exactName = m.Value
			}
		case labels.MatchRegexp:
			// SetMatches returns the finite set of names a regexp matches, or nil when it can't be reduced
			// to one (open-ended like ".+"); in the latter case we can't restrict and fall through to all
			// compartments. Among enumerable regexps, keep the smallest set.
			if sm := m.SetMatches(); len(sm) > 0 && (setMatches == nil || len(sm) < len(setMatches)) {
				setMatches = sm
			}
		}
	}

	if exactName != "" {
		return r.appendCompartmentsForMetric(nil, userID, exactName)
	}
	if len(setMatches) == 0 {
		// The query can't be restricted to a subset of compartments: query all of them.
		return slices.Clone(r.allReadCompartmentIDs)
	}

	var compartments []int
	for _, name := range setMatches {
		compartments = r.appendCompartmentsForMetric(compartments, userID, name)
	}
	return compartments
}

// appendCompartmentsForMetric appends the read compartments that may hold series of the given
// tenant's metric name: one compartment, or two during a migration epoch.
func (r *Router) appendCompartmentsForMetric(compartments []int, userID, metricName string) []int {
	slot := slotForMetric(userID, metricName)
	compartments = appendUnique(compartments, int(r.from[slot]))
	return appendUnique(compartments, int(r.to[slot]))
}

// NumCompartments returns the number of read compartments.
func (r *Router) NumCompartments() int {
	return r.numCompartments
}

// TopicRouter extends Router with the Kafka topic of each read compartment, for callers on the
// ingestion path that need to produce to a compartment's topic.
type TopicRouter struct {
	*Router

	topics []string
}

// NewTopicRouter creates a TopicRouter. topicForReadCompartment returns the Kafka topic of the given
// read compartment ID.
func NewTopicRouter(numReadCompartments int, topicForReadCompartment func(readCompartmentID int) string) *TopicRouter {
	topics := make([]string, numReadCompartments)
	for id := range topics {
		topics[id] = topicForReadCompartment(id)
	}
	return &TopicRouter{Router: NewRouter(numReadCompartments), topics: topics}
}

// TopicForMetric returns the Kafka topic for the given tenant's metric name.
func (r *TopicRouter) TopicForMetric(userID, metricName string) string {
	return r.topics[r.CompartmentForMetric(userID, metricName)]
}

// TopicForCompartment returns the Kafka topic for the given read compartment ID.
func (r *TopicRouter) TopicForCompartment(compartmentID int) string {
	return r.topics[compartmentID]
}

// Topics returns the Kafka topic of every read compartment.
func (r *TopicRouter) Topics() []string {
	return slices.Clone(r.topics)
}

// appendUnique appends v to s only if absent, deduplicating because several matched metric names can
// hash to the same compartment.
func appendUnique[T comparable](s []T, v T) []T {
	for _, existing := range s {
		if existing == v {
			return s
		}
	}
	return append(s, v)
}
