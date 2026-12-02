// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"

	"github.com/prometheus/common/model"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/seriesstore/chunks"
	"github.com/grafana/mimir/pkg/storage/seriesstore/labels"
	"github.com/grafana/mimir/pkg/storage/sharding"
)

// The engine's native resources' API, over the store resources.go keeps them in.

// Without EntityRefs, the identifying attributes are service.name, service.namespace and service.instance.id, which
// job and instance derive from, as #17740 splits them.

func isIdentifyingResourceAttribute(key string) bool {
	return key == "service.name" || key == "service.namespace" || key == "service.instance.id"
}

// ResourceLimits are the native resources' soft limits, in sample time: past them, changes coalesce into a range of
// unknown resource until their window ends, and are counted, but samples are never rejected. 0 is no limit.
type ResourceLimits struct {
	// The window the limits count in.
	WindowMs int64
	// How many times a series' identity may change per window.
	MaxIdentityChangesPerSeries int
	// How many versions of its description an identity may have per window.
	MaxVersionsPerIdentity int
	// How many new identities the engine takes per window, and how many bytes the dictionaries' values may have.
	MaxNewIdentities int
	MaxBytes         int64
}

// ResourceLimit is one of the native resources' limits.
type ResourceLimit int

const (
	// A series' identity changes per window.
	ResourceIdentityChangeLimit ResourceLimit = iota
	// An identity's versions per window.
	ResourceVersionLimit
	// New identities per window, and the dictionaries' bytes.
	ResourceDictionaryLimit
)

// SetNativeResources sets whether the series' resources are kept, from the next batch on. Off, the coverage starts
// again, like SetNativeMetricMetadata's.
func (e *Engine) SetNativeResources(enabled bool) {
	e.nativeResources.Store(enabled)
	if !enabled && e.resourcesObservedFrom.Load() != math.MaxInt64 {
		e.resourcesObservedFrom.Store(math.MaxInt64)
	}
}

// ResourceVersion is a series' resource from a time on.
type ResourceVersion struct {
	EffectiveFrom int64
	// The resource's attributes, the identifying ones first, each by key; nil for an unknown resource.
	Identifying, Descriptive []mimirpb.ResourceAttribute
	// With a lookup by reference, the attributes' values by their hashes instead, each set when the version has the
	// value: an unknown resource has neither, and an unknown description no description.
	IdentityHash, DescriptionHash ResourceHash
	HasIdentity, HasDescription   bool
	// Whether the version stands for changes over a limit, with the latest of their values, or none if unknown.
	Coalesced bool
}

// NativeResourcesSeries is a head series' native resources.
type NativeResourcesSeries struct {
	// The series' labels; empty with a lookup by reference, which answers their hashes instead: Prometheus'
	// labels.StableHash, by which queries shard, and, when asked for, the same of the labels but the metric name.
	Labels                            promlabels.Labels
	LabelsHash, LabelsHashWithoutName uint64
	Versions                          []ResourceVersion
	// The timestamp of the series' newest sample the engine holds, which its last version lasts until, or
	// math.MinInt64 when it holds none.
	NewestSample int64
}

// NativeResources returns the native resources in force during [mint, maxt] of the head series that match any of
// matcherSets, in label order, at most limit of them with a positive limit, and whether more matched.
func (e *Engine) NativeResources(ctx context.Context, matcherSets [][]*promlabels.Matcher, mint, maxt int64, limit int) ([]NativeResourcesSeries, bool, error) {
	series, limited, _, err := e.NativeResourcesCapped(ctx, matcherSets, mint, maxt, limit, 0, NativeResourcesOptions{})
	return series, limited, err
}

// NativeResourcesOptions are a native resources lookup's optional paths, which the tenant's runtime switches choose on
// every lookup, so that turning one off takes effect at once.
type NativeResourcesOptions struct {
	// SetMatching matches a large alternation of literals against a set of its values rather than the regex.
	SetMatching bool
	// Unsorted leaves the series in shard order, for a caller that orders them itself, as a lookup by target groups
	// them and sorts the targets. A positive limit, which keeps the first series in label order, sorts them anyway.
	Unsorted bool
	// Memo decodes each attribute value once per lookup, outside the resources' lock, rather than once per series
	// under it. The versions of one value then share its attributes, which callers mustn't change.
	Memo bool
	// ByReference answers each series by its labels' hashes rather than its labels, and each version by its values'
	// hashes rather than their attributes, in shard order, for a caller that merges and matches series by their
	// hashes and resolves the values itself. It takes no limit, which would keep the first series in label order.
	ByReference bool
	// HashWithoutName answers each series by reference with its labels' hash without the metric name too.
	HashWithoutName bool
}

// errLookupByReferenceLimit is a lookup by reference's error with a limit.
var errLookupByReferenceLimit = errors.New("a native resources lookup by reference takes no limit")

// withoutMetricName is a series' labels but its metric name, for their hash.
type withoutMetricName struct{ labels.LabelSet }

func (l withoutMetricName) Get(name string) string {
	if name == model.MetricNameLabel {
		return ""
	}
	return l.LabelSet.Get(name)
}

func (l withoutMetricName) Range(visit func(name, value string)) {
	l.LabelSet.Range(func(name, value string) {
		if name != model.MetricNameLabel {
			visit(name, value)
		}
	})
}

// nativeResourcesPaths counts the lookups that took each optional path, for tests of the switches that choose them.
var nativeResourcesPaths struct{ set, unsorted, memo atomic.Uint64 }

// NativeResourcesPaths returns how many native resources lookups since the process started matched a set, left their
// series unsorted, and used the memo, for tests.
func NativeResourcesPaths() (set, unsorted, memo uint64) {
	return nativeResourcesPaths.set.Load(), nativeResourcesPaths.unsorted.Load(), nativeResourcesPaths.memo.Load()
}

// NativeResourcesCapped is NativeResources that also returns how many series with resources matched, but those whose
// newest sample precedes mint, and with a positive maxSeries, fails with ErrLookupTooManySeries as soon as more than that many do, with opts' paths. A matcher
// set's query shard keeps the series of that shard, as a select's does, so that a sharded query's lookup by series
// looks up the series its shard selects.
func (e *Engine) NativeResourcesCapped(ctx context.Context, matcherSets [][]*promlabels.Matcher, mint, maxt int64, limit, maxSeries int, opts NativeResourcesOptions) ([]NativeResourcesSeries, bool, int, error) {
	if opts.ByReference && limit > 0 {
		return nil, false, 0, errLookupByReferenceLimit
	}
	compiled := make([][]compiledMatcher, 0, len(matcherSets))
	// The matcher sets without their shards, which the shadow check pairs with the compiled matchers.
	unsharded := make([][]*promlabels.Matcher, 0, len(matcherSets))
	usesSet := false
	for _, matchers := range matcherSets {
		shard, matchers, err := sharding.RemoveShardFromMatchers(matchers)
		if err != nil {
			return nil, false, 0, err
		}
		var hints *storage.SelectHints
		if shard != nil {
			hints = &storage.SelectHints{ShardIndex: shard.ShardIndex, ShardCount: shard.ShardCount}
		}
		c, err := compilePromMatchersWith(hints, matchers, opts.SetMatching)
		if err != nil {
			return nil, false, 0, err
		}
		unsharded = append(unsharded, matchers)
		for index := range c {
			usesSet = usesSet || (c[index].re != nil && c[index].re.set != nil)
		}
		compiled = append(compiled, c)
	}
	if usesSet {
		nativeResourcesPaths.set.Add(1)
	}
	type selected struct {
		labels   labels.Labels
		versions []ResourceVersion
		newest   int64
	}
	var all []selected
	// A lookup by reference, which isn't sorted, writes its answer directly, and its series' versions into slabs, each
	// series' a sub-slice capped at its length, so that nothing appended later writes over it.
	var direct []NativeResourcesSeries
	var slab []ResourceVersion
	slabbed := 0
	seen := map[uint64]struct{}{}
	var err error
	var memo lookupAttributesMemo
	var scratch []encodedVersion
	if opts.Memo {
		memo = lookupAttributesMemo{}
		nativeResourcesPaths.memo.Add(1)
	}
	// The series the engine evicted for being idle answer from their idle records while the head's emulation covers
	// them: by the record, which an eviction installs with the series' cold block, and the head's min valid time, read
	// once so that every shard's walk decides alike. They're found among the shard's cold series, in the shard's same
	// read-locked section as its series in memory, so that none leaves or comes back between the two walks.
	headMin := int64(math.MinInt64)
	if home, ht := e.home(); ht != nil {
		home.RLock()
		headMin = ht.headMin
		home.RUnlock()
	}
	idleMatchers := splitShardMatchers(compiled)
	// A series evicted twice is in two cold blocks.
	seenIdle := map[uint64]struct{}{}
	if nativeResourcesLookupHook != nil {
		nativeResourcesLookupHook()
	}
	e.perShard(phaseNativeResources, func(_ int, t *tenant, _ *chunks.DiskMapper, cold *coldState) {
		if err != nil {
			return
		}
		if err = ctx.Err(); err != nil || t.nativeResources == nil {
			return
		}
		for _, matchers := range compiled {
			t.series.matching(matchers, func(entry *seriesEntry) bool {
				if !t.nativeResources.has(&entry.series) {
					return true
				}
				// One whose newest sample precedes mint has none of its versions in force in the range: the lookup's
				// callers end a series' last version at its newest sample. Answering it would cost without answering
				// a step, as for an instant query over a series that stopped more than a lookback ago.
				newest, ok := t.nativeResources.newestOf(&entry.series)
				if !ok {
					newest = math.MinInt64
				} else if newest < mint {
					return true
				}
				if _, ok := seen[entry.series.ref]; ok {
					return true
				}
				seen[entry.series.ref] = struct{}{}
				if maxSeries > 0 && len(seen) > maxSeries {
					err = ErrLookupTooManySeries
					return false
				}
				var versions []ResourceVersion
				switch {
				case opts.ByReference:
					slab = lookupSlab(slab, slabbed)
					start := len(slab)
					slab = e.resourceVersionsByReference(t.nativeResources, &entry.series, mint, maxt, slab)
					versions = slab[start:len(slab):len(slab)]
					slabbed += len(versions)
				case memo != nil:
					versions = e.resourceVersionsMemoized(t.nativeResources, &entry.series, mint, maxt, nil, memo, &scratch)
				default:
					versions = e.resourceVersionsLocked(t.nativeResources, &entry.series, mint, maxt, nil)
				}
				if len(versions) > 0 {
					if opts.ByReference {
						s := NativeResourcesSeries{LabelsHash: entry.series.shardHash, Versions: versions, NewestSample: newest}
						if opts.HashWithoutName {
							s.LabelsHashWithoutName = labels.StableHash(withoutMetricName{entry.labels})
						}
						direct = append(direct, s)
						return true
					}
					all = append(all, selected{labels: entry.labels, versions: versions, newest: newest})
				}
				return true
			})
			if err != nil {
				return
			}
		}
		m := t.nativeResources
		if len(m.idle) == 0 || cold == nil {
			return
		}
		// Any with samples since the head's min time, as the head's emulation reads them, and since mint, as a series in
		// memory: a record's newest is its series' newest sample, and an instant query at the head's end reaches none
		// idle for the idle timeout.
		since := max(headMin, mint)
		for _, split := range idleMatchers {
			coldView(cold.blocks).matchingIndexed(e.tenantID, split.labels, since, math.MaxInt64, func(table *coldTenantIndex, index int, series *coldSeries) {
				if err != nil {
					return
				}
				hash := series.block.labelsHash(table, index)
				record, ok := m.idle[hash]
				if !ok || record.newest < since {
					return
				}
				stable := series.block.shardHash(table, index)
				if stable != record.stableHash || !inQueryShard(stable, split.shards) {
					return
				}
				if _, ok := seenIdle[hash]; ok {
					return
				}
				// One that came back is answered as the series in memory it is again.
				if t.series.hasHash(series.Get(metricNameLabel), hash) {
					return
				}
				seenIdle[hash] = struct{}{}
				if maxSeries > 0 && len(seen)+len(seenIdle) > maxSeries {
					err = ErrLookupTooManySeries
					return
				}
				var versions []ResourceVersion
				switch {
				case opts.ByReference:
					slab = lookupSlab(slab, slabbed)
					start := len(slab)
					slab = e.resourceVersionsByReferenceOfRuns(record.runs, mint, maxt, slab)
					versions = slab[start:len(slab):len(slab)]
					slabbed += len(versions)
				case memo != nil:
					versions = e.resourceVersionsMemoizedOfRuns(record.runs, mint, maxt, nil, memo, &scratch)
				default:
					versions = e.resourceVersionsOfRuns(record.runs, mint, maxt, nil)
				}
				if len(versions) == 0 {
					return
				}
				if opts.ByReference {
					s := NativeResourcesSeries{LabelsHash: stable, Versions: versions, NewestSample: record.newest}
					if opts.HashWithoutName {
						s.LabelsHashWithoutName = labels.StableHash(withoutMetricName{series.labels()})
					}
					direct = append(direct, s)
					return
				}
				// The labels are copied out of the block, which a compaction may unmap once the shard is unlocked.
				all = append(all, selected{labels: series.labels(), versions: versions, newest: record.newest})
			})
			if err != nil {
				return
			}
		}
	})
	if err != nil {
		return nil, false, len(seen) + len(seenIdle), err
	}
	if usesSet {
		e.shadowCheckSets(ctx, unsharded, compiled)
	}
	if opts.ByReference {
		// Its caller merges and matches series by their hashes, so they keep their shard order, and it takes no limit.
		return direct, false, len(seen) + len(seenIdle), nil
	}
	switch {
	case opts.Unsorted && limit <= 0:
		nativeResourcesPaths.unsorted.Add(1)
	default:
		slices.SortFunc(all, func(a, b selected) int { return labels.Compare(a.labels, b.labels) })
	}
	limited := limit > 0 && len(all) > limit
	if limited {
		all = all[:limit]
	}
	out := make([]NativeResourcesSeries, 0, len(all))
	var builder promlabels.ScratchBuilder
	for _, s := range all {
		out = append(out, NativeResourcesSeries{Labels: toPromLabels(s.labels, &builder), Versions: s.versions, NewestSample: s.newest})
	}
	return out, limited, len(seen) + len(seenIdle), nil
}

// lookupSlab returns slab while it has room for a few more versions, and otherwise a new one as large as the versions
// slabbed so far, within bounds: a small lookup takes little, and a large one at most a slab more than its versions,
// where doubling one slab allocated about as much again as the answer's versions. Earlier series' sub-slices keep the
// older slabs.
func lookupSlab(slab []ResourceVersion, slabbed int) []ResourceVersion {
	const minSlab, maxSlab, room = 16, 1024, 8
	if cap(slab)-len(slab) >= room {
		return slab
	}
	return make([]ResourceVersion, 0, min(maxSlab, max(minSlab, slabbed)))
}

// nativeResourcesLookupHook runs once a lookup by series read the head's min valid time, before it walks the shards, for
// tests.
var nativeResourcesLookupHook func()

// shardSplitMatchers is a matcher set's label matchers and its query shard matchers apart: cold series are matched by
// their labels, and put in a query shard by the hash their block keeps, as selectRaw does, rather than by hashing their
// labels again.
type shardSplitMatchers struct {
	labels, shards []compiledMatcher
}

func splitShardMatchers(sets [][]compiledMatcher) []shardSplitMatchers {
	out := make([]shardSplitMatchers, 0, len(sets))
	for _, set := range sets {
		var split shardSplitMatchers
		for _, matcher := range set {
			if matcher.kind == kindShard {
				split.shards = append(split.shards, matcher)
			} else {
				split.labels = append(split.labels, matcher)
			}
		}
		out = append(out, split)
	}
	return out
}

// resourceObservedAt records that a series' resource was first observed at timestamp.
func (e *Engine) resourceObservedAt(timestamp int64) {
	for observed := e.resourcesObservedFrom.Load(); timestamp < observed && !e.resourcesObservedFrom.CompareAndSwap(observed, timestamp); {
		observed = e.resourcesObservedFrom.Load()
	}
}

// NativeResourcesCoverageStart is when the native resources start: the later of the head's min time and the oldest
// time a series' resource was first observed at since the engine opened.
func (e *Engine) NativeResourcesCoverageStart() int64 {
	return max(e.MinTime(), e.resourcesObservedFrom.Load())
}

// ResourceStats are an engine's native resources, as its metrics report them.
type ResourceStats struct {
	// The series with a resource, and their runs: one each, and their older runs.
	Series, Runs int64
	// The dictionaries' values and their bytes, and the identities' versions.
	Identities, Descriptions, Bytes, Versions int64
	// The ranges coalesced over each limit, the values the limits refused, the runs whose start clamped to their
	// shard's base, the batches' memo lookups, and the runs and versions evicted past the cap on them.
	CoalescedIdentityChanges, CoalescedVersions, Refused, Clamped, MemoHits, MemoMisses, Evictions uint64
	// The idle records, the resources of series the engine evicted for being idle that the head's emulation still
	// covers; and the ones their series took back, and the ones that expired.
	IdleRecords                int64
	IdleTakenBack, IdleExpired uint64
}
