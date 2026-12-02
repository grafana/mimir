// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/prometheus/common/model"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/sharding"
)

// The tests of the native resources of series the engine evicts for being idle compare an engine that evicts series
// idle for half an hour with one that doesn't, fed the same pushes: while the head's emulation covers an evicted series,
// the first's lookups by series answer what the second's do, whose series stay in memory.

const idleMinute = int64(60_000)

// idleBase is when the tests' data starts: on the hour, so that the coalescing window of an hour starts with it.
const idleBase = 10 * 60 * idleMinute

// idlePair is an engine that evicts series idle for half an hour, and one that doesn't.
type idlePair struct {
	evicting, keeping *Engine
	dir               string
	options           EngineOptions
}

func newIdlePair(t *testing.T, shards int) *idlePair {
	p := &idlePair{dir: t.TempDir(), options: EngineOptions{Shards: shards, IdleEvictionMs: 30 * idleMinute, SecondaryHashFunction: secondaryHash}}
	open := func(dir string, options EngineOptions) *Engine {
		e, err := OpenEngine(dir, "tenant", options)
		require.NoError(t, err)
		e.SetNativeResources(true)
		return e
	}
	p.evicting = open(p.dir, p.options)
	keepingOptions := p.options
	keepingOptions.IdleEvictionMs = 0
	p.keeping = open(t.TempDir(), keepingOptions)
	t.Cleanup(func() {
		_ = p.evicting.Close()
		_ = p.keeping.Close()
	})
	return p
}

// engines is both engines, the evicting one first.
func (p *idlePair) engines() []*Engine { return []*Engine{p.evicting, p.keeping} }

// push appends a sample at minute of each series to both engines, with the resource of service on host.
func (p *idlePair) push(t *testing.T, minute int64, service, host string, series ...promlabels.Labels) {
	for _, e := range p.engines() {
		pushIdle(t, e, minute, service, host, series...)
	}
}

func pushIdle(t *testing.T, e *Engine, minute int64, service, host string, series ...promlabels.Labels) []storage.SeriesRef {
	app := e.Appender(t.Context())
	refs := make([]storage.SeriesRef, 0, len(series))
	for _, l := range series {
		ref, err := app.Append(0, l, 0, idleBase+minute*idleMinute, 1, nil, nil, storage.AppendV2Options{Resource: asResourceContext(testResourceAttributes(service, host))})
		require.NoError(t, err)
		refs = append(refs, ref)
	}
	require.NoError(t, app.Commit())
	return refs
}

// compact runs both engines' compaction, which evicts the idle series of the evicting one.
func (p *idlePair) compact(t *testing.T) {
	for _, e := range p.engines() {
		require.NoError(t, e.Compact(t.Context()))
	}
}

// requireSameLookups checks that the evicting engine's lookups of matcherSets answer the keeping one's over each range.
func (p *idlePair) requireSameLookups(t *testing.T, matcherSets [][]*promlabels.Matcher, ranges ...[2]int64) {
	t.Helper()
	for _, r := range ranges {
		require.Equal(t, idleLookups(t, p.keeping, matcherSets, r[0], r[1]), idleLookups(t, p.evicting, matcherSets, r[0], r[1]), "[%d, %d]", r[0], r[1])
	}
}

var upSeries = [][]*promlabels.Matcher{{promlabels.MustNewMatcher(promlabels.MatchEqual, model.MetricNameLabel, "up")}}

// idleLookups is e's lookups by series of matcherSets over [mint, maxt], by labels, through the memo and by reference,
// each series by its labels' StableHash, which it answers once.
func idleLookups(t *testing.T, e *Engine, matcherSets [][]*promlabels.Matcher, mint, maxt int64) map[string]map[uint64]NativeResourcesSeries {
	out := map[string]map[uint64]NativeResourcesSeries{}
	for name, opts := range map[string]NativeResourcesOptions{"by labels": {}, "memo": {Memo: true}, "by reference": {ByReference: true, HashWithoutName: true}} {
		found, _, _, err := e.NativeResourcesCapped(t.Context(), matcherSets, mint, maxt, 0, 0, opts)
		require.NoError(t, err)
		bySeries := map[uint64]NativeResourcesSeries{}
		for _, s := range found {
			hash := s.LabelsHash
			if !opts.ByReference {
				hash = promlabels.StableHash(s.Labels)
			}
			_, twice := bySeries[hash]
			require.False(t, twice, "%s answered %s twice", name, s.Labels)
			bySeries[hash] = s
		}
		out[name] = bySeries
	}
	return out
}

func upOf(pod string) promlabels.Labels {
	return promlabels.FromStrings(model.MetricNameLabel, "up", "pod", pod)
}

// idleShardResources is the native resources of the shard of the series with lbls.
func idleShardResources(e *Engine, lbls promlabels.Labels) (*shardState, *tenant) {
	index := shardFor(lbls.Hash(), len(e.store.shards))
	return e.store.shards[index], e.tenant(index)
}

// An idle-evicted series' resource is looked up as the series' in memory is, by labels, through the memo and by
// reference, its older runs and versions included, while the head's emulation covers it.
func TestNativeResourcesCapped_IdleEvictedSeries(t *testing.T) {
	p := newIdlePair(t, 4)
	gone, live := upOf("gone"), upOf("live")
	for minute := range int64(11) {
		// An identity change at minute 5, and a description change at minute 8, give the series' resource an older run
		// and its identity two versions.
		service, host := "api", "node-1"
		if minute >= 5 {
			service = "api-v2"
		}
		if minute >= 8 {
			host = "node-2"
		}
		p.push(t, minute, service, host, gone)
	}
	for minute := range int64(61) {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	require.Equal(t, p.keeping.NumSeries()-1, p.evicting.NumSeries(), "the series that stopped at minute 10 was evicted")
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords)
	p.requireSameLookups(t, upSeries,
		[2]int64{math.MinInt64, math.MaxInt64},
		[2]int64{idleBase + 3*idleMinute, idleBase + 6*idleMinute},
		[2]int64{idleBase + 9*idleMinute, idleBase + 60*idleMinute})
}

// A series isn't answered over a range that starts after its newest sample, by labels, through the memo or by
// reference, nor counted against the lookup's cap, whether idle-evicted or in memory: the lookup's callers end its
// last version at its newest, so none of its versions is in force there, as for an instant query over a series that
// stopped more than a lookback ago.
func TestNativeResourcesCapped_SeriesBeforeTheRange(t *testing.T) {
	p := newIdlePair(t, 4)
	gone, live := upOf("gone"), upOf("live")
	for minute := range int64(11) {
		p.push(t, minute, "api", "node-1", gone)
	}
	for minute := range int64(61) {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords, "the series that stopped at minute 10 was evicted")
	newest := idleBase + 10*idleMinute
	end := idleBase + 60*idleMinute

	// From its newest sample on, it's answered, and counted.
	p.requireSameLookups(t, upSeries, [2]int64{newest, end})
	for name, bySeries := range idleLookups(t, p.keeping, upSeries, newest, end) {
		require.Contains(t, bySeries, promlabels.StableHash(gone), name)
	}
	for _, e := range p.engines() {
		_, _, _, err := e.NativeResourcesCapped(t.Context(), upSeries, newest, end, 0, 1, NativeResourcesOptions{})
		require.ErrorIs(t, err, ErrLookupTooManySeries)
	}

	// From just after, only the other is.
	p.requireSameLookups(t, upSeries, [2]int64{newest + 1, end})
	for name, bySeries := range idleLookups(t, p.keeping, upSeries, newest+1, end) {
		require.NotContains(t, bySeries, promlabels.StableHash(gone), name)
		require.Contains(t, bySeries, promlabels.StableHash(live), name)
	}
	for _, e := range p.engines() {
		_, _, visited, err := e.NativeResourcesCapped(t.Context(), upSeries, newest+1, end, 0, 1, NativeResourcesOptions{})
		require.NoError(t, err)
		require.Equal(t, 1, visited)
	}
}

// A series that takes samples again takes its resource back from its idle record: its versions go on, a coalesced
// current run included, whose window's end the record kept; once evicted again, it's in two cold blocks and answered
// once; and while it hasn't a sample of its own, as when its append is rolled back, it carries the record's newest.
func TestEngine_IdleEvictedSeriesTakeTheirResourceBack(t *testing.T) {
	p := newIdlePair(t, 4)
	for _, e := range p.engines() {
		// The third identity in the hour is past the limit, so the run from minute 4 is a coalesced one.
		e.SetResourceLimits(ResourceLimits{WindowMs: 60 * idleMinute, MaxIdentityChangesPerSeries: 1})
	}
	gone, live := upOf("gone"), upOf("live")
	for minute := range int64(11) {
		service := "api-a"
		switch {
		case minute >= 4:
			service = "api-c"
		case minute >= 2:
			service = "api-b"
		}
		p.push(t, minute, service, "node-1", gone)
	}
	for minute := range int64(51) {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords)

	// Back after the coalescing window ended at minute 60: its latest identity goes on as a run from there.
	for minute := int64(70); minute <= 75; minute++ {
		p.push(t, minute, "api-c", "node-1", gone)
	}
	stats := p.evicting.ResourceStats()
	require.Equal(t, int64(0), stats.IdleRecords)
	require.Equal(t, uint64(1), stats.IdleTakenBack)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64}, [2]int64{idleBase + 50*idleMinute, idleBase + 80*idleMinute})

	// Idle again: evicted a second time, into a second cold block.
	for minute := int64(51); minute <= 110; minute++ {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})

	// An append rolled back creates the series without a sample: it takes the record back, and answers with the newest
	// sample it carries.
	for _, e := range p.engines() {
		app := e.Appender(t.Context())
		_, err := app.Append(0, gone, 0, idleBase+115*idleMinute, 1, nil, nil, storage.AppendV2Options{Resource: asResourceContext(testResourceAttributes("api-c", "node-1"))})
		require.NoError(t, err)
		require.NoError(t, app.Rollback())
	}
	require.Equal(t, uint64(2), p.evicting.ResourceStats().IdleTakenBack)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})

	// Once the series' own newest sample passes the carried one, the head's collection forgets it.
	p.push(t, 116, "api-c", "node-1", gone)
	for _, e := range p.engines() {
		require.NoError(t, e.CompactHead(idleBase-2*60*idleMinute, idleBase))
	}
	shard, tenant := idleShardResources(p.evicting, gone)
	shard.RLock()
	carried := len(tenant.nativeResources.carried)
	shard.RUnlock()
	require.Zero(t, carried)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})
}

// When a series of an idle eviction's freeze takes a sample while the shard is unlocked, the freeze discards its block
// and its series stay in memory marked evicted, to leave with the head's collection: they keep their resources then,
// while their idle block is visible.
func TestEngine_IdleEvictedSeriesKeepTheirResourceThroughADiscardedFreeze(t *testing.T) {
	// One shard, so that both idle series are in the freeze the hook interrupts.
	p := newIdlePair(t, 1)
	goneA, goneB, live := upOf("gone-a"), upOf("gone-b"), upOf("live")
	for minute := range int64(11) {
		p.push(t, minute, "api", "node-1", goneA, goneB)
	}
	for minute := range int64(51) {
		p.push(t, minute, "live", "node-1", live)
	}
	var once sync.Once
	withFreezeUnlockedHook(t, func() {
		once.Do(func() { p.push(t, 11, "api", "node-1", goneA) })
	})
	require.NoError(t, p.evicting.Compact(t.Context()))
	require.Equal(t, p.keeping.NumSeries(), p.evicting.NumSeries(), "the freeze was discarded")
	require.Zero(t, p.evicting.ResourceStats().IdleRecords)

	// A truncation of the head past its first sample runs its collection, which takes the series marked evicted.
	for _, e := range p.engines() {
		require.NoError(t, e.CompactHead(idleBase-2*60*idleMinute, idleBase))
	}
	require.Equal(t, p.keeping.NumSeries()-2, p.evicting.NumSeries())
	require.Equal(t, int64(2), p.evicting.ResourceStats().IdleRecords)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})
}

// An idle record expires once the head's min time passes its series' newest sample, as the head's collection drops the
// series, whichever truncation moves it, and gives up its identity, which goes once nothing else has it.
func TestEngine_IdleRecordsExpireWithTheHead(t *testing.T) {
	for name, truncate := range map[string]func(t *testing.T, e *Engine){
		// The ingester's forced and early compactions truncate the head to a time of their choosing.
		"CompactHead": func(t *testing.T, e *Engine) {
			require.NoError(t, e.CompactHead(idleBase-2*60*idleMinute, idleBase+20*idleMinute))
		},
		// A compaction truncates the head's oldest block range once the head spans more than one and a half.
		"Compact": func(t *testing.T, e *Engine) {
			for minute := int64(51); minute <= 4*60; minute++ {
				pushIdle(t, e, minute, "live", "node-1", upOf("live"))
			}
			require.NoError(t, e.Compact(t.Context()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newIdlePair(t, 4)
			e := p.evicting
			for minute := range int64(51) {
				pushIdle(t, e, minute, "live", "node-1", upOf("live"))
			}
			identities := e.ResourceStats().Identities
			for minute := range int64(11) {
				pushIdle(t, e, minute, "gone", "node-1", upOf("gone"))
			}
			require.Equal(t, identities+1, e.ResourceStats().Identities)
			require.NoError(t, e.Compact(t.Context()))
			require.Equal(t, int64(1), e.ResourceStats().IdleRecords)

			truncate(t, e)
			stats := e.ResourceStats()
			require.Zero(t, stats.IdleRecords)
			require.Equal(t, uint64(1), stats.IdleExpired)
			require.Equal(t, identities, stats.Identities, "the expired record's identity went")
			found, _, _, err := e.NativeResourcesCapped(t.Context(), [][]*promlabels.Matcher{{promlabels.MustNewMatcher(promlabels.MatchEqual, "pod", "gone")}}, math.MinInt64, math.MaxInt64, 0, 0, NativeResourcesOptions{})
			require.NoError(t, err)
			require.Empty(t, found)
		})
	}
}

// A series compacted early as selected releases its resource, as Prometheus's head drops it, even one that was evicted
// for being idle and came back, whose old idle block still holds it.
func TestEngine_SelectedSeriesReleaseTheirResourceDespiteAnOldIdleBlock(t *testing.T) {
	p := newIdlePair(t, 4)
	e := p.evicting
	gone := upOf("gone")
	for minute := range int64(11) {
		pushIdle(t, e, minute, "gone", "node-1", gone)
	}
	for minute := range int64(51) {
		pushIdle(t, e, minute, "live", "node-1", upOf("live"))
	}
	require.NoError(t, e.Compact(t.Context()))
	refs := pushIdle(t, e, 55, "gone", "node-1", gone)
	require.Equal(t, uint64(1), e.ResourceStats().IdleTakenBack)

	require.NoError(t, e.CompactSelectedSeries(refs))
	stats := e.ResourceStats()
	require.Zero(t, stats.IdleRecords)
	require.Equal(t, int64(1), stats.Series, "only the live series has a resource")
	found, _, _, err := e.NativeResourcesCapped(t.Context(), [][]*promlabels.Matcher{{promlabels.MustNewMatcher(promlabels.MatchEqual, "pod", "gone")}}, math.MinInt64, math.MaxInt64, 0, 0, NativeResourcesOptions{})
	require.NoError(t, err)
	require.Empty(t, found)
}

// A sharded lookup puts idle-evicted series in its query shards as it does series in memory, and the cap counts each
// once, though a series evicted twice is in two cold blocks; an eviction between a lookup's start and its walk of the
// shards is answered.
func TestNativeResourcesCapped_IdleEvictedSeriesShardedCappedAndRacing(t *testing.T) {
	p := newIdlePair(t, 4)
	var gone []promlabels.Labels
	for n := range 30 {
		gone = append(gone, upOf(fmt.Sprintf("gone-%d", n)))
	}
	live := upOf("live")
	for minute := range int64(11) {
		p.push(t, minute, "api", "node-1", gone...)
	}
	for minute := range int64(51) {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	// Back for a minute, and idle again: in two cold blocks.
	p.push(t, 52, "api", "node-1", gone[:10]...)
	for minute := int64(51); minute <= 90; minute++ {
		p.push(t, minute, "live", "node-1", live)
	}
	p.compact(t)
	require.Equal(t, int64(30), p.evicting.ResourceStats().IdleRecords)

	const shards = 3
	for shard := range uint64(shards) {
		shardMatcher := sharding.ShardSelector{ShardIndex: shard, ShardCount: shards}.Matcher()
		p.requireSameLookups(t, [][]*promlabels.Matcher{slices.Concat(upSeries[0], []*promlabels.Matcher{shardMatcher})}, [2]int64{math.MinInt64, math.MaxInt64})
	}

	_, _, visited, err := p.evicting.NativeResourcesCapped(t.Context(), upSeries, math.MinInt64, math.MaxInt64, 0, 31, NativeResourcesOptions{})
	require.NoError(t, err)
	require.Equal(t, 31, visited)
	_, _, _, err = p.evicting.NativeResourcesCapped(t.Context(), upSeries, math.MinInt64, math.MaxInt64, 0, 30, NativeResourcesOptions{})
	require.ErrorIs(t, err, ErrLookupTooManySeries)

	// A series that goes idle in the meantime: its eviction runs once the lookup read the head's min time.
	late := upOf("late")
	p.push(t, 91, "late", "node-1", late)
	for minute := int64(91); minute <= 130; minute++ {
		p.push(t, minute, "live", "node-1", live)
	}
	require.NoError(t, p.keeping.Compact(t.Context()))
	var once sync.Once
	nativeResourcesLookupHook = func() {
		once.Do(func() { require.NoError(t, p.evicting.Compact(t.Context())) })
	}
	t.Cleanup(func() { nativeResourcesLookupHook = nil })
	lateOnly := [][]*promlabels.Matcher{{promlabels.MustNewMatcher(promlabels.MatchEqual, "pod", "late")}}
	evicted := idleLookups(t, p.evicting, lateOnly, math.MinInt64, math.MaxInt64)
	nativeResourcesLookupHook = nil
	require.Equal(t, idleLookups(t, p.keeping, lateOnly, math.MinInt64, math.MaxInt64), evicted)
	require.Len(t, evicted["by labels"], 1)
}

// A rebase of the shard's run starts clamps an idle record's current run as it does a series', so that the series that
// takes it back starts at the base rather than wrapping below it. A rebase comes about once every 25 days, so this one
// is forced, over a series whose run started more than the base's margin before the rebase's min time, and whose newest
// sample is after it.
func TestEngine_TrimResourcesClampsIdleRecordsOnRebase(t *testing.T) {
	p := newIdlePair(t, 4)
	e := p.evicting
	gone := upOf("gone")
	// Interleaved, as the head takes no sample more than half a block range behind its newest.
	for minute := range int64(111) {
		if minute <= 70 {
			pushIdle(t, e, minute, "gone", "node-1", gone)
		}
		pushIdle(t, e, minute, "live", "node-1", upOf("live"))
	}
	require.NoError(t, e.Compact(t.Context()))
	require.Equal(t, int64(1), e.ResourceStats().IdleRecords)

	shard, tenant := idleShardResources(e, gone)
	shard.Lock()
	m := tenant.nativeResources
	minTime := idleBase + 65*idleMinute
	e.trimResourcesLocked(tenant, minTime, m.base+metadataRebaseAfter)
	base := m.base
	var record *idleRecord
	for _, r := range m.idle {
		record = r
	}
	shard.Unlock()
	require.Equal(t, minTime-metadataBaseMargin(e.oooWindow.Load()), base)
	require.Equal(t, base, record.runs[len(record.runs)-1].from)

	pushIdle(t, e, 115, "gone", "node-1", gone)
	versions := resourceVersionsOf(t, e, gone)
	require.NotEmpty(t, versions)
	require.Equal(t, base, versions[0].EffectiveFrom)
}

// The idle records survive a restart, in the engine state the head snapshot keeps. The shard's base, which the restore
// sets from the series in memory, is lowered below the records' current runs, so that a series taking its record back
// after the restart starts where it did.
func TestEngine_IdleRecordsSurviveARestart(t *testing.T) {
	p := newIdlePair(t, 4)
	gone, live := upOf("gone"), upOf("live")
	for minute := range int64(11) {
		p.push(t, minute, "gone", "node-1", gone)
	}
	// The live series' current run starts at minute 80, so the restored base, an hour before it, is after the record's.
	for minute := range int64(91) {
		service := "live"
		if minute >= 80 {
			service = "live-v2"
		}
		p.push(t, minute, service, "node-1", live)
	}
	p.compact(t)
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords)

	require.NoError(t, p.evicting.Close())
	restarted, err := OpenEngine(p.dir, "tenant", p.options)
	require.NoError(t, err)
	restarted.SetNativeResources(true)
	p.evicting = restarted
	require.Equal(t, int64(1), p.evicting.ResourceStats().IdleRecords)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})

	p.push(t, 95, "gone", "node-1", gone)
	require.Equal(t, uint64(1), p.evicting.ResourceStats().IdleTakenBack)
	p.requireSameLookups(t, upSeries, [2]int64{math.MinInt64, math.MaxInt64})
}

// The restore of an engine state's idle records never fails the open: a section that doesn't decode, or records whose
// identities the restored dictionaries lack, are dropped with the rest of the state restored; and an engine state
// without the section, as an older engine writes it, restores as before.
func TestEngine_RestoreStateDropsIdleRecordsItCannotTrust(t *testing.T) {
	p := newIdlePair(t, 4)
	source := p.evicting
	for minute := range int64(11) {
		pushIdle(t, source, minute, "gone", "node-1", upOf("gone"))
	}
	for minute := range int64(51) {
		pushIdle(t, source, minute, "live", "node-1", upOf("live"))
	}
	require.NoError(t, source.Compact(t.Context()))
	require.Equal(t, int64(1), source.ResourceStats().IdleRecords)
	state := source.encodeState()
	at := bytes.LastIndex(state, []byte(idleRecordsMagic))
	require.Positive(t, at)
	section := state[at : len(state)-4]
	prefix := state[:at]
	withChecksum := func(body []byte) []byte {
		body = bytes.Clone(body)
		return binary.LittleEndian.AppendUint32(body, crc32.ChecksumIEEE(body))
	}
	home, sourceHome := source.home()
	home.RLock()
	blocks := len(sourceHome.blocks)
	home.RUnlock()

	// Each restores into an engine of its own, whose dictionaries are empty: the source's records refer to identities
	// they lack.
	for name, restored := range map[string][]byte{
		"an older engine's state, without the section":   withChecksum(prefix),
		"a truncated section":                            withChecksum(append(bytes.Clone(prefix), section[:len(section)-3]...)),
		"records whose identities the dictionaries lack": state,
	} {
		t.Run(name, func(t *testing.T) {
			e, err := OpenEngine(t.TempDir(), "tenant", p.options)
			require.NoError(t, err)
			t.Cleanup(func() { _ = e.Close() })
			require.NoError(t, e.restoreState(restored))
			require.Zero(t, e.ResourceStats().IdleRecords)
			home, restored := e.home()
			home.RLock()
			defer home.RUnlock()
			require.Len(t, restored.blocks, blocks, "the rest of the state is restored")
		})
	}
}

// A record of the engine state whose series is in the restored head is dropped, and the series' own runs win: the
// series took the record back while the snapshot wrote its series, after the records were encoded.
func TestEngine_AttachIdleRecordsDropsTheRecordsOfSeriesInMemory(t *testing.T) {
	p := newIdlePair(t, 4)
	e := p.evicting
	gone := upOf("gone")
	for minute := range int64(11) {
		pushIdle(t, e, minute, "gone", "node-1", gone)
	}
	for minute := range int64(51) {
		pushIdle(t, e, minute, "live", "node-1", upOf("live"))
	}
	require.NoError(t, e.Compact(t.Context()))
	shard, tenant := idleShardResources(e, gone)
	shard.RLock()
	var records []shardIdleRecord
	for hash, record := range tenant.nativeResources.idle {
		records = append(records, shardIdleRecord{hash: hash, record: idleRecord{runs: slices.Clone(record.runs), newest: record.newest, stableHash: record.stableHash}})
	}
	shard.RUnlock()
	versions := resourceVersionsOf(t, e, gone)
	pushIdle(t, e, 55, "gone", "node-1", gone)
	require.Zero(t, e.ResourceStats().IdleRecords, "the series took its record back")

	byShard := make([][]shardIdleRecord, len(e.store.shards))
	byShard[shardFor(gone.Hash(), len(e.store.shards))] = records
	e.attachIdleRecords(byShard)
	require.Zero(t, e.ResourceStats().IdleRecords)
	require.Equal(t, versions, resourceVersionsOf(t, e, gone))
}
