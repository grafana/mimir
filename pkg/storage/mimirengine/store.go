// SPDX-License-Identifier: AGPL-3.0-only

// Package mimirengine keeps the ingester's series: labels in compact shared buffers grouped by metric
// name with postings for the other labels, open chunks on the heap, completed chunks in
// memory-mapped chunk files, and series that left the emulated Go head in immutable cold blocks.
// Series are sharded by label hash so records apply to several shards in parallel, the way Go
// ingests with concurrent appenders; a series always lives in one shard, which keeps its samples
// in order.
package mimirengine

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/exemplars"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

// metadataKey identifies a metric family's metadata entry: type, help and unit.
type metadataKey struct {
	metricType int32
	help, unit string
}

type metadataEntry struct {
	metadata mimirpb.MetricMetadata
	seenMs   int64
}

type tenant struct {
	series *seriesByName
	// Snapshot metadata and the head's max time live only in shard 0.
	metadata map[string]map[metadataKey]metadataEntry

	maxTime int64
	// The oldest accepted sample, like the Go head's min time before its first compaction.
	minTime int64
	// The min time of the emulated Go head, which head compaction moves in block-range steps.
	headMin int64

	// Where the last compaction truncated the head, Prometheus's minValidTime.
	truncatedTo int64

	// Where the engine reports the series that are active, guarded by the shard's lock.
	cost CostAttribution
	// An engine's series of this shard by reference.
	byRef refIndex
	// Repeated batches can bypass the per-series location table; guarded by this shard.
	ingestLayouts *ingestLayoutCache
	// An engine's out-of-order head bounds, and the start of its oldest emulated block, in the
	// home shard.
	minOOOTime, maxOOOTime int64
	// The blocks an engine's compactions would have written, oldest first; replaced, never
	// changed, so lookups can keep reading a copy of the slice.
	blocks []emulatedBlock
	// The engine's out-of-order compactions retention still keeps the chunks of, oldest first.
	oooCompactions []outOfOrderCompaction
	// An engine's series of this shard that open appenders created, by how many of them: without samples until then,
	// the head's garbage collection, the idle eviction and retention would take them, and their appenders' samples
	// with them, like Prometheus's memSeries.pendingCommit keeps them. Changed with the shard write-locked.
	pending map[uint64]int32
	// The series of this shard open appenders have samples for, as of samplePinsAt, which removals build again only
	// once appenders took or let go of some, with the shard write-locked.
	samplePins   map[uint64]struct{}
	samplePinsAt pinsVersion
}

// pin keeps the series ref in the head until unpinned, with its shard write-locked.
func (t *tenant) pin(ref uint64) {
	if t.pending == nil {
		t.pending = map[uint64]int32{}
	}
	t.pending[ref]++
}

// unpin lets the series ref go once nothing else pins it, with its shard write-locked.
func (t *tenant) unpin(ref uint64) {
	if t.pending[ref]--; t.pending[ref] <= 0 {
		delete(t.pending, ref)
	}
}

// pinned reports whether an appender that created the series ref hasn't committed or rolled back yet, with its shard
// write-locked.
func (t *tenant) pinned(ref uint64) bool {
	return t.pending[ref] > 0
}

// pinRegistry is the appenders that have samples pending, which keep their series in the head until they commit or
// roll back. An appender lists a sample's series ref while it holds the series' shard read-locked, where a counter of
// the series shared by the appenders cost each sample a lock and a map update at Append and again at Commit: a
// removal, rare and holding the shard write-locked, reads the lists instead.
type pinRegistry struct {
	mu   sync.Mutex
	open []*engineAppender
	// Bumped as appenders join or leave, between which their lists only grow.
	version uint64
}

// pinsVersion identifies what the registry's appenders listed for a shard.
type pinsVersion struct {
	version uint64
	listed  int
}

func (r *pinRegistry) join(a *engineAppender) {
	r.mu.Lock()
	r.open = append(r.open, a)
	r.version++
	r.mu.Unlock()
}

func (r *pinRegistry) leave(a *engineAppender) {
	r.mu.Lock()
	if at := slices.Index(r.open, a); at >= 0 {
		last := len(r.open) - 1
		r.open[at], r.open[last] = r.open[last], nil
		r.open = r.open[:last]
	}
	r.version++
	r.mu.Unlock()
}

// pinnedLocked reports whether an open appender has a sample for the series ref of shard, with the shard write-locked:
// the appenders list their samples with it read-locked, so none lists one meanwhile.
func (r *pinRegistry) pinnedLocked(t *tenant, shard int, ref uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.open) == 0 {
		t.samplePins = nil
		return false
	}
	at := pinsVersion{version: r.version}
	for _, a := range r.open {
		at.listed += len(a.pinnedRefs[shard])
	}
	if t.samplePins == nil || at != t.samplePinsAt {
		// A removal asks for each of the series it would take: the set is built once for them all.
		t.samplePins = make(map[uint64]struct{}, at.listed)
		for _, a := range r.open {
			for _, pinned := range a.pinnedRefs[shard] {
				t.samplePins[pinned] = struct{}{}
			}
		}
		t.samplePinsAt = at
	}
	_, ok := t.samplePins[ref]
	return ok
}

func newTenant() *tenant {
	return &tenant{
		series:      newSeriesByName(),
		metadata:    map[string]map[metadataKey]metadataEntry{},
		maxTime:     math.MinInt64,
		minTime:     math.MaxInt64,
		headMin:     math.MinInt64,
		truncatedTo: math.MinInt64,
		minOOOTime:  math.MaxInt64,
		maxOOOTime:  math.MinInt64,
		// Series start at generation 0, so they match the trackers on the first report.
	}
}

type shardState struct {
	timedRWMutex
	tenant atomic.Pointer[tenant]
	disk   *chunks.DiskMapper
	cold   *coldState
}

// Creation is serialized by initialization or the shard write lock.
func (s *shardState) createTenant() *tenant {
	t := s.tenant.Load()
	if t == nil {
		t = newTenant()
		s.tenant.Store(t)
	}
	return t
}

// Store holds one tenant's sharded series.
type Store struct {
	logger   *slog.Logger
	tenantID string
	// The labels of the block ranges before the head the lookups without matchers needed.
	rangeLabels rangeLabelSets
	// The shards' metric names of the groups with a series in the head, merged as of their last change.
	headMetricNames atomic.Pointer[mergedHeadMetricNames]
	// The label names the last lookup without matchers found in the head, sorted.
	headLabelNames atomic.Pointer[sortedHeadNames]
	// The cold values of the lookups without matchers whose window has the head, by lookup, replaced whole under
	// coldValuesMu.
	coldValues   atomic.Pointer[map[coldValuesKey]*coldValues]
	coldValuesMu sync.Mutex
	// EngineOptions.BlockRangeMs: the TSDB head's chunk range, which its blocks, chunks and appendable window follow.
	blockRangeMs int64
	// Keeps the chunk files queries read from mapped until they are done, when guardChunkFiles set it up.
	reads readGuard
	// Bumped when a series is evicted from the head, which invalidates what the label lookups
	// cached about the series in it.
	evictEpoch atomic.Uint64
	shards     []*shardState

	exemplarsLock sync.Mutex
	exemplars     *exemplars.TenantExemplars[labels.Labels]

	// The files compactions dropped while the last head snapshot may still reference them, which the next snapshot
	// removes; only kept once DeferRemovals is called.
	removalsLock    sync.Mutex
	pendingRemovals []string

	// What retention last kept: cold blocks keep references to chunks it removed.
	retained atomic.Pointer[retained]

	// The appenders with samples pending, whose series stay in the head until they commit or roll back.
	samplePins pinRegistry
}

// newStore creates the shards and their chunk files.
func newStore(chunkDir, tenantID string, shardCount int, logger *slog.Logger) (*Store, error) {
	if chunkDir != "" {
		if err := os.RemoveAll(chunkDir); err != nil {
			return nil, fmt.Errorf("remove chunk directory %s: %w", chunkDir, err)
		}
	}
	shardCount = max(shardCount, 1)
	shards := make([]*shardState, shardCount)
	for index := range shards {
		disk, err := chunks.OpenDiskMapper(shardDir(chunkDir, index))
		if err != nil {
			return nil, err
		}
		cold, err := newColdState(coldDir(chunkDir, index), logger)
		if err != nil {
			return nil, err
		}
		shards[index] = &shardState{disk: disk, cold: cold}
	}
	return fromShards(tenantID, shards, logger), nil
}

var nextMetricStripe atomic.Uint64

func fromShards(tenantID string, shards []*shardState, logger *slog.Logger) *Store {
	// Spread different tenants' shard metrics over the counters even when they use the same shard index.
	firstStripe := nextMetricStripe.Add(uint64(len(shards))) - uint64(len(shards))
	for index, shard := range shards {
		stripe := firstStripe + uint64(index)
		shard.stripe = uint8(stripe % lockTotalStripes)
		shard.cold.metricStripe = uint8(stripe % coldCandidatesStripes)
	}
	if len(shards) > 0 {
		shards[0].createTenant()
	}

	s := &Store{
		logger:       logger,
		tenantID:     tenantID,
		shards:       shards,
		blockRangeMs: chunkRangeMs,
	}
	s.retained.Store(retainedEverything)
	s.rangeLabels.prunedBefore.Store(math.MinInt64)
	return s
}

func shardDir(directory string, shard int) string {
	if directory == "" {
		return ""
	}
	return filepath.Join(directory, fmt.Sprintf("shard-%03d", shard))
}

func coldDir(directory string, shard int) string {
	if directory == "" {
		return ""
	}
	return filepath.Join(directory, "cold", fmt.Sprintf("shard-%03d", shard))
}

// Close unmaps the chunk files and cold blocks once the queriers that may still read them are closed.
func (s *Store) Close() error {
	var (
		mu   sync.Mutex
		errs []error
	)
	for _, shard := range s.shards {
		shard.Lock()
		disk, cold := shard.disk, shard.cold
		s.reads.release(func() {
			err := errors.Join(disk.Close(), cold.close())
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		})
		shard.Unlock()
	}
	mu.Lock()
	defer mu.Unlock()
	return errors.Join(errs...)
}

func shardFor(hash uint64, shards int) int {
	return int((hash >> 32) % uint64(shards))
}

// Like head truncation, retention drops whole chunks, so a chunk that straddles the cutoff stays.
// pruneRetained is pruneSeries for an engine's series in store shard shard: what kept keeps of its chunks stay, and
// its out-of-order head, which retention leaves alone, like Prometheus's.
func pruneRetained(series *Series, hash uint64, kept *retained, shard int) bool {
	series.retainChunks(func(chunk *ChunkMeta) bool { return kept.keepsSeries(*chunk, shard, hash) })
	cutoff := kept.cutoffOf(hash)
	if series.floatHead != nil && series.floatHead.lastTimestamp() < cutoff {
		series.floatHead = nil
	}
	if series.histogram() != nil && series.histogram().Last().Timestamp < cutoff {
		series.setHistogram(nil)
	}
	return series.hasSamples()
}

// nowMs is a variable for benchmarks whose time runs faster than the clock.
var nowMs = func() int64 {
	return time.Now().UnixMilli()
}

func satAdd(a, b int64) int64 {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		if b > 0 {
			return math.MaxInt64
		}
		return math.MinInt64
	}
	return sum
}

func satSub(a, b int64) int64 {
	difference := a - b
	if (b > 0 && difference > a) || (b < 0 && difference < a) {
		if b > 0 {
			return math.MinInt64
		}
		return math.MaxInt64
	}
	return difference
}

// rangeStart saturates, since lookups ask for ranges up to the ends of int64.
func rangeStart(timestamp, rangeMs int64) int64 {
	rem := timestamp % rangeMs
	if rem < 0 {
		rem += rangeMs
	}
	return satSub(timestamp, rem)
}

func rangeEnd(timestamp, rangeMs int64) int64 {
	return satAdd(rangeStart(timestamp, rangeMs), rangeMs)
}

// Port of Prometheus computeChunkEndTime: spread the remaining range evenly over chunks of the
// observed sample rate so chunk boundaries align with block ranges.
func computeChunkEndTime(start, current, maxTime int64, ratioToFull float64) int64 {
	n := float64(maxTime-start) / (float64(current-start+1) * ratioToFull)
	if n <= 1 {
		return maxTime
	}
	return int64(float64(start) + float64(maxTime-start)/math.Floor(n))
}

// ShardByAllLabels is Mimir's `ShardByAllLabels`: 32-bit FNV-1 over the tenant ID and every label
// name and value.
func ShardByAllLabels(tenantID string, stored labels.Labels) uint32 {
	hash := uint32(2_166_136_261)
	add := func(s string) {
		for index := 0; index < len(s); index++ {
			hash *= 16_777_619
			hash ^= uint32(s[index])
		}
	}
	add(tenantID)
	it := stored.Iter()
	for name, value, ok := it.Next(); ok; name, value, ok = it.Next() {
		add(name)
		add(value)
	}
	return hash
}

// DeferRemovals keeps the chunk files and cold blocks that compactions drop on disk until the next head snapshot is
// written: the last one may reference them, and restoring it needs them.
func (s *Store) DeferRemovals() {
	for _, shard := range s.shards {
		shard.disk.DeferRemovals(s.queueRemoval)
		shard.cold.remove = s.queueRemoval
	}
}

func (s *Store) queueRemoval(path string) {
	s.removalsLock.Lock()
	s.pendingRemovals = append(s.pendingRemovals, path)
	s.removalsLock.Unlock()
}

func (s *Store) pendingRemovalCount() int {
	s.removalsLock.Lock()
	defer s.removalsLock.Unlock()
	return len(s.pendingRemovals)
}

// removePending removes the first count files queued, which a snapshot written since no longer references.
func (s *Store) removePending(count int) {
	s.removalsLock.Lock()
	paths := slices.Clone(s.pendingRemovals[:count])
	s.pendingRemovals = slices.Delete(s.pendingRemovals, 0, count)
	s.removalsLock.Unlock()
	for _, path := range paths {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.logger.Error("Failed to remove a file no snapshot references", "path", path, "err", err)
		}
	}
}

func toExemplar(e *mimirpb.Exemplar) exemplars.Exemplar {
	out := exemplars.Exemplar{Value: e.Value, TimestampMs: e.TimestampMs}
	if len(e.Labels) > 0 {
		out.Labels = make([]exemplars.Label, len(e.Labels))
		for index, label := range e.Labels {
			out.Labels[index] = exemplars.Label{Name: label.Name, Value: label.Value}
		}
	}
	return out
}

func fromExemplar(e *exemplars.Exemplar) mimirpb.Exemplar {
	out := mimirpb.Exemplar{Value: e.Value, TimestampMs: e.TimestampMs}
	if len(e.Labels) > 0 {
		out.Labels = make([]mimirpb.LabelAdapter, len(e.Labels))
		for index, label := range e.Labels {
			out.Labels[index] = mimirpb.LabelAdapter{Name: label.Name, Value: label.Value}
		}
	}
	return out
}
