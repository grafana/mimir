package wgo

import (
	"context"
	"errors"
	"sync"
	"time"
)

// errBufferClosed is returned to Add callers attempting to enqueue after Close.
var errBufferClosed = errors.New("record buffer is closed")

// AgentFlushFunc produces one agent's batch of wire items — all targeting
// nodeID, at most one entry per (topic, partition) — and returns the outcome. A
// successful outcome must carry a non-nil resp; an error-only or zero
// ProduceResult counts as a failure.
type AgentFlushFunc[W routedBatch[W]] func(ctx context.Context, nodeID int32, wire []W) ProduceResult

// AgentBuffer accumulates items targeted at one Warpstream agent and flushes
// them as a single ProduceRequest on linger expiry, batch-size overflow, or
// Close. It exists because Warpstream's stateless model lets a single Produce
// request to one agent carry batches for many partitions — the natural unit of
// batching here is "items bound for this agent", independent of how many topics
// or partitions they span.
//
// The buffer is intentionally narrow: it knows nothing about routing,
// resolvers, hedging, or other agents. ClusterBuffer owns those concerns. This
// split keeps the per-agent contention surface small (one mutex per agent) and
// keeps the multi-agent fan-in logic out of the hot per-item path. Concurrent
// Adds for *different* agents never touch the same mutex.
//
// Two design choices stand out:
//
//   - Linger batches records into fewer Produce requests to reduce request
//     overhead. multiAddNoOverflowSplit keeps each group together by flushing
//     pending items before a group that would exceed the budget, and flushing
//     oversized groups immediately.
//   - Each flush runs in its own goroutine so the buffer can immediately
//     start accumulating the next batch. This means multiple Produce
//     requests to the same agent can be in flight concurrently. There is
//     no per-agent in-flight cap by design: Warpstream agents are
//     stateless, ordering between requests doesn't matter for the produce
//     contract this client exposes, and the cap that would matter (memory
//     pressure) is enforced by the caller upstream.
type AgentBuffer[W routedBatch[W]] struct {
	nodeID        int32
	kind          bufferKind
	linger        time.Duration
	batchMaxBytes int32
	flush         AgentFlushFunc[W]
	metrics       *metrics

	mu                    sync.Mutex
	nextProduceItems      []promised[W]
	nextProduceRecords    int
	nextProduceWireBytes  int64
	nextProduceFlushTimer *time.Timer
	// Incremented for each new timer so old callbacks cannot flush a later batch.
	nextProduceFlushTimerGeneration uint64
	closed                          bool

	flushWG        sync.WaitGroup
	flushCtx       context.Context
	cancelFlushCtx context.CancelFunc
}

// NewAgentBuffer returns a buffer for items destined to nodeID. kind labels its
// flush metrics. flush runs in a background goroutine when a batch is ready.
func NewAgentBuffer[W routedBatch[W]](kind bufferKind, nodeID int32, linger time.Duration, batchMaxBytes int32, flush AgentFlushFunc[W], m *metrics) *AgentBuffer[W] {
	ctx, cancel := context.WithCancel(context.Background())
	return &AgentBuffer[W]{
		nodeID:         nodeID,
		kind:           kind,
		linger:         linger,
		batchMaxBytes:  batchMaxBytes,
		flush:          flush,
		metrics:        m,
		flushCtx:       ctx,
		cancelFlushCtx: cancel,
	}
}

// Add buffers a single item for produce. Its done fires exactly once with its
// terminal outcome.
func (a *AgentBuffer[W]) Add(p promised[W]) {
	if p.item.recordCount() == 0 {
		return
	}

	// Fitting items skip splitter allocation. Oversized items reuse MultiAdd's
	// splitter for unencoded records; already-encoded items stay whole.
	if p.item.uncompressedWireBytes() > int64(a.batchMaxBytes) {
		a.MultiAdd([]promised[W]{p})
		return
	}

	a.mu.Lock()
	if a.closed {
		// Closed buffer: there is no flush to carry the outcome, so resolve the
		// item's done synchronously with errBufferClosed.
		a.mu.Unlock()
		p.done(ProduceResult{err: errBufferClosed})
		return
	}

	a.addToNextProduceLocked(p)
	a.maybeStartNextFlushTimerLocked()
	a.mu.Unlock()
}

// MultiAdd is Add for a batch of items. An overflow can flush part-way through,
// so the items may end up in different flushes; use multiAddNoOverflowSplit when
// they must share one.
func (a *AgentBuffer[W]) MultiAdd(items []promised[W]) {
	incoming := 0
	for i := range items {
		incoming += items[i].item.recordCount()
	}
	if incoming == 0 {
		return
	}

	// Split unencoded items by their standalone estimates; encoded items stay
	// whole. Admission checks those estimates before merging, so the merged
	// batch can still exceed the budget.
	chunks := make([]promised[W], 0, len(items))
	for _, p := range items {
		chunks = append(chunks, splitPromisedRoutedBatchByBatchMaxBytes(p, a.batchMaxBytes)...)
	}

	a.mu.Lock()
	if a.closed {
		// Closed buffer: there is no flush to carry the outcome, so resolve
		// every item's done synchronously with errBufferClosed.
		a.mu.Unlock()
		for _, p := range chunks {
			p.done(ProduceResult{err: errBufferClosed})
		}
		return
	}

	for i := range chunks {
		a.addToNextProduceLocked(chunks[i])
	}
	a.maybeStartNextFlushTimerLocked()
	a.mu.Unlock()
}

// multiAddNoOverflowSplit is MultiAdd that keeps items in one flush. It flushes
// pending items first when needed and oversized groups immediately.
// Input with no records is ignored; callbacks are not invoked.
func (a *AgentBuffer[W]) multiAddNoOverflowSplit(items []promised[W]) {
	var (
		records    int
		groupBytes int64
	)
	for _, p := range items {
		records += p.item.recordCount()
		groupBytes += p.item.uncompressedWireBytes()
	}
	if records == 0 {
		return
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		for _, p := range items {
			p.done(ProduceResult{err: errBufferClosed})
		}
		return
	}

	if a.nextProduceRecords > 0 && a.nextProduceWireBytes+groupBytes > int64(a.batchMaxBytes) {
		a.startFlushLocked(flushReasonSizeBudgetExceeded)
	}

	// No per-entry overflow check: it would split a group larger than the budget.
	a.nextProduceItems = append(a.nextProduceItems, items...)
	a.nextProduceRecords += records
	a.nextProduceWireBytes += groupBytes

	if groupBytes > int64(a.batchMaxBytes) {
		a.startFlushLocked(flushReasonSizeBudgetExceeded)
	} else {
		a.maybeStartNextFlushTimerLocked()
	}
	a.mu.Unlock()
}

// maybeStartNextFlushTimerLocked starts the linger flush timer when work is pending and no
// timer is already running. Caller must hold a.mu.
func (a *AgentBuffer[W]) maybeStartNextFlushTimerLocked() {
	if a.nextProduceRecords > 0 && a.nextProduceFlushTimer == nil {
		a.nextProduceFlushTimerGeneration++
		generation := a.nextProduceFlushTimerGeneration
		a.nextProduceFlushTimer = time.AfterFunc(a.linger, func() { a.timerFlush(generation) })
	}
}

// addToNextProduceLocked preserves each item's callback until flush-time
// merging. Overflow flushes pending items first; an oversized item stays
// whole. Caller must hold a.mu.
func (a *AgentBuffer[W]) addToNextProduceLocked(p promised[W]) {
	// Standalone estimates count separate batch headers and zero-based offsets.
	// Merging removes headers but re-bases offsets and timestamps, so the sum
	// is not a hard bound on the merged encoding.
	addBytes := p.item.uncompressedWireBytes()
	if a.nextProduceRecords > 0 && a.nextProduceWireBytes+addBytes > int64(a.batchMaxBytes) {
		a.startFlushLocked(flushReasonSizeBudgetExceeded)
	}
	a.nextProduceItems = append(a.nextProduceItems, p)
	a.nextProduceRecords += p.item.recordCount()
	a.nextProduceWireBytes += addBytes
}

// Close flushes the pending produce and waits for every in-flight flush to
// report. Subsequent Adds fail with errBufferClosed. Idempotent.
func (a *AgentBuffer[W]) Close() {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.closed = true
	a.startFlushLocked(flushReasonBufferClosed)
	a.mu.Unlock()

	a.flushWG.Wait()
	a.cancelFlushCtx()
}

// timerFlush is invoked by the linger timer.
func (a *AgentBuffer[W]) timerFlush(generation uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// A stopped timer's callback may still run after a new batch starts.
	if generation != a.nextProduceFlushTimerGeneration {
		return
	}
	a.startFlushLocked(flushReasonTimeBudgetExceeded)
}

// startFlushLocked dispatches the pending produce to flush in a goroutine and
// resets buffer state so the next produce can accumulate immediately. No-op
// if nothing is pending. Caller must hold a.mu.
func (a *AgentBuffer[W]) startFlushLocked(reason flushReason) {
	if a.nextProduceRecords == 0 {
		return
	}
	if a.nextProduceFlushTimer != nil {
		// Stop cannot cancel a callback already waiting for a.mu.
		// The generation check prevents it from flushing a later batch.
		a.nextProduceFlushTimer.Stop()
		a.nextProduceFlushTimer = nil
	}
	entries := a.nextProduceItems
	records, estimatedBytes := a.nextProduceRecords, a.nextProduceWireBytes
	a.nextProduceItems = nil
	a.nextProduceRecords = 0
	a.nextProduceWireBytes = 0

	// Merge same-partition items into one wire entry: the produce/hedge path
	// keys per-partition state by (topic, partition) and rejects duplicates
	// (see produceResultAccumulator). Completion still fans out to every
	// original entry's done, so the merged wire view drops done.
	wire := mergePromisedRoutedBatchByTopicPartition(entries)

	a.flushWG.Add(1)
	inFlight := a.metrics.flushesInFlightCount.Add(1)
	go func() {
		defer a.flushWG.Done()
		defer a.metrics.flushesInFlightCount.Add(-1)
		a.metrics.flushesInFlight.Observe(float64(inFlight))
		a.metrics.observeBufferFlush(a.kind, reason, estimatedBytes, records)
		res := a.flush(a.flushCtx, a.nodeID, wire)
		for _, e := range entries {
			e.done(res)
		}
	}()
}
