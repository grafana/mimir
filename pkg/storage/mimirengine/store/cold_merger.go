// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
)

// coldMergeDuty is the share of the time the background merges run while they keep up. Every ingester compacts all of
// its tenants at once, and merging their cold blocks right then took seconds of CPU and as many of garbage collection,
// in a spike every compaction: paced, the same merges spread over minutes of the compaction interval.
var coldMergeDuty = 0.05

// coldMerges merges the cold blocks of the engines whose compactions found blocks to merge, one merge at a time over
// all of them, as Mimir compacts its tenants one at a time: paced per engine, the merges of all of an ingester's tenants
// would run at once.
var coldMerges = coldMergeQueue{wake: make(chan struct{}, 1)}

// coldMergeQueue is the engines with cold blocks to merge, in the order their compactions asked. Its goroutine runs
// while there are any, so an idle process has none.
type coldMergeQueue struct {
	mu      sync.Mutex
	engines []*Engine
	running bool
	// Woken when an engine is closed, so a pause doesn't hold on to it, or falls behind.
	wake chan struct{}
	// How many merges ran, for tests.
	merges int
	// Signalled when the queue runs empty, for tests.
	idle *sync.Cond
}

// coldMergeState is an engine's place in the queue, guarded by its lock.
type coldMergeState struct {
	queued bool
	// Whether a compaction asked again while the engine was queued, for another round after the one under way.
	again bool
	// Whether the merges fall behind the compactions that ask for them: they then run without pauses, which is how often
	// they ran before they were paced, so a shard's blocks never grow without bound.
	behind bool
}

// scheduleColdMerges queues the engine's merges if a shard has blocks to merge, with the compaction lock held. The
// retired blocks no read holds any longer are closed now: that needs no merge.
func (e *Engine) scheduleColdMerges() {
	kept := e.store.retained.Load()
	pending := false
	for _, shard := range e.store.shards {
		shard.Lock()
		shard.as(phaseColdMerge)
		shard.cold.closeRetired()
		_, _, ok := shard.cold.pickMerge(kept.cutoff)
		shard.Unlock()
		pending = pending || ok
	}
	if pending {
		coldMerges.add(e)
	}
}

func (q *coldMergeQueue) add(e *Engine) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e.coldMerge.queued {
		e.coldMerge.again = true
		e.coldMerge.behind = true
		q.wakeUp()
		return
	}
	e.coldMerge.queued = true
	q.engines = append(q.engines, e)
	if !q.running {
		q.running = true
		go q.run()
	}
}

// remove takes a closing engine out of the queue, and wakes a pause that may be for it.
func (q *coldMergeQueue) remove(e *Engine) {
	q.mu.Lock()
	if e.coldMerge.queued {
		q.engines = slices.DeleteFunc(q.engines, func(queued *Engine) bool { return queued == e })
		e.coldMerge = coldMergeState{}
	}
	q.mu.Unlock()
	q.wakeUp()
}

// wakeUp ends a pause early if what it is for has changed.
func (q *coldMergeQueue) wakeUp() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *coldMergeQueue) run() {
	for {
		q.mu.Lock()
		if len(q.engines) == 0 {
			q.running = false
			if q.idle != nil {
				q.idle.Broadcast()
			}
			q.mu.Unlock()
			return
		}
		e := q.engines[0]
		q.mu.Unlock()
		q.round(e)
		q.mu.Lock()
		// Close may have taken it out meanwhile.
		if len(q.engines) > 0 && q.engines[0] == e {
			q.engines = q.engines[1:]
			if e.coldMerge.again {
				e.coldMerge.again = false
				q.engines = append(q.engines, e)
			} else {
				e.coldMerge = coldMergeState{}
			}
		}
		q.mu.Unlock()
	}
}

// round is what a compaction merged before the merges were paced: up to coldMergesPerCompaction merges a shard. The
// compaction lock is held for each merge only, so a compaction waits for one merge at most.
func (q *coldMergeQueue) round(e *Engine) {
	for index := range e.store.shards {
		for range coldMergesPerCompaction {
			// A spread snapshot holds the lock for minutes, which would stall every tenant's merges behind this one: the
			// engine's merges wait for the next compaction to schedule them again, unless they fell behind.
			if !e.lockCompaction(func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return !e.coldMerge.behind
			}) {
				return
			}
			if e.closed.Load() {
				e.compactionLock.Unlock()
				return
			}
			took, merged := e.mergeColdShard(index, e.store.retained.Load())
			e.compactionLock.Unlock()
			if !merged {
				break
			}
			q.mu.Lock()
			q.merges++
			behind := e.coldMerge.behind
			q.mu.Unlock()
			if !behind && !q.pause(e, time.Duration(float64(took)*(1-coldMergeDuty)/coldMergeDuty)) {
				return
			}
		}
	}
}

// pause waits for d, or until e falls behind, or returns false once e is closed.
func (q *coldMergeQueue) pause(e *Engine, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return true
		case <-q.wake:
			if e.closed.Load() {
				return false
			}
			q.mu.Lock()
			behind := e.coldMerge.behind
			q.mu.Unlock()
			if behind {
				return true
			}
		}
	}
}

// waitIdle waits until no engine has merges queued, for tests and benchmarks.
func (q *coldMergeQueue) waitIdle() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.idle == nil {
		q.idle = sync.NewCond(&q.mu)
	}
	for q.running {
		q.idle.Wait()
	}
}

// mergeColdShard merges the blocks pickMerge picks of a shard, with the compaction lock held: every change of the
// blocks holds it, so the blocks a merge reads with the shard unlocked stay as they are. The shard is locked to pick
// the blocks and to put the merged one in their place only. It returns how long the merge took, and false if there
// was nothing to merge or the merge failed.
func (e *Engine) mergeColdShard(index int, kept *retained) (time.Duration, bool) {
	shard := e.store.shards[index]
	shard.Lock()
	shard.as(phaseColdMerge)
	from, to, ok := shard.cold.pickMerge(kept.cutoff)
	var run []*coldBlock
	var id uint64
	if ok {
		run = slices.Clone(shard.cold.blocks[from:to])
		id = shard.cold.nextID
		shard.cold.nextID++
	}
	directory := shard.cold.directory
	shard.Unlock()
	if !ok {
		return 0, false
	}
	started := time.Now()
	block, err := buildMergedBlock(directory, id, run, kept, index)
	if err != nil {
		assert.Unreachable("MimirEngine failed to merge cold blocks", map[string]any{"tenant": e.tenantID, "error": err.Error()})
		fmt.Fprintf(os.Stderr, "phase=cold_block_merge_error tenant=%s error=%v\n", e.tenantID, err)
		return time.Since(started), false
	}
	shard.Lock()
	shard.as(phaseColdMerge)
	shard.cold.replace(from, to, block)
	blocks := len(shard.cold.blocks)
	shard.Unlock()
	took := time.Since(started)
	assert.Reachable("MimirEngine merged cold blocks", map[string]any{"tenant": e.tenantID, "merged": len(run)})
	fmt.Fprintf(os.Stderr, "phase=cold_blocks_merged tenant=%s merged=%d blocks=%d duration_ms=%d\n", e.tenantID, len(run), blocks, took.Milliseconds())
	return took, true
}
