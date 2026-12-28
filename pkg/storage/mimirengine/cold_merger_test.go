// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// mergeColdBlocks merges each shard's cold blocks as a round of the queue does, without pauses, with the compaction lock
// held.
func (e *Engine) mergeColdBlocks() {
	kept := e.store.retained.Load()
	for index, shard := range e.store.shards {
		// The blocks reads still had when they were dropped.
		shard.Lock()
		shard.as(phaseColdMerge)
		shard.cold.closeRetired()
		shard.Unlock()
		for range coldMergesPerCompaction {
			if _, merged := e.mergeColdShard(index, kept); !merged {
				break
			}
		}
	}
}

// burstWaitMerges waits for the merges compactions queued.
func burstWaitMerges() { coldMerges.waitIdle() }

// burstUnpaced runs the merges without pauses until the function it returns is called.
func burstUnpaced() func() {
	duty := coldMergeDuty
	coldMergeDuty = 1
	return func() { coldMergeDuty = duty }
}

func mergesRun() int {
	coldMerges.mu.Lock()
	defer coldMerges.mu.Unlock()
	return coldMerges.merges
}

// waitIdleWithin fails the test if the merges queued are not done in time.
func waitIdleWithin(t *testing.T, d time.Duration) {
	done := make(chan struct{})
	go func() {
		coldMerges.waitIdle()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("the cold merges are still running after %v", d)
	}
}

// Compactions merge a shard's cold blocks down to its target in the background, and the blocks answer every query as
// they did.
func TestCompactionsMergeColdBlocksInTheBackground(t *testing.T) {
	defer func(duty float64) { coldMergeDuty = duty }(coldMergeDuty)
	coldMergeDuty = 0.5
	engine := manyColdBlocks(t, 6000, 12, 16)
	_, before := coldBlocks(engine)
	require.Greater(t, before, coldTargetBlocks)
	want := readEverything(t, engine)
	merges := mergesRun()
	for range 10 {
		require.NoError(t, engine.Compact(context.Background()))
		waitIdleWithin(t, time.Minute)
	}
	require.Greater(t, mergesRun(), merges)
	low, high := coldBlocks(engine)
	require.LessOrEqual(t, high, coldTargetBlocks)
	require.Positive(t, low)
	require.Equal(t, want, readEverything(t, engine))
	dir := engine.dir
	require.NoError(t, engine.Close())
	reopened, err := OpenEngine(dir, "tenant", EngineOptions{Shards: 16, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, want, readEverything(t, reopened))
}

// The merges pause between each other, and closing the engine ends a pause.
func TestColdMergesPauseUntilTheEngineCloses(t *testing.T) {
	defer func(duty float64) { coldMergeDuty = duty }(coldMergeDuty)
	// A pause far longer than the test.
	coldMergeDuty = 1e-9
	engine := manyColdBlocks(t, 6000, 12, 16)
	merges := mergesRun()
	require.NoError(t, engine.Compact(context.Background()))
	require.Eventually(t, func() bool { return mergesRun() == merges+1 }, 30*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, merges+1, mergesRun())
	require.NoError(t, engine.Close())
	waitIdleWithin(t, 10*time.Second)
	require.Equal(t, merges+1, mergesRun())
}

// The merges of a compaction that are not done by the next one run without pauses, so they keep up with the
// compactions.
func TestColdMergesThatFallBehindRunWithoutPauses(t *testing.T) {
	defer func(duty float64) { coldMergeDuty = duty }(coldMergeDuty)
	coldMergeDuty = 1e-9
	engine := manyColdBlocks(t, 6000, 12, 16)
	merges := mergesRun()
	require.NoError(t, engine.Compact(context.Background()))
	require.Eventually(t, func() bool { return mergesRun() > merges }, 30*time.Second, time.Millisecond)
	require.NoError(t, engine.Compact(context.Background()))
	waitIdleWithin(t, time.Minute)
	// The pause after the first would have outlasted the test.
	require.Greater(t, mergesRun()-merges, 1)
}

// Compactions, checkpoints and reads go on while the merges they queued run, and a restore of the last checkpoint has
// the blocks as the merges left them.
func TestColdMergesRunWithCompactionsAndCheckpoints(t *testing.T) {
	defer func(duty float64) { coldMergeDuty = duty }(coldMergeDuty)
	coldMergeDuty = 0.5
	defer func(small int) { coldSmallSeries = small }(coldSmallSeries)
	coldSmallSeries = 0
	engine := manyColdBlocks(t, 6000, 15, 8)
	want := readEverything(t, engine)
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, work := range []func() error{
		func() error { return engine.Compact(ctx) },
		func() error { return engine.Checkpoint(ctx, []byte("offsets"), 0) },
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := work(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for range 20 {
		require.Equal(t, want, readEverything(t, engine))
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	for range 10 {
		require.NoError(t, engine.Compact(ctx))
		waitIdleWithin(t, time.Minute)
	}
	_, high := coldBlocks(engine)
	require.LessOrEqual(t, high, coldTargetBlocks)
	require.Equal(t, want, readEverything(t, engine))
	require.NoError(t, engine.Checkpoint(ctx, []byte("offsets"), 0))
	dir := engine.dir
	require.NoError(t, engine.Close())
	reopened, err := OpenEngine(dir, "tenant", EngineOptions{Shards: 8, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, want, readEverything(t, reopened))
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
