// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// checkpointRoundOf checkpoints the engines one after another, as the ingester's round does.
func checkpointRoundOf(ctx context.Context, engines []*Engine, checkpoint []byte, pacer *SnapshotPacer) error {
	for _, e := range engines {
		if err := pacer.Wait(ctx); err != nil {
			return err
		}
		if err := e.CheckpointPaced(ctx, checkpoint, pacer); err != nil {
			return err
		}
	}
	return nil
}

// A shard with less than a batch of series pauses too, after each batch and each shard's files: a tenant with fewer
// series than a batch per shard never paused, and a round of them ran without a pause.
func TestSnapshotPacerCountsEveryBatch(t *testing.T) {
	e := openCheckpointedEngine(t, t.TempDir(), 0)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	appendSeries(t, e, 10, 1000)
	pauses := 0
	pacer := NewSnapshotPacer(0, 0, 10)
	require.NoError(t, e.store.writeSnapshot(snapshotPlan{checkpoint: []byte{}, pace: func(series int) error {
		pauses++
		return pacer.pause(t.Context(), series, false, nil)
	}}))
	require.Equal(t, 2*2, pauses, "a batch and the files of each of the 2 shards")
	require.Equal(t, uint64(10), pacer.written)
}

// A round waits between tenants for the series it wrote to be their share of the window.
func TestSnapshotRoundSpreadsOverItsWindow(t *testing.T) {
	engines := make([]*Engine, 4)
	for index := range engines {
		engines[index] = openCheckpointedEngine(t, t.TempDir(), 0)
		appendSeries(t, engines[index], 100, 1000)
	}
	t.Cleanup(func() {
		for _, e := range engines {
			require.NoError(t, e.Close())
		}
	})
	const window = 400 * time.Millisecond
	started := time.Now()
	require.NoError(t, checkpointRoundOf(t.Context(), engines, []byte("offsets"), NewSnapshotPacer(0, window, 400)))
	require.GreaterOrEqual(t, time.Since(started), window*3/4, "the last tenant starts after three quarters of the window")
}

// countdownContext is canceled at the n-th time its error is asked for: the pacer asks at each pause, which is where a
// shutdown stops a round.
type countdownContext struct {
	context.Context
	n atomic.Int64
}

func (c *countdownContext) Err() error {
	if c.n.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// A round stopped at any of its pauses, then a crash, restores each tenant from its last checkpoint: the new one for
// the tenants the round got through, the previous one for the others, and each whole.
func TestSnapshotRoundStoppedAnywhereRestoresEveryTenant(t *testing.T) {
	const tenants = 2
	// A tenant pauses after the 2 batches and the files of each of its 2 shards, and the round before each tenant.
	const pauses = tenants * (1 + 2*3)
	for _, window := range []time.Duration{0, 50 * time.Millisecond} {
		for stopAt := range pauses + 1 {
			t.Run(fmt.Sprintf("window=%s/%d", window, stopAt), func(t *testing.T) {
				testRoundStoppedAt(t, stopAt, pauses, window)
			})
		}
	}
}

func testRoundStoppedAt(t *testing.T, stopAt, pauses int, window time.Duration) {
	const tenants = 2
	dirs := make([]string, tenants)
	engines := make([]*Engine, tenants)
	for index := range engines {
		dirs[index] = t.TempDir()
		engines[index] = openCheckpointedEngine(t, dirs[index], 0)
		appendSeries(t, engines[index], checkpointSeries, 1000)
		require.NoError(t, engines[index].Checkpoint(t.Context(), []byte("first"), 0))
		appendSeries(t, engines[index], checkpointSeries, 2000)
	}
	ctx := &countdownContext{Context: t.Context()}
	ctx.n.Store(int64(stopAt))
	err := checkpointRoundOf(ctx, engines, []byte("second"), NewSnapshotPacer(0, window, tenants*checkpointSeries))
	if stopAt < pauses {
		require.ErrorIs(t, err, context.Canceled)
	} else {
		require.NoError(t, err)
	}

	previous := false
	for index, dir := range dirs {
		crashed := openCheckpointedEngine(t, dir, 0)
		t.Cleanup(func() { _ = engines[index].Close(); _ = crashed.Close() })
		require.True(t, crashed.Restored())
		series, times := sampleTimes(t, crashed, "m")
		require.Equal(t, checkpointSeries, series)
		switch string(crashed.RestoredCheckpoint()) {
		case "second":
			require.False(t, previous, "tenant %d has the new checkpoint after one without it", index)
			require.Len(t, times, 2*checkpointSeries)
		case "first":
			previous = true
			require.Len(t, times, checkpointSeries)
		default:
			t.Fatalf("tenant %d restored checkpoint %q", index, crashed.RestoredCheckpoint())
		}
	}
	require.Equal(t, stopAt < pauses, previous, "only a round that finished checkpoints every tenant")
}

// Writers are reused from one snapshot to the next: each writes the names of its own labels.
func TestSnapshotsOfTenantsOneAfterAnotherRestore(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir()}
	engines := make([]*Engine, len(dirs))
	for index, dir := range dirs {
		engines[index] = openCheckpointedEngine(t, dir, 0)
		appendSeries(t, engines[index], 10, 1000)
	}
	for round := range 2 {
		for _, e := range engines {
			require.NoError(t, e.Checkpoint(t.Context(), fmt.Append(nil, round), 0))
		}
	}
	for index, dir := range dirs {
		crashed := openCheckpointedEngine(t, dir, 0)
		t.Cleanup(func() { _ = engines[index].Close(); _ = crashed.Close() })
		require.Equal(t, []byte("1"), crashed.RestoredCheckpoint())
		series, times := sampleTimes(t, crashed, "m")
		require.Equal(t, 10, series)
		require.Len(t, times, 10)
	}
}

// spreadSnapshot starts a snapshot of an engine of 2 shards that spreads over window, and returns what it returns.
func spreadSnapshot(t *testing.T, e *Engine, checkpoint string, window time.Duration) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- e.CheckpointPaced(t.Context(), []byte(checkpoint), NewSnapshotPacer(0, window, e.NumSeries()))
	}()
	require.Eventually(t, e.snapshotting.Load, 5*time.Second, time.Millisecond)
	return done
}

// A snapshot spread over minutes holds the compaction lock: a compaction with no head compaction due waits for the
// next one instead of for the snapshot, and one that can't wait has the snapshot finish at its duty, which leaves it
// whole.
func TestSpreadSnapshotDefersAndYieldsToCompactions(t *testing.T) {
	dir := t.TempDir()
	e := openCheckpointedEngine(t, dir, 0)
	appendSeries(t, e, checkpointSeries, 1000)
	require.NoError(t, e.Checkpoint(t.Context(), []byte("first"), 0))
	appendSeries(t, e, checkpointSeries, 2000)

	done := spreadSnapshot(t, e, "second", time.Hour)
	started := time.Now()
	require.NoError(t, e.Compact(t.Context()))
	require.Less(t, time.Since(started), time.Second, "a compaction with nothing due doesn't wait")
	require.True(t, e.snapshotting.Load(), "the snapshot goes on")

	require.NoError(t, e.CompactOOOHead(t.Context()))
	require.Less(t, time.Since(started), 10*time.Second, "a compaction that can't wait has the snapshot finish")
	require.NoError(t, <-done)

	crashed := openCheckpointedEngine(t, dir, 0)
	t.Cleanup(func() { _ = e.Close(); _ = crashed.Close() })
	require.Equal(t, []byte("second"), crashed.RestoredCheckpoint())
	_, times := sampleTimes(t, crashed, "m")
	require.Len(t, times, 2*checkpointSeries)
}

// The upkeep a compaction leaves to a spread snapshot runs as the snapshot ends: compactions and snapshot rounds
// share an interval, so a big tenant's snapshot can be running at every compaction, and its idle series stayed until a
// head compaction was due.
func TestSpreadSnapshotRunsTheUpkeepItDeferred(t *testing.T) {
	e, err := OpenEngine(t.TempDir(), "user", EngineOptions{Shards: 2, TimelyCompaction: true, Checkpoints: true, IdleEvictionMs: 60_000})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	appendSeries(t, e, checkpointSeries, 1000)
	app := e.Appender(t.Context())
	_, err = app.Append(0, promlabels.FromStrings("__name__", "active"), 0, 121_000, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.False(t, e.compactable())

	done := spreadSnapshot(t, e, "offsets", time.Hour)
	require.NoError(t, e.Compact(t.Context()))
	require.Equal(t, uint64(checkpointSeries+1), e.NumSeries(), "the snapshot still holds the lock")

	require.NoError(t, e.CompactOOOHead(t.Context()))
	require.NoError(t, <-done)
	require.Equal(t, uint64(1), e.NumSeries(), "the idle series were evicted when the snapshot ended")
}

// A head compaction that is due doesn't wait for a spread snapshot either: it has it finish at its duty.
func TestSpreadSnapshotYieldsToADueHeadCompaction(t *testing.T) {
	e := openCheckpointedEngine(t, t.TempDir(), 0)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	appendSeries(t, e, checkpointSeries, 0)
	appendSeries(t, e, checkpointSeries, 3*chunkRangeMs)
	require.True(t, e.compactable())

	done := spreadSnapshot(t, e, "offsets", time.Hour)
	started := time.Now()
	require.NoError(t, e.Compact(t.Context()))
	require.Less(t, time.Since(started), 10*time.Second)
	require.NoError(t, <-done)
	require.False(t, e.compactable(), "the head was compacted")
}

// Closing an engine stops its spread snapshot at its next pause, and writes its own.
func TestCloseStopsASpreadSnapshot(t *testing.T) {
	dir := t.TempDir()
	e := openCheckpointedEngine(t, dir, 0)
	appendSeries(t, e, checkpointSeries, 1000)
	done := spreadSnapshot(t, e, "offsets", time.Hour)
	started := time.Now()
	require.NoError(t, e.Close())
	require.Less(t, time.Since(started), 10*time.Second)
	require.ErrorIs(t, <-done, errEngineClosed)

	reopened := openCheckpointedEngine(t, dir, 0)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.True(t, reopened.Restored())
	require.Nil(t, reopened.RestoredCheckpoint(), "the close's snapshot, not the stopped one")
	_, times := sampleTimes(t, reopened, "m")
	require.Len(t, times, checkpointSeries)
}
