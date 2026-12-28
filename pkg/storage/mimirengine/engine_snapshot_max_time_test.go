// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"os"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// A checkpoint writes the head's max time after the series of the shard that keeps it, while appends go on: a
// replay of the records after the checkpoint must still accept the samples the head accepted the first time, whose
// series were written before them, whatever samples came after them and raised the max time before it was written.
func TestEngineCheckpointReplayAcceptsWhatTheHeadAcceptedWhileItWasWritten(t *testing.T) {
	const minute = int64(60_000)
	base := 10 * 60 * minute
	options := EngineOptions{Shards: 1, Checkpoints: true}
	dir := t.TempDir()
	e, err := OpenEngine(dir, "user", options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.Close() })
	late := promlabels.FromStrings("__name__", "metric", "series", "late")
	current := promlabels.FromStrings("__name__", "metric", "series", "current")
	appendOne := func(e *Engine, lset promlabels.Labels, ts int64) error {
		app := e.Appender(context.Background())
		if _, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{}); err != nil {
			require.NoError(t, app.Rollback())
			return err
		}
		return app.Commit()
	}
	require.NoError(t, appendOne(e, current, base))
	// A series whose samples arrive almost the hour the head accepts in order behind the newest.
	require.NoError(t, appendOne(e, late, base-57*minute))

	// The records after the checkpoint's offset: the late series' next sample, then a newer one.
	replayed := []struct {
		lset promlabels.Labels
		ts   int64
	}{{late, base - 55*minute}, {current, base + 10*minute}}
	appended := false
	e.compactionLock.Lock()
	err = e.store.writeSnapshot(snapshotPlan{checkpoint: []byte(`{}`), engineState: e.encodeState(), pace: func(int) error {
		// After the shard's series, before its head times.
		if !appended {
			appended = true
			for _, r := range replayed {
				require.NoError(t, appendOne(e, r.lset, r.ts), "the head accepts it the first time")
			}
		}
		return nil
	}})
	e.compactionLock.Unlock()
	require.NoError(t, err)
	require.True(t, appended)

	// The ingester crashes, and restarts from the checkpoint.
	crashDir := t.TempDir()
	require.NoError(t, os.CopyFS(crashDir, os.DirFS(dir)))
	restored, err := OpenEngine(crashDir, "user", options)
	require.NoError(t, err)
	t.Cleanup(func() { _ = restored.Close() })
	require.NotNil(t, restored.RestoredCheckpoint())
	require.Equal(t, map[int64][]string{base - 57*minute: {"1"}}, valuesByTimestamp(t, restored, late), "the checkpoint was written before the late series' sample")
	for _, r := range replayed {
		require.NoError(t, appendOne(restored, r.lset, r.ts), "the replay of the sample at %d", r.ts)
	}
}
