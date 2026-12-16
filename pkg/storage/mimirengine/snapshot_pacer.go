// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"time"
)

// SnapshotPacer paces a round of head snapshots, one engine after another. Each snapshot waits after each batch of
// series and each shard for its work, without its waits for fsyncs, to be at most duty of the time it takes, and for
// the series the round wrote to be at most their share of window since it started: a tenant with fewer series than a
// batch per shard, or a round of many small tenants, would otherwise run without a pause, a large tenant's snapshot
// would be one burst of a duty of a core, and a round would run in the same minute on every ingester that started
// together.
//
// A snapshot holds its engine's compaction lock, so it only spreads over the window while no compaction is due: one
// that is makes the snapshot finish at its duty, as it did before it spread.
type SnapshotPacer struct {
	duty   float64
	window time.Duration
	total  uint64
	// When the round started, and how many series it wrote since.
	started time.Time
	written uint64
	// When the work the next pause makes up for started.
	since time.Time
}

// NewSnapshotPacer paces a round of snapshots of series series in all, which spreads over window. A duty of 0 or 1
// and a window of 0 write them as fast as they can.
func NewSnapshotPacer(duty float64, window time.Duration, series uint64) *SnapshotPacer {
	now := time.Now()
	return &SnapshotPacer{duty: duty, window: window, total: series, started: now, since: now}
}

// Wait waits before the round's next snapshot, which must not hold any engine's compaction lock: for the duty of the
// work since the last pause, like the last snapshot's fsyncs, then for the round's schedule.
func (p *SnapshotPacer) Wait(ctx context.Context) error {
	if p == nil {
		return ctx.Err()
	}
	return p.sleepUntilWoken(ctx, max(p.dutyPause(), p.scheduled()), nil)
}

// pause is the wait between a snapshot's batches, after it wrote series more: for its duty, and when spread, for the
// round's schedule. A wake ends it, as a compaction that waits for the snapshot does.
func (p *SnapshotPacer) pause(ctx context.Context, series int, spread bool, wake <-chan struct{}) error {
	if p == nil {
		return ctx.Err()
	}
	p.written += uint64(series)
	pause := p.dutyPause()
	if spread {
		pause = max(pause, p.scheduled())
	}
	return p.sleepUntilWoken(ctx, pause, wake)
}

// scheduled is how long until the round's schedule has the series written so far.
func (p *SnapshotPacer) scheduled() time.Duration {
	if p.window <= 0 || p.total == 0 {
		return 0
	}
	progress := min(float64(p.written)/float64(p.total), 1)
	return time.Until(p.started.Add(time.Duration(progress * float64(p.window))))
}

// resume starts timing the work from now, as when a snapshot got its engine's compaction lock: waiting for it is no
// work.
func (p *SnapshotPacer) resume() {
	if p != nil {
		p.since = time.Now()
	}
}

// waited takes the time a snapshot waited for the disk out of the work the next pause makes up for.
func (p *SnapshotPacer) waited(waited time.Duration) {
	if p == nil {
		return
	}
	if now := time.Now(); p.since.Add(waited).After(now) {
		p.since = now
	} else {
		p.since = p.since.Add(waited)
	}
}

func (p *SnapshotPacer) dutyPause() time.Duration {
	if p.duty <= 0 || p.duty >= 1 {
		return 0
	}
	return time.Duration(float64(time.Since(p.since)) * (1 - p.duty) / p.duty)
}

// minPause is the shortest pause the pacer sleeps for: the work of small shards adds up to the next pause instead of
// each sleeping for a millisecond or so, whose timers and wakeups cost more CPU than the snapshot's work did.
const minPause = 20 * time.Millisecond

func (p *SnapshotPacer) sleepUntilWoken(ctx context.Context, pause time.Duration, wake <-chan struct{}) error {
	if pause < minPause {
		return ctx.Err()
	}
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	case <-wake:
	}
	p.since = time.Now()
	return ctx.Err()
}
