// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"slices"
	"sync"
	"sync/atomic"
)

// readGuard keeps what queries read in place until the queries that may have it are done: a query enters it before
// it reads and leaves it once its caller is done with what it returned, and what the store would release meanwhile
// waits for the queries that entered before. Queries enter and leave an epoch by counting themselves in it, without a
// lock: every query of a tenant took the same mutex twice, which its concurrent queries waited for each other on.
type readGuard struct {
	current atomic.Pointer[guardEpoch]
	mu      sync.Mutex
	// The epochs releases ended, oldest first, which the releases wait for the queries of.
	retired []*guardEpoch
	queue   []guardedRelease
}

// guardEpoch is the queries that entered between two releases.
type guardEpoch struct {
	active atomic.Int64
	// Set once a release ended the epoch, under the guard's lock.
	ended atomic.Bool
}

type guardedRelease struct {
	epoch   *guardEpoch
	release func()
}

// guardChunkFiles keeps the chunk files head compactions remove mapped until the queries that read them are done, so
// that queries return the chunks' data as it is in the files instead of copies.
func (s *Store) guardChunkFiles() {
	for _, shard := range s.shards {
		shard.disk.DeferUnmaps(s.reads.release)
	}
}

// enter returns the epoch the query reads in, for leave.
func (g *readGuard) enter() *guardEpoch {
	for {
		epoch := g.current.Load()
		if epoch == nil {
			g.mu.Lock()
			if g.current.Load() == nil {
				g.current.Store(&guardEpoch{})
			}
			g.mu.Unlock()
			continue
		}
		epoch.active.Add(1)
		// A release that ended the epoch before the query counted itself in it may not have waited for it: the query
		// enters the next one, and has read nothing yet.
		if g.current.Load() == epoch {
			return epoch
		}
		g.leave(epoch)
	}
}

func (g *readGuard) leave(epoch *guardEpoch) {
	if epoch.active.Add(-1) > 0 || !epoch.ended.Load() {
		return
	}
	g.mu.Lock()
	ready := g.readyLocked()
	g.mu.Unlock()
	for _, release := range ready {
		release()
	}
}

// release runs f once the queries that entered before are done, right away when there are none.
func (g *readGuard) release(f func()) {
	g.mu.Lock()
	ended := g.current.Load()
	// The queries that enter from now on can't have it.
	g.current.Store(&guardEpoch{})
	if ended != nil {
		ended.ended.Store(true)
		g.retired = append(g.retired, ended)
	}
	g.queue = append(g.queue, guardedRelease{epoch: ended, release: f})
	ready := g.readyLocked()
	g.mu.Unlock()
	for _, release := range ready {
		release()
	}
}

// readyLocked returns the releases no query that entered before is still reading for: those of the oldest epochs
// without queries.
func (g *readGuard) readyLocked() []func() {
	done := 0
	for done < len(g.retired) && g.retired[done].active.Load() == 0 {
		done++
	}
	finished := g.retired[:done]
	var ready []func()
	kept := g.queue[:0]
	for _, r := range g.queue {
		if r.epoch == nil || slices.Contains(finished, r.epoch) {
			ready = append(ready, r.release)
		} else {
			kept = append(kept, r)
		}
	}
	clear(g.queue[len(kept):])
	g.queue = kept
	g.retired = slices.Delete(g.retired, 0, done)
	return ready
}
