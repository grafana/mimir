// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"errors"
	"sync"

	list "github.com/bahlo/generic-list-go"
)

var (
	ErrCollectQueueClosed  = errors.New("collect side of queue is closed")
	ErrCollectQueueDrained = errors.New("collect queue is closed and drained")
)

// CollectQueue is an unbounded FIFO queue.
// Enqueue does not block.
// Dequeue blocks until an item arrives or the queue is closed.
type CollectQueue[T any] struct {
	mu        sync.Mutex
	notEmpty  sync.Cond // Linked to mu in the constructor.
	queueList list.List[T]
	closed    bool
}

func NewCollectQueue[T any]() *CollectQueue[T] {
	cq := &CollectQueue[T]{}
	cq.notEmpty.L = &cq.mu
	return cq
}

func (cq *CollectQueue[T]) Enqueue(v T) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cq.closed {
		panic("pushed primary response frame to closed collector; this is a bug")
	}
	cq.queueList.PushBack(v)
	cq.notEmpty.Signal()
}

// Dequeue returns the front item in the FIFO queue.
// If the queue is empty but not closed,
// it blocks until an item arrives, without holding the mutex.
// It returns ErrCollectQueueDrained when the queue is closed and empty.
func (cq *CollectQueue[T]) Dequeue() (T, error) {
	cq.mu.Lock()
	defer cq.mu.Unlock()

	for cq.queueList.Len() == 0 && !cq.closed {
		// Wait releases mu and suspends Dequeue until a Signal or Broadcast.
		// It takes mu again before it returns.
		// Avoids spinning the CPU checking queueList length until an item arrives.
		cq.notEmpty.Wait()
	}

	front := cq.queueList.Front()
	if front == nil {
		var zero T
		return zero, ErrCollectQueueDrained
	}
	cq.queueList.Remove(front)
	return front.Value, nil
}

func (cq *CollectQueue[T]) Close() {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	cq.closed = true
	cq.notEmpty.Broadcast()
}
