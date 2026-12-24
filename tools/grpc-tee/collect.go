// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"sync"

	"google.golang.org/grpc/metadata"
)

// ResponseFramePair holds the frames that the collector pairs.
// An empty frame is a valid frame; flags differentiate nil/not present and empty Frames.
// A side has a frame only if its flag is true.
type ResponseFramePair struct {
	preferred    Frame
	hasPreferred bool
	secondary    Frame
	hasSecondary bool
}

type ResponseCollector struct {
	preferredHeader *valuePipe[metadata.MD]
	secondaryHeader *valuePipe[metadata.MD]

	recvPreferredFrame *CollectQueue[Frame]
	recvSecondaryFrame *CollectQueue[Frame]
	internalPreferred  chan Frame
	internalSecondary  chan Frame
	framePairs         *CollectQueue[ResponseFramePair]

	preferredTrailer *valuePipe[metadata.MD]
	secondaryTrailer *valuePipe[metadata.MD]

	// Guard race between closing and setting metadata or pushing frames.
	mu              sync.Mutex
	preferredClosed bool
	secondaryClosed bool

	preferredErr *valuePipe[error]
	secondaryErr *valuePipe[error]
}

func NewResponseCollector() *ResponseCollector {
	return &ResponseCollector{
		preferredHeader:    newValuePipe[metadata.MD](),
		secondaryHeader:    newValuePipe[metadata.MD](),
		preferredTrailer:   newValuePipe[metadata.MD](),
		secondaryTrailer:   newValuePipe[metadata.MD](),
		preferredErr:       newValuePipe[error](),
		secondaryErr:       newValuePipe[error](),
		recvPreferredFrame: NewCollectQueue[Frame](),
		recvSecondaryFrame: NewCollectQueue[Frame](),
		internalPreferred:  make(chan Frame, 1),
		internalSecondary:  make(chan Frame, 1),
		framePairs:         NewCollectQueue[ResponseFramePair](),
	}
}

// SetPreferredHeader delivers the headers of the preferred side.
// It does nothing if the headers are already set or the side is closed.
func (rc *ResponseCollector) SetPreferredHeader(md metadata.MD) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.preferredHeader.set(md)
}

// SetSecondaryHeader delivers the headers of the secondary side.
// It does nothing if the headers are already set or the side is closed.
func (rc *ResponseCollector) SetSecondaryHeader(md metadata.MD) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.secondaryHeader.set(md)
}

// PushPreferredFrame enqueues a frame from the preferred backend for collection.
func (rc *ResponseCollector) PushPreferredFrame(frame Frame) {
	rc.recvPreferredFrame.Enqueue(frame)
}

// PushSecondaryFrame enqueues a frame from the secondary backend for collection.
func (rc *ResponseCollector) PushSecondaryFrame(frame Frame) {
	rc.recvSecondaryFrame.Enqueue(frame)
}

// SetPreferredTrailer delivers the trailers of the preferred side.
// Call it before ClosePreferred. It does nothing if the trailers are already set or the side is closed.
func (rc *ResponseCollector) SetPreferredTrailer(md metadata.MD) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.preferredTrailer.set(md)
}

// SetSecondaryTrailer delivers the trailers of the secondary side.
// Call it before CloseSecondary. It does nothing if the trailers are already set or the side is closed.
func (rc *ResponseCollector) SetSecondaryTrailer(md metadata.MD) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.secondaryTrailer.set(md)
}

// ClosePreferred signals to the collector that all preferred call frames have been pushed.
// The err argument may be used to provide a reason for the close.
// Pass a nil err if the preferred call ended without an error.
// Collector keeps running to pair frames from the secondary side if it is behind.
func (rc *ResponseCollector) ClosePreferred(err error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.preferredClosed {
		return
	}
	rc.preferredClosed = true
	rc.preferredHeader.close()
	rc.preferredTrailer.close()
	rc.preferredErr.set(err)
	rc.recvPreferredFrame.Close()
}

// CloseSecondary signals to the collector that all secondary call frames have been pushed.
// The err argument may be used to provide a reason for the close.
// Pass a nil err if the secondary call ended without an error.
// Collector keeps running to pair frames from the preferred side if it is behind.
func (rc *ResponseCollector) CloseSecondary(err error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.secondaryClosed {
		return
	}
	rc.secondaryClosed = true
	rc.secondaryHeader.close()
	rc.secondaryTrailer.close()
	rc.secondaryErr.set(err)
	rc.recvSecondaryFrame.Close()
}

// AwaitHeaders blocks until each side has set its headers or closed without headers.
// A call that closed without headers returns nil.
func (rc *ResponseCollector) AwaitHeaders() (preferred, secondary metadata.MD) {
	return rc.preferredHeader.await(), rc.secondaryHeader.await()
}

// AwaitResponseFramePair blocks until a pair is available.
// Returns ok flag as false if all pairs are drained and collection is closed.
func (rc *ResponseCollector) AwaitResponseFramePair() (pair ResponseFramePair, ok bool) {
	pair, err := rc.framePairs.Dequeue()
	return pair, err == nil
}

// AwaitTrailers blocks until each side has set its trailers or closed without trailers.
// A call that closed without trailers returns nil.
func (rc *ResponseCollector) AwaitTrailers() (preferred, secondary metadata.MD) {
	return rc.preferredTrailer.await(), rc.secondaryTrailer.await()
}

// AwaitErrors blocks until both calls are closed.
// It returns the error that each call passed to its close method.
func (rc *ResponseCollector) AwaitErrors() (preferred, secondary error) {
	return rc.preferredErr.await(), rc.secondaryErr.await()
}

// RunCollect loops to collect pushed preferred and secondary frames.
// It pairs preferred and secondary frames in order and pushes them into the internal `pairs` queue.
// It runs until both preferred and secondary sides are closed
// and the pushed frames are paired into the internal queue.
//
// If one call still has unpaired frames after the other call is closed and drained,
// the frames are pushed into the `pairs` queue with a flag to indicate the other side is not present.
func (rc *ResponseCollector) RunCollect() {
	defer rc.framePairs.Close() // Signal to collection queue that we are done pushing pairs.

	// Launch goroutines to read from the recv queues and push to the internal chans.
	// Each goroutine closes its internal chan after its queue is closed and empty.
	go runRcv(rc.recvPreferredFrame, rc.internalPreferred)
	go runRcv(rc.recvSecondaryFrame, rc.internalSecondary)

	// Start by binding the loop channel variables to the ResponseCollector channels;
	// the loop channel variables will be set to nil once the collector channels are closed.
	preferredCh, secondaryCh := rc.internalPreferred, rc.internalSecondary
	var hasPreferred, hasSecondary bool
	var preferredFrame, secondaryFrame Frame
	for preferredCh != nil || secondaryCh != nil {
		// Bind new channel vars for this loop iteration's control flow.
		readPreferred, readSecondary := preferredCh, secondaryCh

		if hasPreferred { // Already have preferred frame, awaiting a paired secondary.
			// Avoiding reading next preferred frame; nil channel does not yield in a select.
			readPreferred = nil
		}
		if hasSecondary { // Vice versa.
			readSecondary = nil
		}

		select {
		case preferredFrame, hasPreferred = <-readPreferred:
			if !hasPreferred {
				preferredCh = nil // Channel is closed & drained.
			}
		case secondaryFrame, hasSecondary = <-readSecondary:
			if !hasSecondary {
				secondaryCh = nil // Channel is closed & drained.
			}
		}

		var pair ResponseFramePair
		switch {
		case hasPreferred && hasSecondary: // Happy case; paired frames
			pair = ResponseFramePair{
				preferred: preferredFrame, hasPreferred: true,
				secondary: secondaryFrame, hasSecondary: true,
			}
		case hasPreferred && secondaryCh == nil:
			// The secondary side is closed & drained, the primary frame will not receive a pair.
			pair = ResponseFramePair{preferred: preferredFrame, hasPreferred: true}
		case hasSecondary && preferredCh == nil:
			// Vice versa.
			pair = ResponseFramePair{secondary: secondaryFrame, hasSecondary: true}
		default:
			continue
		}
		preferredFrame, secondaryFrame = nil, nil
		hasPreferred, hasSecondary = false, false
		rc.framePairs.Enqueue(pair)
	}
}

// runRcv transfers frames from an unbounded recv queue to a corresponding internal chan with length 1.
// It runs until the recv queue is closed and drained.
// Dequeue on the recv queue blocks while the queue is empty and not closed.
func runRcv(in *CollectQueue[Frame], out chan<- Frame) {
	defer close(out)
	for {
		// The only possible error is ErrCollectQueueDrained.
		frame, err := in.Dequeue()
		if err != nil {
			return
		}
		out <- frame
	}
}

// valuePipe makes a single value awaitable by a reader
// until the writer writes the value or closes without a value.
// This simplifies the pattern of a ResponseCollector
type valuePipe[T any] struct {
	ch chan T
	// done flag prevents double-close of the channel;
	// true after the value has been set or after a close without a set
	done bool
}

func newValuePipe[T any]() *valuePipe[T] {
	return &valuePipe[T]{ch: make(chan T, 1)}
}

// await blocks until the value is set or the channel is closed without value.
// The zero value of T is returned in the case of a close without a set value.
func (v *valuePipe[T]) await() T {
	return <-v.ch
}

// set writes the value to the channel and closes.
// No-op if value already set.
func (v *valuePipe[T]) set(val T) {
	if v.done {
		return
	}
	v.done = true
	v.ch <- val
	close(v.ch)
}

// close closes the channel.
// Allows double-close without error; no-op if channel is already closed.
func (v *valuePipe[T]) close() {
	if v.done {
		return
	}
	v.done = true
	close(v.ch)
}
