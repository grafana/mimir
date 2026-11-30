// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"sync"
)

// ResponseFramePair holds the frames that the collector pairs.
// An empty frame is a valid frame; flags remove ambiguity between nil and empty Frames.
// A side has a frame only if its flag is true.
type ResponseFramePair struct {
	primary      Frame
	hasPrimary   bool
	secondary    Frame
	hasSecondary bool
}

// CollectResult holds the reason why each side of the collector closed.
// A nil error means that the side ended without an error, or that the side is still open.
type CollectResult struct {
	PrimaryErr   error
	SecondaryErr error
}

type ResponseCollector struct {
	recvPrimary       *CollectQueue[Frame]
	recvSecondary     *CollectQueue[Frame]
	internalPrimary   chan Frame
	internalSecondary chan Frame
	pairs             *CollectQueue[ResponseFramePair]

	mu              sync.Mutex // Guard race between closing and pushing frames.
	primaryClosed   bool
	secondaryClosed bool
	result          CollectResult
}

func NewResponseCollector() *ResponseCollector {
	return &ResponseCollector{
		recvPrimary:       NewCollectQueue[Frame](),
		recvSecondary:     NewCollectQueue[Frame](),
		internalPrimary:   make(chan Frame, 1),
		internalSecondary: make(chan Frame, 1),
		pairs:             NewCollectQueue[ResponseFramePair](),
	}
}

// PushPrimary enqueues a frame from the primary backend for collection.
func (rc *ResponseCollector) PushPrimary(frame Frame) {
	rc.recvPrimary.Enqueue(frame)
}

// PushSecondary enqueues a frame from the secondary backend for collection.
func (rc *ResponseCollector) PushSecondary(frame Frame) {
	rc.recvSecondary.Enqueue(frame)
}

// ClosePrimary signals to the collector that all primary side frames have been pushed.
// The `error` argument may be used to provide a reason for the close.
// Call with a nil `error` if the primary call ended without an error.
// Collector keeps running to pair frames from the secondary side if it is behind.
func (rc *ResponseCollector) ClosePrimary(err error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.primaryClosed {
		return
	}
	rc.primaryClosed = true
	rc.result.PrimaryErr = err
	rc.recvPrimary.Close()
}

// CloseSecondary signals to the collector that all secondary side frames have been pushed.
// The `error` argument may be used to provide a reason for the close.
// Call with a nil `error` if the secondary call ended without an error.
// Collector keeps running to pair frames from the primary side if it is behind.
func (rc *ResponseCollector) CloseSecondary(err error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.secondaryClosed {
		return
	}
	rc.secondaryClosed = true
	rc.result.SecondaryErr = err
	rc.recvSecondary.Close()
}

// Result returns the reason why each side closed.
// Call it after AwaitResponseFramePair returns false. At that time both sides are closed.
func (rc *ResponseCollector) Result() CollectResult {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.result
}

// AwaitResponseFramePair blocks until a pair is available.
// It returns false after RunCollect has sent every pair and finished.
func (rc *ResponseCollector) AwaitResponseFramePair() (ResponseFramePair, bool) {
	pair, err := rc.pairs.Dequeue()
	return pair, err == nil
}

// RunCollect loops to collect pushed primary and secondary frames.
// It pairs primary and secondary frames in order and pushes them into the internal `pairs` queue.
// It runs until both primary and secondary sides are closed
// and the pushed frames are paired into the internal queue,
// or until the context completes, is canceled, or times out.
//
// If one side still has unpaired frames after the other side is closed and drained,
// the frames are pushed into the `pairs` queue with a flag to indicate the other side is not present.
func (rc *ResponseCollector) RunCollect(ctx context.Context) {
	// Launch goroutines to read from the recv queues and push to the internal chans.
	// Each goroutine closes its internal chan after its queue is closed and empty.
	go runRcv(rc.recvPrimary, rc.internalPrimary)
	go runRcv(rc.recvSecondary, rc.internalSecondary)

	closeCollect := context.AfterFunc(ctx, func() {
		rc.pairs.Close() // Signal to collection queue that we are done pushing pairs.
		cause := context.Cause(ctx)
		rc.ClosePrimary(cause)
		rc.CloseSecondary(cause)
	})
	defer closeCollect()

	// Start by binding the loop channel variables to the ResponseCollector channels;
	// the loop channel variables will be set to nil once the collector channels are closed.
	primaryCh, secondaryCh := rc.internalPrimary, rc.internalSecondary
	var hasPrimary, hasSecondary bool
	var primaryFrame, secondaryFrame Frame
	for primaryCh != nil || secondaryCh != nil {
		// Bind new channel vars for this loop iteration's control flow.
		readPrimary, readSecondary := primaryCh, secondaryCh

		if hasPrimary { // Already have primary frame, awaiting a paired secondary.
			// Avoiding reading next primary frame; nil channel does not yield in a select.
			readPrimary = nil
		}
		if hasSecondary { // Vice versa.
			readSecondary = nil
		}

		select {
		case primaryFrame, hasPrimary = <-readPrimary:
			if !hasPrimary {
				primaryCh = nil // Channel is closed & drained.
			}
		case secondaryFrame, hasSecondary = <-readSecondary:
			if !hasSecondary {
				secondaryCh = nil // Channel is closed & drained.
			}
		}

		var pair ResponseFramePair
		switch {
		case hasPrimary && hasSecondary: // Happy case; paired frames
			pair = ResponseFramePair{
				primary: primaryFrame, hasPrimary: true,
				secondary: secondaryFrame, hasSecondary: true,
			}
		case hasPrimary && secondaryCh == nil:
			// The secondary side is closed & drained, the primary frame will not receive a pair.
			pair = ResponseFramePair{primary: primaryFrame, hasPrimary: true}
		case hasSecondary && primaryCh == nil:
			// Vice versa.
			pair = ResponseFramePair{secondary: secondaryFrame, hasSecondary: true}
		default:
			continue
		}
		primaryFrame, secondaryFrame = nil, nil
		hasPrimary, hasSecondary = false, false
		rc.pairs.Enqueue(pair)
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
