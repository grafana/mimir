// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

type SecondaryCall struct {
	teeCfg         TeeConfig
	stream         grpc.ClientStream
	streamCancel   context.CancelCauseFunc
	reqFrameBuffer chan *Frame
	resCollector   *ResponseCollector
	l              log.Logger

	// cancelCause is the first error that CancelStream got.
	cancelMu    sync.Mutex
	cancelCause error
}

func NewSecondaryCall(
	stream grpc.ClientStream,
	cancel context.CancelCauseFunc,
	resCollector *ResponseCollector,
	teeCfg TeeConfig,
	logger log.Logger,
) *SecondaryCall {
	return &SecondaryCall{
		stream:         stream,
		streamCancel:   cancel,
		reqFrameBuffer: make(chan *Frame, teeCfg.SecondaryRequestBufferSize),
		resCollector:   resCollector,
		l:              logger,
	}
}

// PushReqFrame enqueues a request frame to send to the secondary backend.
// Caller is responsible for copying frame before push if necessary to prevent concurrent access.
func (sc *SecondaryCall) PushReqFrame(frame *Frame) error {
	if sc.stream.Context().Err() != nil {
		// Stream/Context errors will bubble up from the Run funcs
		return nil
	}
	select {
	case sc.reqFrameBuffer <- frame:
	default:
		level.Warn(sc.l).Log("msg", "the secondary request buffer is full, canceling the secondary call")
		return SecondaryReqBufferFullErr{queueCap: cap(sc.reqFrameBuffer)}
	}
	return nil
}

// Run only returns errors from gRPC send/recv errors on the actual call.
func (sc *SecondaryCall) Run() error {
	// Not using a WithContext for now;
	// Context propagation and cancellation is limited to this struct's stream context.
	errGrp := errgroup.Group{}
	errGrp.Go(sc.RunSend)
	errGrp.Go(sc.RunRecv)
	return errGrp.Wait()
}

func (sc *SecondaryCall) RunSend() error {
	ctx := sc.stream.Context()

	for {
		select {
		case <-ctx.Done():
			// The secondary gRPC call is done:
			// successful completion, canceled, or deadline exceeded.
			// Only the stream's SendMsg or RecvMsg will have the full error value if one exists;
			// exit cleanly and let any error bubble up from the RecvMsg call in RunRecv.
			level.Debug(sc.l).Log(
				"msg", "the secondary request stream is done",
				"cause", context.Cause(ctx),
			)
			return nil
		case reqFrame, ok := <-sc.reqFrameBuffer:
			if !ok {
				// Close has been called on SecondaryCall and reqFrameBuffer is empty.
				// Attempt to gracefully close the send side of the stream.
				if err := sc.stream.CloseSend(); err != nil { //nolint:forbidigo // The tee allows client request streaming.
					level.Debug(sc.l).Log("msg", "failed to close the secondary request stream", "err", err)
				}
				return nil
			}

			sendErr := sc.stream.SendMsg(reqFrame)
			if sendErr == nil {
				continue
			}

			if errors.Is(sendErr, io.EOF) {
				return nil
			}

			// Otherwise sendErr should be caused by the gRPC send stream with the secondary backend.
			// No need to close the send stream; the gRPC stream is already closed on error.
			level.Warn(sc.l).Log(
				"msg", "failed to send a request frame to the secondary backend",
				"err", sendErr,
				//"cause", cause,
			)
			return SecondaryBackendSendErr{cause: sendErr}
		}
	}
}

func (sc *SecondaryCall) RunRecv() error {
	//ctx := sc.stream.Context()

	for {
		//var frame Frame // Allocate fresh on each loop for now to minimize memory management.
		frame := Frame{}
		recvErr := sc.stream.RecvMsg(&frame)
		if recvErr == nil {
			sc.resCollector.PushSecondary(frame)
			continue
		}
		if errors.Is(recvErr, io.EOF) {
			return nil
		}

		// Otherwise recvErr should be caused by the gRPC receive stream with the secondary backend.
		level.Warn(sc.l).Log(
			"msg", "failed to receive a response frame from the secondary backend",
			"err", recvErr,
			//"cause", cause,
		)
		return SecondaryBackendRecvErr{cause: recvErr}
	}
}

// CancelStream cancels the secondary stream with err as the cause.
func (sc *SecondaryCall) CancelStream(err error) {
	sc.cancelMu.Lock()
	if sc.cancelCause == nil {
		sc.cancelCause = err
	}
	sc.cancelMu.Unlock()
	sc.streamCancel(err)
}

// CancelCause returns the first error that CancelStream got, or nil if nobody canceled the stream.
func (sc *SecondaryCall) CancelCause() error {
	sc.cancelMu.Lock()
	defer sc.cancelMu.Unlock()
	return sc.cancelCause
}

func (sc *SecondaryCall) FinishAndCloseSend() {
	close(sc.reqFrameBuffer)
}

// isInternalCancel reports whether the cancel cause comes from the lifecycle logic of the tee.
// The Run funcs end without an error for these causes.
func isInternalCancel(cause error) bool {
	if cause == nil {
		return false
	}
	var drainTimeoutErr SecondaryDrainTimeoutErr
	return errors.Is(cause, SecondaryReqBufferFullErr{}) ||
		errors.Is(cause, InboundCallRecvErr{}) ||
		errors.Is(cause, InboundCallCanceledErr{}) ||
		errors.As(cause, &drainTimeoutErr) ||
		errors.Is(cause, teeStoppedError{})
}
