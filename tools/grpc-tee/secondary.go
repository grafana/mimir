// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"errors"
	"io"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

type SecondaryCall interface {
	Run() error
	PushReqFrame(frame *Frame) error
	Cancel(cause error)
	Close()
}

func NewSecondaryCall(
	serverStream grpc.ServerStream,
	fullMethod string,
	secondaryBackend Backend,
	mdTransform metadataTransform,
	resCollector *ResponseCollector,
	teeCfg TeeConfig,
	l log.Logger,
) SecondaryCall {
	secondaryStream, secondaryStreamCancel, err := openSecondaryBackendStream(
		serverStream, fullMethod, nil, secondaryBackend,
	)
	if err != nil {
		msg := "failed to open secondary backend stream; continue with primary backend only"
		level.Warn(l).Log("msg", msg, "err", err)
		return NoOpSecondaryCall{}
	}
	return newActiveSecondaryCall(
		secondaryStream, secondaryStreamCancel, resCollector, teeCfg, l,
	)
}

// NoOpSecondaryCall allows the tee to use a SecondaryCall everywhere without nil checks.
type NoOpSecondaryCall struct{}

func (NoOpSecondaryCall) Run() error { return nil }

func (NoOpSecondaryCall) PushReqFrame(_ *Frame) error { return nil }

func (NoOpSecondaryCall) Close() {}

func (NoOpSecondaryCall) Cancel(_ error) {}

type ActiveSecondaryCall struct {
	teeCfg         TeeConfig
	stream         grpc.ClientStream
	streamCancel   context.CancelCauseFunc
	reqFrameBuffer chan *Frame
	resCollector   *ResponseCollector
	l              log.Logger
}

func newActiveSecondaryCall(
	stream grpc.ClientStream,
	cancel context.CancelCauseFunc,
	resCollector *ResponseCollector,
	teeCfg TeeConfig,
	l log.Logger,
) *ActiveSecondaryCall {
	return &ActiveSecondaryCall{
		stream:         stream,
		streamCancel:   cancel,
		reqFrameBuffer: make(chan *Frame, teeCfg.SecondaryRequestBufferSize),
		resCollector:   resCollector,
		l:              l,
	}
}

// PushReqFrame enqueues a request frame to send to the secondary backend.
// Caller is responsible for copying frame before push if necessary to prevent concurrent access.
func (sc *ActiveSecondaryCall) PushReqFrame(frame *Frame) error {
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
func (sc *ActiveSecondaryCall) Run() error {
	var err error
	defer func() { sc.streamCancel(err) }()

	errGrp := errgroup.Group{}
	errGrp.Go(sc.runSend)
	errGrp.Go(sc.runRecv)
	err = errGrp.Wait()
	if err != nil {
		if cause := context.Cause(sc.stream.Context()); cause != nil {
			// A cancel caused the error; take the cause as it has more detail.
			// Wrap to keep any send/recv gRPC errors.
			err = errors.Join(cause, err)
		}
	}
	return err
}

func (sc *ActiveSecondaryCall) runSend() error {
	for {
		select {
		case <-sc.stream.Context().Done():
			// The secondary gRPC call is done: completed, canceled, or deadline exceeded.
			// Only the stream's SendMsg or RecvMsg will have the full error value if one exists;
			// exit cleanly and let any error bubble up from the RecvMsg call in RunRecv.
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

			level.Warn(sc.l).Log(
				"msg", "failed to send a request frame to the secondary backend", "err", sendErr,
			)
			return SecondaryBackendSendErr{cause: sendErr}
		}
	}
}

func (sc *ActiveSecondaryCall) runRecv() error {
	for {
		var frame Frame // Allocate fresh on each loop for now to minimize memory management.
		recvErr := sc.stream.RecvMsg(&frame)
		if recvErr == nil {
			sc.resCollector.PushSecondary(frame)
			continue
		}
		if errors.Is(recvErr, io.EOF) {
			return nil
		}

		level.Warn(sc.l).Log(
			"msg", "failed to receive a response frame from the secondary backend", "err", recvErr,
		)
		return SecondaryBackendRecvErr{cause: recvErr}
	}
}

func (sc *ActiveSecondaryCall) Cancel(cause error) {
	sc.streamCancel(cause)
}

func (sc *ActiveSecondaryCall) Close() {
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
