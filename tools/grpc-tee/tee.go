// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Tee struct {
	cfg              TeeConfig
	backendType      *BackendType
	primaryBackend   Backend
	secondaryBackend Backend
	logger           log.Logger
	// compare receives every pair of response frames. Tests replace it.
	compare func(logger log.Logger, fullMethod string, pair ResponseFramePair)

	// stopCtx ends when Stop is called. It cancels the secondary calls that still run.
	stopCtx context.Context
	stop    context.CancelFunc
	// wg tracks the goroutines that finish a call after Handle has returned.
	wg sync.WaitGroup
}

func NewTee(cfg TeeConfig, backendType *BackendType, logger log.Logger) *Tee {
	stopCtx, stop := context.WithCancel(context.Background())
	return &Tee{
		cfg:         cfg,
		backendType: backendType,
		logger:      logger,
		compare:     comparePair,
		stopCtx:     stopCtx,
		stop:        stop,
	}
}

// SetBackends sets the backends. Call it before the gRPC server starts.
func (t *Tee) SetBackends(primary, secondary Backend) {
	t.primaryBackend = primary
	t.secondaryBackend = secondary
}

// Stop cancels the secondary calls that still run, and waits for the goroutines of finished calls.
// Call it after the gRPC server has stopped, so no new call can start.
func (t *Tee) Stop() {
	t.stop()
	t.wg.Wait()
}

// Handle forwards the inbound stream to the primary backend and returns the primary response.
// It copies the request frames to the secondary backend.
// It pushes the response frames of both backends into one ResponseCollector.
// The secondary stream can neither delay nor cancel the primary stream.
// Handle returns when the response side of the primary stream ends. The secondary stream can end later.
// See Tee for the meaning of the terms.
func (t *Tee) Handle(_ any, serverStream grpc.ServerStream) error {
	fullMethod, ok := grpc.MethodFromServerStream(serverStream)
	if !ok {
		return status.Errorf(codes.Internal, "ServerTransportStream not found in context")
	}
	if t.primaryBackend == nil || t.secondaryBackend == nil {
		return status.Errorf(codes.FailedPrecondition, "tee backends are not configured")
	}
	logger := log.With(t.logger, "method", fullMethod)

	primaryStream, _, err := openPrimaryBackendStream(
		serverStream, fullMethod, nil, t.primaryBackend,
	)
	if err != nil {
		// The error from NewStream is a gRPC status error, so the client gets the same code.
		return err
	}

	secondaryStream, _, err := openSecondaryBackendStream(
		serverStream, fullMethod, nil, t.secondaryBackend,
	)
	if err != nil {
		// The secondary backend never fails the inbound call.
		msg := "failed to open secondary backend stream; continue with primary backend only"
		level.Warn(logger).Log("msg", msg, "err", err)
	}

	return t.Tee(logger, fullMethod, serverStream, primaryStream, secondaryStream)
}

// Tee runs one inbound stream through the collector, the primary stream, and the secondary stream.
// The secondary stream is nil if the tee could not open it. Then the tee uses the primary stream only.
// It returns the result of the primary stream when the response side of the primary stream ends.
// The secondary stream, the collector, and the compare loop end later, and Tee.Stop waits for them.
//
// Terms:
//   - The inbound stream runs between the client and the tee. Its Go value is serverStream.
//   - The primary stream runs between the tee and the primary backend.
//     The secondary stream does the same for the secondary backend.
//   - Each stream has a request side and a response side.
//     The request side carries the request frames toward the backend. The response side carries the frames back.
//   - The request side of the inbound stream ends when the client calls CloseSend. RecvMsg then returns io.EOF.
//   - The response side of the primary stream ends when RecvMsg on it returns io.EOF or an error.
//     That error is the final status of the primary backend.
//   - The inbound stream ends when Handle returns.
//
// There are 3 concurrent operations to be concerned with:
// * The primary stream & its contexts
// * The secondary stream & its contexts
// * The collection & comparison.
//
// Rules which must be satisfied by the contexts, their cancel funcs, and the handling of context.Err:
//  1. The primary stream must always be allowed to complete as long as the context of the inbound stream is not done.
//  2. If the context of the inbound stream ends (client cancel or timeout), the tee cancels the secondary stream.
//     (This may be revisited later).
//  3. If the context of the inbound stream ends, the tee closes the primary side of the collection & comparison
//     with an error.
//  4. If the secondary stream is canceled, the tee closes only the secondary side of the collection & comparison
//     with an error.
//     i. The primary side of the collection & comparison continues if it is not already closed.
//  5. If the primary stream ends without a cancel or timeout, the collection & comparison continues.
//  6. If the response side of the primary stream ends before the request side of the inbound stream ends,
//     the tee treats this as an error. It cancels the secondary stream.
//
// Plain english version:
// If the primary stream ends successfully, the collection & comparison always gets a result,
// whatever happens to the secondary stream.
// Then the result records any secondary failure.
// If the inbound stream is canceled or times out, the tee cancels the secondary stream.
// Then the result records the primary failure
// and a note that the tee canceled the secondary stream because of the primary failure.
func (t *Tee) Tee(
	logger log.Logger,
	fullMethod string,
	serverStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	secondaryStream grpc.ClientStream,
	// secondaryCancel context.CancelCauseFunc,
) error {
	// The collector context does not depend on the inbound stream.
	// The collector must see every frame, also after the client canceled.
	// Each side of the collector closes itself, so this context only releases resources at the end.
	collector := NewResponseCollector()
	collectCtx, stopCollect := context.WithCancel(context.Background())

	// Start response collector and add to Tee's waitgroup;
	// it can outlive the actual gRPC call lifecycle response.
	t.wg.Go(func() {
		collector.RunCollect(collectCtx)
	})

	// TODO: start comparator (impl is TODO; TBD if it will be separate from collect lifecycle).

	// Start the secondary call lifecycle to forward request frames and collect response frames.
	var secondaryCall *SecondaryCall
	secondaryCancel := func(_ error) {}
	secondaryDone := make(chan struct{})
	if secondaryStream != nil {
		secondaryCall = NewSecondaryCall(secondaryStream, secondaryCancel, collector, t.cfg, logger)
		secondaryCancel = func(cause error) { secondaryCall.CancelStream(cause) }
		t.wg.Go(func() {
			// SecondaryCall.Run only returns unexpected errors from the secondary gRPC send/recv.
			// An error from the secondary backend must not affect the primary backend or inbound call.
			err := secondaryCall.Run()
			if err == nil {
				err = secondaryCall.CancelCause()
			}
			collector.CloseSecondary(err)
			close(secondaryDone)
		})
	} else {
		collector.CloseSecondary(ErrSecondaryNotOpened)
	}

	// Start the request forwarding with channel to report completion with the error if any.
	forwardRequestsErr := make(chan error, 1)
	t.wg.Go(func() {
		err := t.forwardRequests(serverStream, primaryStream, secondaryCall)
		if err != nil {
			level.Debug(logger).Log("msg", "the forward requests loop ended with an error", "err", err)
		}
		forwardRequestsErr <- err
	})

	// TODO look at forwardPrimaryResponses lifecycle & errors
	err := forwardPrimaryResponses(serverStream, primaryStream, collector, logger)

	// Handle has not returned yet, so gRPC has not ended the context of the inbound stream for a normal end.
	// If this context is done and the primary stream failed, the client canceled or the stream timed out.
	if err != nil && serverStream.Context().Err() != nil {
		secondaryCancel(InboundCallCanceledErr{cause: err})
	}
	// The response side of the primary stream ended, so nothing pushes primary frames anymore.
	collector.ClosePrimary(err)

	// TODO wait on the error channels created for the lifecycles above.
	// Give the secondary stream a limited time to end.
	t.wg.Go(func() {
		defer stopCollect()

		timer := time.NewTimer(t.cfg.SecondaryDrainTimeout)
		defer timer.Stop()
		select {
		case <-secondaryDone:
		case <-timer.C:
			level.Warn(logger).Log("msg", "the secondary stream did not end in time, canceling it", "timeout", t.cfg.SecondaryDrainTimeout)
			secondaryCancel(SecondaryDrainTimeoutErr{timeout: t.cfg.SecondaryDrainTimeout})
		case <-t.stopCtx.Done():
			secondaryCancel(teeStoppedError{})
		}
		// Both secondary loops return after the cancel.
		<-secondaryDone
		// This releases the context of the secondary stream. It has no effect on a canceled stream.
		secondaryCancel(nil)

		// Both sides of the collector are closed, so the compare loop ends after the last pair.
		//<-compareDone
	})

	return err
}

var backendClientStreamDesc = &grpc.StreamDesc{
	// Allow client streaming to be generic across unary vs. stream request types.
	// When we receive an EOF from RecvMsg on our server stream, we have received the last request frame.
	// With client stream enabled, we must manually call CloseSend after forwarding that last request frame.
	ClientStreams: true,
	// Same story as above, but server streaming is more common
	// than client streaming in Mimir so this is a more standard case.
	ServerStreams: true,
}

type metadataTransform func(metadata.MD) metadata.MD

func openPrimaryBackendStream(
	serverStream grpc.ServerStream,
	fullMethod string,
	mdTransform metadataTransform,
	primaryBackend Backend,
) (grpc.ClientStream, context.CancelCauseFunc, error) {
	// FromIncomingContext returns a copy;
	// the transform can update without affecting the original req context.
	md, _ := metadata.FromIncomingContext(serverStream.Context()) //lint:ignore faillint A proxy forwards all keys.
	if mdTransform != nil {
		md = mdTransform(md)
	}

	// The primary call inherits the cancellation of the inbound call.
	primaryCtx, primaryCancel := context.WithCancelCause(serverStream.Context())
	primaryCtx = metadata.NewOutgoingContext(primaryCtx, md)
	primaryBackendStream, err := openBackendStream(
		primaryCtx, primaryBackend.Conn(), fullMethod,
	)
	if err != nil {
		primaryCancel(err)
		return nil, nil, err
	}
	return primaryBackendStream, primaryCancel, nil
}

func openSecondaryBackendStream(
	serverStream grpc.ServerStream,
	fullMethod string,
	mdTransform metadataTransform,
	secondaryBackend Backend,
) (grpc.ClientStream, context.CancelCauseFunc, error) {
	// FromIncomingContext returns a copy;
	// the transform can update without affecting the original req context.
	md, _ := metadata.FromIncomingContext(serverStream.Context()) //lint:ignore faillint A proxy forwards all keys.
	if mdTransform != nil {
		md = mdTransform(md)
	}

	// The secondary call does not inherit the cancellation of the inbound call
	// so it can finish before or after without affect the primary.
	inboundCtx := serverStream.Context()
	secondaryCtx := context.WithoutCancel(inboundCtx)

	// We expect any inbound call to have a deadline, but create a no-op to use in case.
	cancelDeadline := func() {}
	if deadline, ok := inboundCtx.Deadline(); ok {
		// Take the same deadline as the inbound call if it has one.
		secondaryCtx, cancelDeadline = context.WithDeadline(secondaryCtx, deadline)
	}

	secondaryCtx, cancelCause := context.WithCancelCause(secondaryCtx)
	secondaryCancel := context.CancelCauseFunc(func(cause error) {
		cancelCause(cause)
		cancelDeadline()
	})
	secondaryCtx = metadata.NewOutgoingContext(secondaryCtx, md)

	secondaryBackendStream, err := openBackendStream(
		secondaryCtx, secondaryBackend.Conn(), fullMethod,
	)
	if err != nil {
		secondaryCancel(err)
		return nil, nil, err
	}
	return secondaryBackendStream, secondaryCancel, nil
}

func openBackendStream(
	ctx context.Context,
	conn grpc.ClientConnInterface,
	fullMethod string,
) (grpc.ClientStream, error) {
	// The backend streams must use the frame codec, so SendMsg and RecvMsg handle *Frame as raw bytes.
	return conn.NewStream(ctx, backendClientStreamDesc, fullMethod, grpc.ForceCodecV2(FrameCodec{}))
}
