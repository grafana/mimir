// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"errors"
	"io"
	"slices"

	"github.com/go-kit/log"
	"google.golang.org/grpc"
)

// teeStoppedError is the cancel cause for a secondary call that Tee.Stop canceled.
type teeStoppedError struct{}

func (teeStoppedError) Error() string { return "tee stopped" }

func (t *Tee) forwardRequests(
	serverStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	secondaryCall SecondaryCall,
) error {
	// TODO no need to do all this since a call without a backend gets the NoOpSecondary
	// instead of a nil SecondaryCall, and the NoOp is safe to cancel on.
	secondaryCancel := func(_ error) {}
	if secondaryCall != nil {
		secondaryCancel = func(cause error) { secondaryCall.Cancel(cause) }
		// Nothing pushes request frames after this function returns.
		// Signal SecondaryCall to CloseSend on the gRPC stream
		// after forwarding all enqueued request frames.
		defer secondaryCall.Close()
	}

	secondaryOK := secondaryCall != nil
	for {
		//var frame Frame // Allocate fresh on each loop for now to minimize memory management.
		frame := Frame{}
		if err := serverStream.RecvMsg(&frame); err != nil {
			if errors.Is(err, io.EOF) {
				if err := primaryStream.CloseSend(); err != nil { //nolint:forbidigo // The tee allows client request streaming.
					err = PrimaryBackendSendErr{cause: err}
					secondaryCancel(err)
					return err
				}
				return nil // Done
			}
			// Else, the inbound stream failed, was canceled, or timed out.
			recvErr := InboundCallRecvErr{cause: err}
			secondaryCancel(recvErr)
			return recvErr
		}

		var secondaryFrame Frame
		if secondaryOK { // Clone frame to avoid shared memory.
			secondaryFrame = slices.Clone(frame)
		}

		// Forward request frame to primary backend stream.
		if sendErr := primaryStream.SendMsg(&frame); sendErr != nil {
			// EOF is an error case here as well; we still have frames to send.
			sendErr = PrimaryBackendSendErr{cause: sendErr}
			secondaryCancel(sendErr)
			return sendErr
		}

		// Push copied request frame to the queue to forward it to secondary backend stream.
		// PushReqFrame does not block, it enqueues the frame to the SecondaryCall's internal buffer.
		// It only fails if buffer is full - the secondary backend could not keep up with the request frames.
		// In that case, cancel the secondary stream and continue on only with the primary stream.
		if secondaryOK {
			if err := secondaryCall.PushReqFrame(&secondaryFrame); err != nil {
				secondaryOK = false
				secondaryCancel(err)
			}
		}
	}
}

func forwardPrimaryResponses(
	serverStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	collector *ResponseCollector,
	l log.Logger,
) error {
	md, err := primaryStream.Header()
	if err != nil {
		return err
	}
	if err = serverStream.SendHeader(md); err != nil {
		return err
	}

	for {
		//var frame Frame // Allocate fresh on each loop for now to minimize memory management.
		frame := Frame{}
		if err := primaryStream.RecvMsg(&frame); err != nil {
			// gRPC trailers are still valid after RecvMsg returns an error.
			serverStream.SetTrailer(primaryStream.Trailer())
			if errors.Is(err, io.EOF) {
				// The primary backend ended the response side, so the inbound call ends too.
				return nil
			}
			return err
		}

		collector.PushPrimary(slices.Clone(frame)) // Clone frame to avoid shared memory.

		if err := serverStream.SendMsg(&frame); err != nil {
			return err
		}
	}
}
