// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"errors"
	"io"
	"slices"

	"google.golang.org/grpc"
)

func (t *Tee) forwardRequests(
	serverStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	secondaryCall SecondaryCall,
) error {
	defer secondaryCall.CloseSend() //nolint:forbidigo // False positive.

	secondaryOK := secondaryCall != nil
	for {
		var frame Frame
		if recvErr := serverStream.RecvMsg(&frame); recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				if err := primaryStream.CloseSend(); err != nil { //nolint:forbidigo // The tee allows client request streaming.
					return PrimaryBackendSendErr{cause: err}
				}
				return nil // Done
			}
			// Else, the inbound stream failed, was canceled, or timed out.
			return InboundCallRecvErr{cause: recvErr}
		}

		var secondaryFrame Frame
		if secondaryOK { // Clone frame to avoid shared memory.
			secondaryFrame = slices.Clone(frame)
		}

		// Forward request frame to primary backend stream.
		if sendErr := primaryStream.SendMsg(&frame); sendErr != nil {
			// EOF is an error case here as well; we still have frames to send.
			return PrimaryBackendSendErr{cause: sendErr}
		}

		// Push copied request frame to the queue to forward it to secondary backend stream.
		// PushReqFrame does not block, it enqueues the frame to the SecondaryCall's internal buffer.
		if secondaryOK {
			if err := secondaryCall.PushReqFrame(&secondaryFrame); err != nil {
				// Buffer is full - the secondary backend could not keep up with the request frames.
				// Cancel the secondary stream and continue on only with the primary stream.
				secondaryOK = false
				secondaryCall.Cancel(err)
			}
		}
	}
}

func forwardPrimaryResponses(
	inboundStream grpc.ServerStream,
	primaryStream grpc.ClientStream,
	collector *ResponseCollector,
) error {
	md, err := primaryStream.Header()
	if err != nil {
		return err
	}
	if err = inboundStream.SendHeader(md); err != nil {
		return err
	}

	for {
		var frame Frame
		if err := primaryStream.RecvMsg(&frame); err != nil {
			inboundStream.SetTrailer(primaryStream.Trailer())
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		collector.PushPreferredFrame(slices.Clone(frame)) // Clone frame to avoid shared memory.

		if err := inboundStream.SendMsg(&frame); err != nil {
			return err
		}
	}
}
