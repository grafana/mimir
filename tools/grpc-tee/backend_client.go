// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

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
