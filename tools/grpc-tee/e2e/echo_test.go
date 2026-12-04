// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/grafana/mimir/tools/grpc-tee"
)

const testMethod = "/test.Service/Method"

func startEchoServer(
	t *testing.T, port string, delayMs int64, errOnClientClose bool,
) (*echoFrameServer, *grpc.ClientConn) {
	t.Helper()

	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%s", port))
	require.NoError(t, err)

	echoServer := &echoFrameServer{
		delayMs: delayMs,
	}
	srv := grpc.NewServer(
		grpc.ForceServerCodecV2(grpctee.FrameCodec{}),
		grpc.UnknownServiceHandler(echoServer.Echo),
	)
	echoServer.grpcServer = srv
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()
	t.Cleanup(func() {
		srv.Stop()
		if !errOnClientClose {
			require.NoError(t, <-serveErr)
		} else {
			require.Error(t, <-serveErr)
		}
	})

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return echoServer, conn
}

func TestEchoFrameServer(t *testing.T) {
	_, conn := startEchoServer(t, "2000", 0, false)

	ctx := metadata.AppendToOutgoingContext(
		t.Context(),
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	clientStream, err := conn.NewStream(
		ctx,
		&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
		testMethod,
		grpc.ForceCodecV2(grpctee.FrameCodec{}),
	)
	require.NoError(t, err)

	requests := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil, // Both empty and nil encode to an empty gRPC message then decode to nil.
	}

	first := true
	for i, req := range requests {
		// Send message.
		require.NoError(t, clientStream.SendMsg(&req))

		if first {
			header, err := clientStream.Header()
			require.NoError(t, err)
			require.Equal(t, []string{"tenant-1"}, header.Get("X-Scope-OrgID"))
			require.Equal(t, []string{"a", "b"}, header.Get("X-Multi-Value"))
			require.Equal(t, []string{testMethod}, header.Get(echoMethodKey))
			first = false
		}

		// Receive echoed message.
		var resp grpctee.Frame
		require.NoError(t, clientStream.RecvMsg(&resp))

		assertEqualFrames(t, req, resp, "echo", i)
	}
	require.NoError(t, clientStream.CloseSend()) //nolint:forbidigo // The tee allows client request streaming.

	var resp grpctee.Frame
	require.ErrorIs(t, clientStream.RecvMsg(&resp), io.EOF)

	require.Equal(t, []string{strconv.Itoa(len(requests))}, clientStream.Trailer().Get(echoFrameCountKey))
}

func TestEchoFrameServer_NoFrames(t *testing.T) {
	_, conn := startEchoServer(t, "2000", 0, false)

	stream, err := conn.NewStream(
		t.Context(),
		&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
		testMethod,
		grpc.ForceCodecV2(grpctee.FrameCodec{}),
	)
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend()) //nolint:forbidigo // The tee allows client request streaming.

	var resp grpctee.Frame
	err = stream.RecvMsg(&resp)
	require.True(t, errors.Is(err, io.EOF), "got %v", err)

	header, err := stream.Header()
	require.NoError(t, err)
	require.Equal(t, []string{testMethod}, header.Get(echoMethodKey))
	require.Equal(t, []string{"0"}, stream.Trailer().Get(echoFrameCountKey))
}

type recordedCallsResult struct {
	calls []recordedCall
	done  bool
}

func awaitRecordedCalls(backend *echoBackend, numCalls int, waitFor, tick time.Duration) recordedCallsResult {
	timeout := time.After(waitFor)
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		calls := backend.server.RecordedCalls()
		if len(calls) == numCalls {
			return recordedCallsResult{calls, true}
		}
		select {
		case <-timeout:
			return recordedCallsResult{calls, false}
		case <-ticker.C:
		}
	}
}

func assertEqualFrames(t *testing.T, want, got []byte, name string, i int) {
	// Assert with bytes.Equal which does not differentiate nil and empty slices.
	assert.True(t, bytes.Equal(want, got),
		"%s frame %d: want %v, got %v", name, i, want, got,
	)
}
