// SPDX-License-Identifier: AGPL-3.0-only

package e2e

import (
	"bytes"
	"context"
	"flag"
	"io"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	grpctee "github.com/grafana/mimir/tools/grpc-tee"
)

func TestEchoTeeE2E_SuccessAll(t *testing.T) {
	clientCtx := context.Background()

	preferred, secondary := startEchoBackends(t, nil, nil)
	_, client := initTestTee(t, context.Background(), preferred, secondary, nil)

	sendHeaders := metadata.Pairs(
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	requestFrames := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil,
	}
	runClient(t, clientCtx, client, sendHeaders, requestFrames)

	// Check recorded calls by each backend.
	for _, backend := range []*echoBackend{preferred, secondary} {
		result := awaitRecordedCalls(backend, 1, 5*time.Second, 10*time.Millisecond)
		require.True(t, result.done)

		call := result.calls[0]
		require.Equal(t, testMethod, call.Method, backend.name)
		require.Equal(t, sendHeaders.Get("X-Scope-OrgID"), call.Metadata.Get("X-Scope-OrgID"), backend.name)
		require.Equal(t, sendHeaders.Get("X-Multi-Value"), call.Metadata.Get("X-Multi-Value"), backend.name)
		require.Len(t, call.Frames, len(requestFrames), backend.name)
		for i, req := range requestFrames {
			assertEqualFrames(t, req, call.Frames[i], backend.name, i)
		}
	}
}

type testEchoServerCfg struct {
	delayMs          int64
	crashAfterFrames int
}

// startEchoBackends starts two echo servers on random ports and returns a backend for each.
func startEchoBackends(
	t *testing.T, preferredServerCfg, secondaryServerCfg *testEchoServerCfg,
) (
	primary, secondary *echoBackend,
) {
	t.Helper()

	preferredServer, preferredConn := startEchoServer(t, "0", preferredServerCfg)
	secondaryServer, secondaryConn := startEchoServer(t, "0", secondaryServerCfg)
	return &echoBackend{name: "primary", server: preferredServer, conn: preferredConn},
		&echoBackend{name: "secondary", server: secondaryServer, conn: secondaryConn}
}

func initTestTee(
	t *testing.T,
	ctx context.Context,
	preferred, secondary grpctee.Backend,
	onCompare func(*grpctee.CallComparison),
) (*grpctee.Tee, *grpc.ClientConn) {
	t.Helper()

	var cfg grpctee.Config
	// Sets default values from flags to the config.
	cfg.RegisterFlags(flag.NewFlagSet("test", flag.ContinueOnError), log.NewNopLogger())

	cfg.Server.Log = log.NewNopLogger()
	cfg.Server.Registerer = prometheus.NewRegistry()
	cfg.Server.GRPCListenAddress = "127.0.0.1"
	cfg.Server.HTTPListenAddress = "127.0.0.1"
	cfg.Server.HTTPListenPort = 0 // Chooses an available port
	cfg.Server.GRPCListenPort = 0 // Chooses an available port

	tee := grpctee.NewTee(nil, onCompare, cfg.Tee, cfg.Server.Log)
	tee.SetBackends(preferred, secondary)
	cfg.Server.GRPCOptions = append(
		cfg.Server.GRPCOptions,
		grpc.ForceServerCodecV2(grpctee.FrameCodec{}),
		grpc.UnknownServiceHandler(tee.Handle),
	)

	teeServer := grpctee.NewTeeServer(tee)
	teeService, err := teeServer.Init(cfg)
	require.NoError(t, err)

	require.NoError(t, services.StartAndAwaitRunning(ctx, teeService))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), teeService))
		tee.Stop()
	})

	conn, err := grpc.NewClient(
		teeServer.GRPCListenAddr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodecV2(grpctee.FrameCodec{})),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	return tee, conn
}

func runClient(
	t *testing.T,
	clientCtx context.Context,
	client *grpc.ClientConn,
	sendHeaders metadata.MD,
	requestFrames []grpctee.Frame,
) {
	clientCtx = metadata.NewOutgoingContext(clientCtx, sendHeaders)
	clientStream, err := client.NewStream(
		clientCtx,
		&grpc.StreamDesc{ClientStreams: true, ServerStreams: true},
		testMethod,
		grpc.ForceCodecV2(grpctee.FrameCodec{}),
	)
	require.NoError(t, err)

	// Send requests from client to tee.
	for _, reqFrame := range requestFrames {
		require.NoError(t, clientStream.SendMsg(&reqFrame))
	}
	require.NoError(t, clientStream.CloseSend()) //nolint:forbidigo // The tee allows client request streaming.

	// Receive echoed request headers & assert.
	recvHeaders, err := clientStream.Header()
	require.NoError(t, err)
	require.Equal(t, sendHeaders.Get("X-Scope-OrgID"), recvHeaders.Get("X-Scope-OrgID"))
	require.Equal(t, sendHeaders.Get("X-Multi-Value"), recvHeaders.Get("X-Multi-Value"))

	// Receive echoed request frames & assert.
	for i := range requestFrames {
		var respFrame grpctee.Frame
		require.NoError(t, clientStream.RecvMsg(&respFrame))
		require.True(t, bytes.Equal(requestFrames[i], respFrame), "client frame %d: want %v, got %v", i, requestFrames[i], respFrame)
	}
	// Assert response stream is completed.
	var endFrame grpctee.Frame
	require.ErrorIs(t, clientStream.RecvMsg(&endFrame), io.EOF)
}
