// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"flag"
	"net"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/grafana/mimir/tools/ingesterquerytee"
)

func TestRegisterServerFlags(t *testing.T) {
	var cfg server.Config
	fs := flag.NewFlagSet(t.Name(), flag.ContinueOnError)
	require.NoError(t, registerServerFlags(&cfg, fs))

	require.Equal(t, 9900, cfg.HTTPListenPort)
	require.Equal(t, 100<<20, cfg.GRPCServerMaxRecvMsgSize)
	require.Equal(t, 100<<20, cfg.GRPCServerMaxSendMsgSize)
	require.Equal(t, 10*time.Second, cfg.GRPCServerMinTimeBetweenPings)
	require.True(t, cfg.GRPCServerPingWithoutStreamAllowed)

	require.NoError(t, fs.Parse([]string{
		"-server.grpc-max-send-msg-size-bytes=4194304",
		"-server.grpc.keepalive.min-time-between-pings=30s",
		"-server.grpc.keepalive.ping-without-stream-allowed=false",
	}))
	require.Equal(t, 4<<20, cfg.GRPCServerMaxSendMsgSize)
	require.Equal(t, 30*time.Second, cfg.GRPCServerMinTimeBetweenPings)
	require.False(t, cfg.GRPCServerPingWithoutStreamAllowed)
}

type notServingHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
}

func (notServingHealthServer) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_NOT_SERVING}, nil
}

func TestTeeForwardsPrimaryGRPCHealth(t *testing.T) {
	primaryListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	primaryServer := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(primaryServer, notServingHealthServer{})
	primaryDone := make(chan error, 1)
	go func() { primaryDone <- primaryServer.Serve(primaryListener) }()
	t.Cleanup(func() {
		primaryServer.Stop()
		require.NoError(t, <-primaryDone)
	})

	primary, err := grpc.NewClient(primaryListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primary.Close()) })

	var cfg ingesterquerytee.Config
	var serverCfg server.Config
	flags := flag.NewFlagSet(t.Name(), flag.ContinueOnError)
	cfg.RegisterFlags(flags)
	require.NoError(t, registerServerFlags(&serverCfg, flags))
	require.NoError(t, flags.Parse([]string{
		"-primary-address=" + primaryListener.Addr().String(),
		"-shadow-address=unused",
		"-server.http-listen-address=127.0.0.1",
		"-server.http-listen-port=0",
		"-server.grpc-listen-address=127.0.0.1",
		"-server.grpc-listen-port=0",
	}))

	registry := prometheus.NewRegistry()
	proxy, err := ingesterquerytee.New(t.Context(), cfg, primary, []grpc.ClientConnInterface{nil}, registry, log.NewNopLogger())
	require.NoError(t, err)
	srv, err := newTeeServer(serverCfg, proxy, registry)
	require.NoError(t, err)
	teeDone := make(chan error, 1)
	go func() { teeDone <- srv.Run() }()
	t.Cleanup(func() {
		srv.Stop()
		require.NoError(t, <-teeDone)
		srv.Shutdown()
	})

	conn, err := grpc.NewClient(srv.GRPCListenAddr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	healthClient := grpc_health_v1.NewHealthClient(conn)
	res, err := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_NOT_SERVING, res.Status)
}
