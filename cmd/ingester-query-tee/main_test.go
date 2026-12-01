// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"flag"
	"testing"
	"time"

	"github.com/grafana/dskit/server"
	"github.com/stretchr/testify/require"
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
