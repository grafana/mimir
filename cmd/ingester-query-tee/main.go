// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/grpcclient"
	dslog "github.com/grafana/dskit/log"
	"github.com/grafana/dskit/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"google.golang.org/grpc"

	"github.com/grafana/mimir/pkg/util/grpcencoding/s2"
	"github.com/grafana/mimir/tools/ingesterquerytee"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var cfg ingesterquerytee.Config
	var serverCfg server.Config
	var primaryCfg, shadowCfg grpcclient.Config
	cfg.RegisterFlags(flag.CommandLine)
	if err := registerServerFlags(&serverCfg, flag.CommandLine); err != nil {
		return err
	}
	primaryCfg.CustomCompressors = []string{s2.Name}
	shadowCfg.CustomCompressors = []string{s2.Name}
	primaryCfg.RegisterFlagsWithPrefix("primary", flag.CommandLine)
	shadowCfg.RegisterFlagsWithPrefix("shadow", flag.CommandLine)
	if err := flagext.ParseFlagsWithoutArguments(flag.CommandLine); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := primaryCfg.Validate(); err != nil {
		return err
	}
	primaryOpts, err := primaryCfg.DialOption(nil, nil, nil)
	if err != nil {
		return err
	}
	primary, err := grpc.NewClient(cfg.PrimaryAddress, primaryOpts...)
	if err != nil {
		return err
	}
	defer primary.Close()
	if err := shadowCfg.Validate(); err != nil {
		return err
	}
	shadows := make([]grpc.ClientConnInterface, 0, len(cfg.ShadowAddresses))
	for _, address := range cfg.ShadowAddresses {
		shadowOpts, err := shadowCfg.DialOption(nil, nil, nil)
		if err != nil {
			return err
		}
		shadow, err := grpc.NewClient(address, shadowOpts...)
		if err != nil {
			return err
		}
		defer shadow.Close()
		shadows = append(shadows, shadow)
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	logger := dslog.NewGoKitWithLevel(serverCfg.LogLevel, serverCfg.LogFormat)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	proxy, err := ingesterquerytee.New(ctx, cfg, primary, shadows, registry, logger)
	if err != nil {
		return err
	}
	srv, err := newTeeServer(serverCfg, proxy, registry)
	if err != nil {
		return err
	}
	defer srv.Shutdown()
	return srv.Run()
}

func newTeeServer(serverCfg server.Config, proxy *ingesterquerytee.Proxy, registry *prometheus.Registry) (*server.Server, error) {
	serverCfg.Registerer = registry
	serverCfg.Gatherer = registry
	serverCfg.MetricsNamespace = "ingester_query_tee"
	// Backend errors and RPC middleware fields can contain tenant data; the proxy emits safe comparison logs.
	serverCfg.Log = log.NewNopLogger()
	// Leave gRPC health unregistered locally so the unknown service handler can forward it to the primary.
	serverCfg.GRPCOptions = append(serverCfg.GRPCOptions, grpc.ForceServerCodecV2(ingesterquerytee.WireCodec{}), grpc.UnknownServiceHandler(proxy.Handler))
	srv, err := server.New(serverCfg)
	if err != nil {
		return nil, err
	}
	srv.HTTP.Path("/ready").HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return srv, nil
}

func registerServerFlags(cfg *server.Config, fs *flag.FlagSet) error {
	defaults := flag.NewFlagSet(fs.Name(), flag.ContinueOnError)
	cfg.RegisterFlags(defaults)
	// Queriers need the same message limits and keepalive policy on the tee as on the ingester.
	for name, value := range map[string]string{
		"server.http-listen-port":                           "9900",
		"server.grpc-max-recv-msg-size-bytes":               strconv.Itoa(100 << 20),
		"server.grpc-max-send-msg-size-bytes":               strconv.Itoa(100 << 20),
		"server.grpc.keepalive.min-time-between-pings":      "10s",
		"server.grpc.keepalive.ping-without-stream-allowed": "true",
	} {
		if err := defaults.Set(name, value); err != nil {
			return err
		}
	}
	defaults.VisitAll(func(f *flag.Flag) {
		fs.Var(f.Value, f.Name, f.Usage)
	})
	return nil
}
