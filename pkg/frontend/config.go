// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/frontend/config.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package frontend

import (
	"flag"
	"fmt"
	"net/http"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/clusterutil"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/netutil"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/frontend/transport"
	v2 "github.com/grafana/mimir/pkg/frontend/v2"
	"github.com/grafana/mimir/pkg/querier"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/httpgrpcutil"
)

const queryEngineFlag = "query-frontend.query-engine"

// CombinedFrontendConfig combines several configuration options together to preserve backwards compatibility.
type CombinedFrontendConfig struct {
	Handler    transport.HandlerConfig `yaml:",inline"`
	FrontendV2 v2.Config               `yaml:",inline"`

	QueryMiddleware querymiddleware.Config `yaml:",inline"`

	ClusterValidationConfig clusterutil.ClusterValidationConfig `yaml:"client_cluster_validation" category:"experimental"`

	QueryEngine                 string `yaml:"query_engine" category:"experimental"`
	EnableQueryEngineFallback   bool   `yaml:"enable_query_engine_fallback" category:"experimental"`
	WaitForQuerierRingOnStartup bool   `yaml:"wait_for_querier_ring_on_startup" category:"experimental"`
	MaxInflightMetricsEnabled   bool   `yaml:"max_inflight_metrics_enabled" category:"experimental"`
	MemoryUtilizationLimit      uint64 `yaml:"memory_utilization_limit" category:"experimental"`
}

func (cfg *CombinedFrontendConfig) RegisterFlags(f *flag.FlagSet, logger log.Logger) {
	cfg.Handler.RegisterFlags(f)
	cfg.FrontendV2.RegisterFlags(f, logger)
	cfg.QueryMiddleware.RegisterFlags(f)
	cfg.ClusterValidationConfig.RegisterFlagsWithPrefix("query-frontend.client-cluster-validation.", f)

	f.StringVar(&cfg.QueryEngine, queryEngineFlag, querier.MimirEngine, fmt.Sprintf("Query engine to use, either '%v' or '%v'", querier.PrometheusEngine, querier.MimirEngine))
	f.BoolVar(&cfg.EnableQueryEngineFallback, "query-frontend.enable-query-engine-fallback", true, "If set to true and the Mimir query engine is in use, fall back to using the Prometheus query engine for any queries not supported by the Mimir query engine.")
	f.BoolVar(&cfg.WaitForQuerierRingOnStartup, "query-frontend.wait-for-querier-ring-on-startup", true, fmt.Sprintf("If set to true and remote execution is enabled, don't report the query-frontend as ready during startup until it has seen at least one querier in the querier ring, or %s elapses. Queries fail while the ring is empty, so starting to serve before then means failing queries.", querier.RingStartupWaitTimeout))
	f.BoolVar(&cfg.MaxInflightMetricsEnabled, "query-frontend.max-inflight-metrics-enabled", false, "Enable the cortex_query_frontend_max_inflight_requests and cortex_query_frontend_max_inflight_request_age_seconds metrics, which report the per-tenant peak number of concurrent in-flight requests and the greatest age an in-flight request reached since the last scrape. Disabling it skips per-tenant in-flight tracking on every request.")
	f.Uint64Var(&cfg.MemoryUtilizationLimit, "query-frontend.memory-utilization-limit", 0, "Go heap memory threshold, in bytes, at which the query-frontend rejects new query API requests with HTTP 429. Memory is sampled once per second across the whole process. Leave headroom for in-flight requests and memory outside the Go heap. This does not limit the memory of requests already admitted. 0 disables this limit.")
}

func (cfg *CombinedFrontendConfig) Validate() error {
	if err := cfg.Handler.Validate(); err != nil {
		return err
	}
	if err := cfg.FrontendV2.Validate(); err != nil {
		return err
	}
	if err := cfg.QueryMiddleware.Validate(); err != nil {
		return err
	}

	if cfg.QueryMiddleware.EnableRemoteExecution && cfg.QueryEngine != querier.MimirEngine {
		return fmt.Errorf("remote execution is only supported when the Mimir query engine is in use (-%v=%v)", queryEngineFlag, querier.MimirEngine)
	}

	if cfg.QueryMiddleware.ShardedQueries && cfg.QueryMiddleware.UseMQEForSharding {
		// We don't need to explicitly check that MQE is enabled here: remote execution is only supported when MQE is enabled, and we
		// enforce that above.
		if !cfg.QueryMiddleware.EnableRemoteExecution {
			return fmt.Errorf("using MQE for sharding is only supported when the Mimir query engine is in use (-%v=%v) and remote execution is enabled (-%v=true)", queryEngineFlag, querier.MimirEngine, querymiddleware.EnableRemoteExecutionFlag)
		}
	}

	if cfg.QueryMiddleware.UseMQEForSplittingAndCachingResults {
		// We don't need to explicitly check that MQE is enabled here: remote execution is only supported when MQE is enabled, and we
		// enforce that above.

		if !cfg.QueryMiddleware.EnableRemoteExecution {
			return fmt.Errorf("using MQE for splitting and caching results is only supported when remote execution is enabled (-%v=true)", querymiddleware.EnableRemoteExecutionFlag)
		}

		if cfg.QueryMiddleware.ShardedQueries && !cfg.QueryMiddleware.UseMQEForSharding {
			return fmt.Errorf("using MQE for splitting and caching results with sharding enabled (-%v=true) is only supported if running sharding inside MQE is enabled (-%v=true)", querymiddleware.ShardedQueriesFlag, querymiddleware.UseMQEForShardingFlag)
		}
	}

	if cfg.FrontendV2.QueueReservationEnabled {
		// The split and shard middlewares of the query-frontend run concurrent evaluations. Each
		// evaluation reserves its own slots, but all of them share -querier.max-query-parallelism.
		// With MQE splitting enabled, the check above already requires MQE sharding.
		if !cfg.QueryMiddleware.EnableRemoteExecution {
			return fmt.Errorf("queue reservation is only supported when remote execution is enabled (-%v=true)", querymiddleware.EnableRemoteExecutionFlag)
		}
		if !cfg.QueryMiddleware.UseMQEForSplittingAndCachingResults {
			return errors.New("queue reservation is only supported when splitting and caching results inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=true)")
		}
	}

	return nil
}

// InitFrontend initializes query-frontend.
//
// Returned RoundTripper can be wrapped in more round-tripper middlewares, and then eventually
// registered into HTTP server using the Handler from this package. Returned RoundTripper is always
// non-nil (if there are no errors) and it uses the returned frontend.
func InitFrontend(
	cfg CombinedFrontendConfig,
	v2Limits v2.Limits,
	grpcListenPort int,
	log log.Logger,
	reg prometheus.Registerer,
	codec querymiddleware.Codec,
) (http.RoundTripper, *v2.Frontend, error) {
	if cfg.FrontendV2.Addr == "" {
		addr, err := netutil.GetFirstAddressOf(cfg.FrontendV2.InfNames, log, cfg.FrontendV2.EnableIPv6)
		if err != nil {
			return nil, nil, errors.Wrap(err, "failed to get frontend address")
		}

		cfg.FrontendV2.Addr = addr
	}

	if cfg.FrontendV2.Port == 0 {
		cfg.FrontendV2.Port = grpcListenPort
	}

	fr, err := v2.NewFrontend(cfg.FrontendV2, v2Limits, log, reg, codec)
	return grpcToHTTPRoundTripper(cfg, fr, reg, log), fr, err
}

func invalidClusterValidationReporter(cfg CombinedFrontendConfig, reg prometheus.Registerer, logger log.Logger) middleware.InvalidClusterValidationReporter {
	invalidClusterValidation := util.NewRequestInvalidClusterValidationLabelsTotalCounter(reg, "querier", util.HTTPProtocol)
	return util.NewInvalidClusterValidationReporter(cfg.ClusterValidationConfig.Label, invalidClusterValidation, logger)
}

func grpcToHTTPRoundTripper(cfg CombinedFrontendConfig, grpcRoundTripper httpgrpcutil.GrpcRoundTripper, reg prometheus.Registerer, logger log.Logger) http.RoundTripper {
	if grpcRoundTripper == nil {
		return nil
	}
	if cfg.ClusterValidationConfig.Label != "" {
		return middleware.ClusterValidationRoundTripper(cfg.ClusterValidationConfig.Label, invalidClusterValidationReporter(cfg, reg, logger), httpgrpcutil.AdaptGrpcRoundTripperToHTTPRoundTripper(grpcRoundTripper))
	}
	return httpgrpcutil.AdaptGrpcRoundTripperToHTTPRoundTripper(grpcRoundTripper)
}
