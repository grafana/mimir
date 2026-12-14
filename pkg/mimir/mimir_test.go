// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/cortex_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/kv/memberlist"
	dslog "github.com/grafana/dskit/log"
	dskit_metrics "github.com/grafana/dskit/metrics"
	"github.com/grafana/dskit/server"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/grafana/mimir/pkg/alertmanager"
	"github.com/grafana/mimir/pkg/alertmanager/alertstore"
	"github.com/grafana/mimir/pkg/api"
	"github.com/grafana/mimir/pkg/compactor"
	"github.com/grafana/mimir/pkg/distributor"
	"github.com/grafana/mimir/pkg/frontend"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	v2 "github.com/grafana/mimir/pkg/frontend/v2"
	"github.com/grafana/mimir/pkg/ingester"
	"github.com/grafana/mimir/pkg/querier"
	"github.com/grafana/mimir/pkg/ruler"
	"github.com/grafana/mimir/pkg/ruler/rulestore"
	"github.com/grafana/mimir/pkg/scheduler/schedulerpb"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/bucket/filesystem"
	"github.com/grafana/mimir/pkg/storage/bucket/s3"
	"github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/indexcache"
	"github.com/grafana/mimir/pkg/storegateway"
	"github.com/grafana/mimir/pkg/util"
	util_log "github.com/grafana/mimir/pkg/util/log"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestMimir(t *testing.T) {
	cfg := Config{
		Server: server.Config{
			HTTPListenAddress: "localhost",
			GRPCListenAddress: "localhost",
		},
		Ingester: ingester.Config{
			BlocksStorageConfig: tsdb.BlocksStorageConfig{
				Bucket: bucket.Config{
					StorageBackendConfig: bucket.StorageBackendConfig{
						Backend: bucket.S3,
						S3: s3.Config{
							Endpoint: "localhost",
						},
					},
				},
			},
			IngesterRing: ingester.RingConfig{
				KVStore: kv.Config{
					Store: "inmemory",
				},
				NumTokens:              512,
				ReplicationFactor:      3,
				InstanceInterfaceNames: []string{"en0", "eth0", "wlan0", "lo0", "lo"},
				HeartbeatPeriod:        5 * time.Second,
				HeartbeatTimeout:       time.Minute,
			},
		},
		BlocksStorage: tsdb.BlocksStorageConfig{
			Bucket: bucket.Config{
				StorageBackendConfig: bucket.StorageBackendConfig{
					Backend: bucket.S3,
					S3: s3.Config{
						Endpoint: "localhost",
					},
				},
			},
			BucketStore: tsdb.BucketStoreConfig{
				IndexCache: indexcache.IndexCacheConfig{
					BackendConfig: cache.BackendConfig{
						Backend: indexcache.BackendInMemory,
					},
				},
			},
		},
		Ruler: ruler.Config{
			Ring: ruler.RingConfig{
				Common: util.CommonRingConfig{
					KVStore: kv.Config{
						Store: "memberlist",
					},
					InstanceAddr: "test:8080",
				},
			},
		},
		RulerStorage: rulestore.Config{
			Config: bucket.Config{
				StorageBackendConfig: bucket.StorageBackendConfig{
					Backend: "filesystem",
					Filesystem: filesystem.Config{
						Directory: t.TempDir(),
					},
				},
			},
		},
		Compactor: compactor.Config{CompactionJobsOrder: compactor.CompactionOrderOldestFirst},
		Alertmanager: alertmanager.MultitenantAlertmanagerConfig{
			DataDir: t.TempDir(),
			ExternalURL: func() flagext.URLValue {
				v := flagext.URLValue{}
				require.NoError(t, v.Set("http://localhost/alertmanager"))
				return v
			}(),
			ShardingRing: alertmanager.RingConfig{
				Common: util.CommonRingConfig{
					KVStore:                kv.Config{Store: "memberlist"},
					InstanceInterfaceNames: []string{"en0", "eth0", "wlan0", "lo0", "lo"},
				},
				ReplicationFactor: 1,
			},
		},
		AlertmanagerStorage: alertstore.Config{
			Config: bucket.Config{
				StorageBackendConfig: bucket.StorageBackendConfig{
					Backend: "filesystem",
					Filesystem: filesystem.Config{
						Directory: t.TempDir(),
					},
				},
			},
		},
		Distributor: distributor.Config{
			DistributorRing: distributor.RingConfig{
				Common: util.CommonRingConfig{
					KVStore: kv.Config{
						Store: "inmemory",
					},
					InstanceInterfaceNames: []string{"en0", "eth0", "wlan0", "lo0", "lo"},
				},
			},
		},
		StoreGateway: storegateway.Config{ShardingRing: storegateway.RingConfig{
			KVStore:                kv.Config{Store: "memberlist"},
			ReplicationFactor:      1,
			InstanceInterfaceNames: []string{"en0", "eth0", "wlan0", "lo0", "lo"},
		}},
		Querier: querier.Config{
			QueryEngine: "mimir",
			Ring: querier.RingConfig{
				Common: util.CommonRingConfig{
					KVStore: kv.Config{
						Store: "memberlist",
					},
					InstanceAddr: "test:8080",
				},
			},
		},
		Frontend: frontend.CombinedFrontendConfig{
			QueryEngine: "mimir",
			FrontendV2: v2.Config{
				SchedulerAddress: "localhost",
			},
			QueryMiddleware: querymiddleware.Config{
				InternalFunctionNames: querymiddleware.FunctionNamesSet{},
			},
		},
		MemberlistKV: memberlist.KVConfig{
			WatchPrefixBufferSize: 128,
		},
		API: api.Config{
			GzipCompressionLevel: gzip.DefaultCompression,
		},
	}
	require.NoError(t, cfg.Server.LogLevel.Set("info"))

	tests := map[string]struct {
		target                  []string
		expectedEnabledModules  []string
		expectedDisabledModules []string
	}{
		"-target=all,alertmanager": {
			target: []string{All, AlertManager},
			expectedEnabledModules: []string{
				// Check random modules that we expect to be configured when using Target=All.
				Server, IngesterService, IngesterRing, DistributorService, Compactor,

				// Check that Alertmanager is configured which is not part of Target=All.
				AlertManager,
			},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			cfg.Target = testData.target
			c, err := New(cfg, prometheus.NewPedanticRegistry())
			require.NoError(t, err)

			serviceMap, err := c.ModuleManager.InitModuleServices(cfg.Target...)
			require.NoError(t, err)
			require.NotNil(t, serviceMap)

			for m, s := range serviceMap {
				// make sure each service is still New
				require.Equal(t, services.New, s.State(), "module: %s", m)
			}

			for _, module := range testData.expectedEnabledModules {
				require.NotNilf(t, serviceMap[module], "module=%s", module)
			}

			for _, module := range testData.expectedDisabledModules {
				require.Nilf(t, serviceMap[module], "module=%s", module)
			}
		})
	}
}

func TestMimirServerShutdownWithActivityTrackerEnabled(t *testing.T) {
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)

	cfg := Config{}

	// This sets default values from flags to the config.
	flagext.RegisterFlagsWithLogger(log.NewNopLogger(), &cfg)

	tmpDir := t.TempDir()
	cfg.ActivityTracker.Filepath = filepath.Join(tmpDir, "activity.log") // Enable activity tracker

	cfg.Target = []string{Querier}
	cfg.Server = getServerConfig(t, dslog.LogfmtFormat, "debug")

	cfg.Server.Log = util_log.InitLogger(cfg.Server.LogFormat, cfg.Server.LogLevel, false, util_log.RateLimitedLoggerCfg{})

	c, err := New(cfg, prometheus.NewPedanticRegistry())
	require.NoError(t, err)

	errCh := make(chan error)
	go func() {
		errCh <- c.Run()
	}()

	test.Poll(t, 10*time.Second, true, func() interface{} {
		r, err := http.Get(fmt.Sprintf("http://%s:%d/ready", cfg.Server.HTTPListenAddress, cfg.Server.HTTPListenPort))
		if err != nil {
			t.Log("Got error when checking /ready:", err)
			return false
		}
		return r.StatusCode == 200
	})

	proc, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)

	// Mimir reacts on SIGINT and does shutdown.
	require.NoError(t, proc.Signal(syscall.SIGINT))

	select {
	case <-time.After(5 * time.Second):
		require.Fail(t, "Mimir didn't stop in time")
	case err := <-errCh:
		require.NoError(t, err)
	}
}

// TestMimirServerShutdownWhileModuleIsStarting asserts that a shutdown signal received
// before all modules finished starting is not reported as a failure. Cancelling the start
// context leaves those modules in Failed state, which must not be mistaken for a crash.
func TestMimirServerShutdownWhileModuleIsStarting(t *testing.T) {
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)

	cfg := Config{}

	// This sets default values from flags to the config.
	flagext.RegisterFlagsWithLogger(log.NewNopLogger(), &cfg)

	cfg.Target = []string{Querier}
	cfg.Server = getServerConfig(t, dslog.LogfmtFormat, "debug")

	cfg.Server.Log = util_log.InitLogger(cfg.Server.LogFormat, cfg.Server.LogLevel, false, util_log.RateLimitedLoggerCfg{})

	c, err := New(cfg, prometheus.NewPedanticRegistry())
	require.NoError(t, err)

	// Register a module that never finishes starting and make the target depend on it,
	// so the signal below is guaranteed to arrive while startup is still in progress.
	starting := make(chan struct{})
	c.ModuleManager.RegisterModule("test-blocking-module", func() (services.Service, error) {
		return services.NewBasicService(func(ctx context.Context) error {
			close(starting)
			<-ctx.Done()
			return ctx.Err()
		}, nil, nil), nil
	})
	require.NoError(t, c.ModuleManager.AddDependency(Querier, "test-blocking-module"))

	errCh := make(chan error)
	go func() {
		errCh <- c.Run()
	}()

	select {
	case <-starting:
	case err := <-errCh:
		require.Fail(t, "Mimir stopped before the test module started", "error: %v", err)
	case <-time.After(10 * time.Second):
		require.Fail(t, "test module didn't reach starting state in time")
	}

	// Mimir starts its signal handler in a goroutine, so the first SIGINT can arrive before the handler is ready.
	// After Mimir handles a SIGINT, its handler stops listening.
	// This channel keeps the early SIGINT and the later resends from killing the test binary.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT)
	t.Cleanup(func() { signal.Stop(sigs) })

	proc, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)

	// Mimir reacts on SIGINT and does shutdown.
	// Send SIGINT again until Mimir stops, in case Mimir missed it.
	deadline := time.After(10 * time.Second)
	for {
		require.NoError(t, proc.Signal(syscall.SIGINT))

		select {
		case <-deadline:
			require.Fail(t, "Mimir didn't stop in time")
		case err := <-errCh:
			// The test module failed to start, but a requested shutdown is not a failure.
			require.NoError(t, err)
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestMetricsEndpointSupportsMetricFiltering(t *testing.T) {
	// This test checks that our /metrics endpoint handler supports metric filtering through the usage of name[] query param.
	// This is added to prometheus/client_golang in https://github.com/prometheus/client_golang/pull/1925,
	// but not merged yet so we use a replace directive on the module to bring this functionality.
	// This test check that we haven't lost that replace directive (and functionality).
	//
	// We target OverridesExporter because it's the target with least dependencies and easier to set up.
	args := []string{
		"-target=" + OverridesExporter,
		"-server.http-listen-port=0",
		"-server.grpc-listen-port=0",
	}
	var cfg Config
	fs := flag.NewFlagSet("test", flag.PanicOnError)
	cfg.RegisterFlags(fs, log.NewNopLogger())
	require.NoError(t, fs.Parse(args))
	require.NoError(t, cfg.Validate(log.NewNopLogger()))

	c, err := New(cfg, prometheus.NewPedanticRegistry())
	require.NoError(t, err)

	serviceMap, err := c.ModuleManager.InitModuleServices(cfg.Target...)
	require.NoError(t, err)
	require.NotNil(t, serviceMap)

	servs := slices.Collect(maps.Values(serviceMap))
	sm, err := services.NewManager(servs...)
	require.NoError(t, err)

	assert.NoError(t, sm.StartAsync(t.Context()))
	t.Cleanup(sm.StopAsync)

	{
		// One metric
		res, err := http.Get(fmt.Sprintf("http://%s/metrics?name[]=go_info", c.Server.HTTPListenAddr()))
		require.NoError(t, err)
		defer res.Body.Close()
		assert.Equal(t, http.StatusOK, res.StatusCode)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		assert.Contains(t, string(body), "go_info")
		assert.NotContains(t, string(body), "deprecated_flags_inuse_total")
		require.Equal(t, 1, strings.Count(string(body), "HELP"))
	}

	{
		// Two metrics
		res, err := http.Get(fmt.Sprintf("http://%s/metrics?name[]=go_info&name[]=deprecated_flags_inuse_total", c.Server.HTTPListenAddr()))
		require.NoError(t, err)
		defer res.Body.Close()
		assert.Equal(t, http.StatusOK, res.StatusCode)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		assert.Contains(t, string(body), "go_info")
		assert.Contains(t, string(body), "deprecated_flags_inuse_total")
		assert.NotContains(t, string(body), "go_gc_duration_seconds")
		require.Equal(t, 2, strings.Count(string(body), "HELP"))
	}
}

func TestMetricsEndpoint_OpenMetricsTextCreatedSamples(t *testing.T) {
	for _, tc := range []struct {
		name        string
		args        []string
		mediaType   string
		version     string
		wantCreated bool
	}{
		{name: "default openmetrics", mediaType: "application/openmetrics-text", version: "1.0.0"},
		{name: "enabled openmetrics", args: []string{"-server.enable-open-metrics-text-created-samples=true"}, mediaType: "application/openmetrics-text", version: "1.0.0", wantCreated: true},
		{name: "default prometheus", mediaType: "text/plain", version: "0.0.4"},
		{name: "enabled prometheus", args: []string{"-server.enable-open-metrics-text-created-samples=true"}, mediaType: "text/plain", version: "0.0.4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg Config
			fs := flag.NewFlagSet(t.Name(), flag.ContinueOnError)
			cfg.RegisterFlags(fs, log.NewNopLogger())
			args := append([]string{
				"-target=" + OverridesExporter,
				"-server.http-listen-address=127.0.0.1",
				"-server.grpc-listen-address=127.0.0.1",
				"-server.http-listen-port=0",
				"-server.grpc-listen-port=0",
			}, tc.args...)
			require.NoError(t, fs.Parse(args))
			require.NoError(t, cfg.Validate(log.NewNopLogger()))

			reg := prometheus.NewPedanticRegistry()
			cfg.Server.Gatherer = reg
			counter := promauto.With(reg).NewCounter(prometheus.CounterOpts{
				Name: "test_requests_total",
				Help: "Requests used to test metrics exposition.",
			})
			counter.Add(7)

			c, err := New(cfg, reg)
			require.NoError(t, err)
			serviceMap, err := c.ModuleManager.InitModuleServices(cfg.Target...)
			require.NoError(t, err)
			sm, err := services.NewManager(slices.Collect(maps.Values(serviceMap))...)
			require.NoError(t, err)
			require.NoError(t, sm.StartAsync(t.Context()))
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
				defer cancel()
				require.NoError(t, services.StopManagerAndAwaitStopped(ctx, sm))
			})
			require.NoError(t, sm.AwaitHealthy(t.Context()))

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+c.Server.HTTPListenAddr().String()+"/metrics", nil)
			require.NoError(t, err)
			req.Header.Set("Accept", tc.mediaType+"; version="+tc.version)
			res, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer func() { require.NoError(t, res.Body.Close()) }()
			require.Equal(t, http.StatusOK, res.StatusCode)

			mediaType, params, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
			require.NoError(t, err)
			assert.Equal(t, tc.mediaType, mediaType)
			assert.Equal(t, tc.version, params["version"])
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)

			samples := make(map[string]float64)
			for _, line := range strings.Split(string(body), "\n") {
				fields := strings.Fields(line)
				if len(fields) == 0 || (fields[0] != "test_requests_total" && fields[0] != "test_requests_created") {
					continue
				}
				require.Len(t, fields, 2)
				value, err := strconv.ParseFloat(fields[1], 64)
				require.NoError(t, err)
				require.NotContains(t, samples, fields[0], "duplicate sample")
				samples[fields[0]] = value
			}
			require.Contains(t, samples, "test_requests_total")
			assert.Equal(t, 7.0, samples["test_requests_total"])
			created, hasCreated := samples["test_requests_created"]
			require.Equal(t, tc.wantCreated, hasCreated)
			if tc.wantCreated {
				assert.Greater(t, created, 0.0)
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name           string
		getTestConfig  func() *Config
		expectedError  error
		expectAnyError bool
	}{
		{
			name: "should pass validation if the http prefix is empty",
			getTestConfig: func() *Config {
				return newDefaultConfig()
			},
			expectedError: nil,
		},
		{
			name: "S3: should fail if bucket name is shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "S3: should fail if storage prefixes overlap between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				cfg.BlocksStorage.Bucket.StoragePrefix = "team-a"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a/mimir_alertmanager"
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "S3: should pass if storage prefixes are sibling subpaths",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				cfg.BlocksStorage.Bucket.StoragePrefix = "team-a/mimir_blocks"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a/mimir_alertmanager"
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "S3: should fail if storage prefixes are nested between ruler and alertmanager storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.RulerStorage.Config, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				cfg.RulerStorage.StoragePrefix = "team-a"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a/rules"
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "S3: should fail if storage prefixes are nested between storages of modules that aren't enabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("distributor")

				for _, bucketCfg := range []*bucket.Config{&cfg.RulerStorage.Config, &cfg.UsageTracker.SnapshotsStorage} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				cfg.RulerStorage.StoragePrefix = "team-a/rules"
				cfg.UsageTracker.SnapshotsStorage.StoragePrefix = "team-a"
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "S3: should pass if ruler and alertmanager storage use the same storage prefix",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.RulerStorage.Config, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
					bucketCfg.StoragePrefix = "team-a/mimir"
				}
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "S3: should pass if ruler and alertmanager storage prefixes are nested in different buckets",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.RulerStorage.Config, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.Region = "r1"
				}
				cfg.RulerStorage.S3.BucketName = "b1"
				cfg.RulerStorage.StoragePrefix = "team-a"
				cfg.AlertmanagerStorage.S3.BucketName = "b2"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a/rules"
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "GCS: should fail if bucket name is shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.GCS
					bucketCfg.GCS.BucketName = "b1"
				}
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "Azure: should fail if container and account names are shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.Azure
					bucketCfg.Azure.ContainerName = "c1"
					bucketCfg.Azure.StorageAccountName = "sa1"
				}
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "Azure: should pass if only container name is shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for i, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.Azure
					bucketCfg.Azure.ContainerName = "c1"
					bucketCfg.Azure.StorageAccountName = fmt.Sprintf("sa%d", i)
				}
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "Swift: should fail if container and project names are shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.Swift
					bucketCfg.Swift.ContainerName = "c1"
					bucketCfg.Swift.ProjectName = "p1"
				}
				return cfg
			},
			expectedError: errInvalidBucketConfig,
		},
		{
			name: "Swift: should pass if only container name is shared between alertmanager and blocks storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for i, bucketCfg := range []*bucket.Config{&cfg.BlocksStorage.Bucket, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.Swift
					bucketCfg.Swift.ContainerName = "c1"
					bucketCfg.Swift.ProjectName = fmt.Sprintf("p%d", i)
				}
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "Alertmanager: should ignore invalid alertmanager configuration when alertmanager is not running",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all")

				cfg.Alertmanager.ShardingRing.ZoneAwarenessEnabled = true
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "Alertmanager: should fail with invalid alertmanager configuration when alertmanager is not running",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				cfg.Alertmanager.ShardingRing.ZoneAwarenessEnabled = true
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "S3: should pass if bucket name is shared between alertmanager and ruler storage because they already use separate prefixes (rules/ and alerts/)",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")

				for _, bucketCfg := range []*bucket.Config{&cfg.RulerStorage.Config, &cfg.AlertmanagerStorage.Config} {
					bucketCfg.Backend = bucket.S3
					bucketCfg.S3.BucketName = "b1"
					bucketCfg.S3.Region = "r1"
				}
				return cfg
			},
			expectedError: nil,
		},
		{
			name: "should fail if querier timeout is bigger than http server timeout",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("all,alertmanager")
				cfg.Querier.EngineConfig.Timeout = cfg.Server.HTTPServerWriteTimeout + time.Second

				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fails if push api disabled in ingester, and the ingester isn't running with ingest storage",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("ingester")
				cfg.Ingester.PushGrpcMethodEnabled = false
				cfg.IngestStorage.Enabled = false

				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if ingester ring is misconfigured with spread-minimizing token generation strategy when target is ingester",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("ingester")
				cfg.Ingester.IngesterRing.InstanceID = "" // empty string is not a valid instance-id
				cfg.Ingester.IngesterRing.InstanceZone = "zone-1"
				cfg.Ingester.IngesterRing.SpreadMinimizingZones = []string{"zone-1", "zone-2"}
				cfg.Ingester.IngesterRing.TokenGenerationStrategy = "spread-minimizing"

				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass if ingester ring is misconfigured with spread-minimizing token generation strategy when target is not ingester",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				_ = cfg.Target.Set("distributor")
				cfg.Ingester.IngesterRing.InstanceID = "" // empty string is not a valid instance-id
				cfg.Ingester.IngesterRing.InstanceZone = "zone-1"
				cfg.Ingester.IngesterRing.SpreadMinimizingZones = []string{"zone-1", "zone-2"}
				cfg.Ingester.IngesterRing.TokenGenerationStrategy = "spread-minimizing"

				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should fail if compartments are enabled but ingest storage is disabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.IngestStorage.Enabled = false
				cfg.Compartments.Enabled = true
				cfg.Compartments.Read.NumCompartments = 2
				cfg.Compartments.Write.NumCompartments = 2
				cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest-compartment-<read-compartment-id>"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if compartments are enabled together with ingest storage distributor-send-to-ingesters",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.IngestStorage.Enabled = true
				cfg.IngestStorage.Migration.DistributorSendToIngestersEnabled = true
				cfg.Compartments.Enabled = true
				cfg.Compartments.Read.NumCompartments = 2
				cfg.Compartments.Write.NumCompartments = 2
				cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest-compartment-<read-compartment-id>"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if ingester read compartment ID is non-zero when compartments are disabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.Compartments.Enabled = false
				cfg.Ingester.ReadCompartmentID = 1
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if Kafka compartment overrides are set when compartments are disabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.Compartments.Enabled = false
				cfg.IngestStorage.KafkaConfig.Overrides.ReadCompartment0Topic = "ingest"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass with a valid compartments configuration",
			getTestConfig: func() *Config {
				return validCompartmentsConfig()
			},
			expectAnyError: false,
		},
		{
			name: "should fail if compartments are enabled but the Kafka topic is not parameterised by read compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass if only the ingester is enabled and the Kafka topic uses an explicit read compartment instead of the placeholder",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest-rc-0"
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should fail if the ingester is enabled with more than one write compartment but the Kafka address is not parameterised by write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"localhost:9092"}
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if the ingester is enabled with more than one write compartment but only some of the Kafka addresses are parameterised by write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"kafka-wc-<write-compartment-id>:9092", "localhost:9092"}
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass if there is a single write compartment and the Kafka address is not parameterised by write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Compartments.Write.NumCompartments = 1
				cfg.Distributor.WriteCompartmentID = 0
				cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"localhost:9092"}
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should pass if the ingester is not enabled and the Kafka address is not parameterised by write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{Distributor}
				cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"localhost:9092"}
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should fail if the query-frontend is enabled but the Kafka topic is not parameterised by read compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{QueryFrontend}
				cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if the query-frontend is enabled with more than one write compartment but the Kafka address is not parameterised by write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{QueryFrontend}
				cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"localhost:9092"}
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass if compartments and the distributor are enabled with Kafka topic auto-creation on",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.IngestStorage.KafkaConfig.AutoCreateTopicEnabled = true
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should fail if compartments are enabled but the blocks bucket name is not parameterised by read compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/data/blocks"
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if blocks bucket name mappings are set but compartments are disabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.BlocksStorage.BucketNameMappings = flagext.StringSliceCSV{"/data/blocks-rc-0:/data/blocks"}
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should pass if blocks bucket name mappings are set and compartments are enabled",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.BlocksStorage.BucketNameMappings = flagext.StringSliceCSV{"/data/blocks-rc-0:/data/blocks"}
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should pass if only the store-gateway is enabled and the blocks bucket name is explicit",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{StoreGateway}
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/data/blocks-rc-0"
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should pass if the ruler is enabled and the blocks bucket name is not parameterised, since the ruler queries via remote rule evaluation",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Target = flagext.StringSliceCSV{Ruler}
				cfg.Ruler.QueryFrontend.Address = "dns:///query-frontend:9095"
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/data/blocks"
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should pass with the offset catalogue enabled together with more than one write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Compartments.Write.NumCompartments = 2
				cfg.BlocksStorage.TSDB.OffsetCatalogue.Enabled = true
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should pass with the offset catalogue enabled together with a single write compartment",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Compartments.Write.NumCompartments = 1
				cfg.Distributor.WriteCompartmentID = 0
				cfg.BlocksStorage.TSDB.OffsetCatalogue.Enabled = true
				return cfg
			},
			expectAnyError: false,
		},
		{
			name: "should fail if distributor write compartment ID is out of range",
			getTestConfig: func() *Config {
				cfg := validCompartmentsConfig()
				cfg.Distributor.WriteCompartmentID = cfg.Compartments.Write.NumCompartments
				return cfg
			},
			expectAnyError: true,
		},
		{
			name: "should fail if distributor write compartment ID is non-zero when compartments are disabled",
			getTestConfig: func() *Config {
				cfg := newDefaultConfig()
				cfg.Compartments.Enabled = false
				cfg.Distributor.WriteCompartmentID = 1
				return cfg
			},
			expectAnyError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.getTestConfig().Validate(log.NewNopLogger())
			if tc.expectAnyError {
				require.Error(t, err)
			} else if tc.expectedError != nil {
				require.ErrorIs(t, err, tc.expectedError)
			} else {
				require.NoError(t, err)
			}
		})
	}

	t.Run("openmetrics text created samples", func(t *testing.T) {
		for _, tc := range []struct {
			name                    string
			registerInstrumentation bool
			enableCreatedSamples    bool
			wantErr                 bool
		}{
			{name: "both disabled"},
			{name: "instrumentation only", registerInstrumentation: true},
			{name: "both enabled", registerInstrumentation: true, enableCreatedSamples: true},
			{name: "created samples without instrumentation", enableCreatedSamples: true, wantErr: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := newDefaultConfig()
				cfg.Server.RegisterInstrumentation = tc.registerInstrumentation
				cfg.Server.EnableOpenMetricsTextCreatedSamples = tc.enableCreatedSamples
				err := cfg.Validate(log.NewNopLogger())
				if tc.wantErr {
					require.EqualError(t, err, "server.enable-open-metrics-text-created-samples can only be used if server.register-instrumentation is set to true")
				} else {
					require.NoError(t, err)
				}
			})
		}
	})
}

func TestStoragePrefixesOverlap(t *testing.T) {
	testCases := map[string]struct {
		first    string
		second   string
		expected bool
	}{
		"equal prefixes":         {first: "team-a/mimir", second: "team-a/mimir", expected: true},
		"first prefix is parent": {first: "team-a", second: "team-a/mimir", expected: true},
		"second prefix is parent": {
			first: "team-a/mimir", second: "team-a", expected: true,
		},
		"sibling prefixes":       {first: "team-a/blocks", second: "team-a/ruler", expected: false},
		"similar segment names":  {first: "team-a", second: "team-alerts", expected: false},
		"empty and named prefix": {first: "", second: "team-a", expected: false},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, storagePrefixesOverlap(tc.first, tc.second))
		})
	}
}

// validCompartmentsConfig returns a config with a valid compartments setup (compartments and ingest
// storage enabled, a read-compartment-templated topic, and two read and write compartments).
func validCompartmentsConfig() *Config {
	cfg := newDefaultConfig()
	cfg.IngestStorage.Enabled = true
	cfg.IngestStorage.KafkaConfig.Address = flagext.StringSliceCSV{"kafka-wc-<write-compartment-id>:9092"}
	cfg.IngestStorage.KafkaConfig.Topic = "mimir-ingest-rc-<read-compartment-id>"
	cfg.IngestStorage.KafkaConfig.AutoCreateTopicEnabled = false
	cfg.Compartments.Enabled = true
	cfg.Compartments.Read.NumCompartments = 2
	cfg.Compartments.Write.NumCompartments = 2
	cfg.Distributor.WriteCompartmentID = 1
	cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
	cfg.BlocksStorage.Bucket.Filesystem.Directory = "/data/blocks-rc-<read-compartment-id>"
	return cfg
}

func TestConfig_ValidateLimits(t *testing.T) {
	for _, tc := range []struct {
		name         string
		testConfig   *Config
		limitsConfig validation.Limits
		hasError     bool
	}{
		{
			name:         "default configs should pass validation",
			testConfig:   newDefaultConfig(),
			limitsConfig: newDefaultConfig().LimitsConfig,
		},
		{
			name: "non overlapping query-store-after and query-ingesters-within should return error",
			testConfig: func() *Config {
				c := newDefaultConfig()
				c.Querier.QueryStoreAfter = time.Hour
				return c
			}(),
			limitsConfig: func() validation.Limits {
				limits := newDefaultConfig().LimitsConfig
				limits.QueryIngestersWithin = model.Duration(time.Minute)
				return limits
			}(),
			hasError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.testConfig.ValidateLimits(&tc.limitsConfig)
			if tc.hasError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestConfig_validateFilesystemPaths(t *testing.T) {
	cwd, err := os.Getwd()
	require.NoError(t, err)

	tests := map[string]struct {
		setup       func(cfg *Config)
		expectedErr string
	}{
		"should succeed with the default configuration": {
			setup: func(*Config) {},
		},
		"should fail if ruler and alertmanager filesystem backends use nested storage prefixes in the same directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ruler, AlertManager}
				cfg.RulerStorage.Backend = bucket.Filesystem
				cfg.RulerStorage.Filesystem.Directory = "/path/to/storage"
				cfg.RulerStorage.StoragePrefix = "team-a"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/storage"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a/rules"
			},
			expectedErr: `the configured ruler storage filesystem directory "/path/to/storage" cannot overlap with the configured alertmanager storage filesystem directory "/path/to/storage"`,
		},
		"should fail if compactor data directory is a subdirectory of usage-tracker snapshots storage prefix": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{UsageTracker, Compactor}
				cfg.Compactor.DataDir = "/path/to/storage/team-a/compactor"
				cfg.UsageTracker.SnapshotsStorage.Backend = bucket.Filesystem
				cfg.UsageTracker.SnapshotsStorage.Filesystem.Directory = "/path/to/storage"
				cfg.UsageTracker.SnapshotsStorage.StoragePrefix = "team-a"
			},
			expectedErr: `the configured compactor data directory "/path/to/storage/team-a/compactor" cannot overlap with the configured usage tracker snapshot storage filesystem directory "/path/to/storage"`,
		},
		"should succeed if compactor data directory is outside usage-tracker snapshots storage prefix": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{UsageTracker, Compactor}
				cfg.Compactor.DataDir = "/path/to/storage/usage-tracker-snapshots"
				cfg.UsageTracker.SnapshotsStorage.Backend = bucket.Filesystem
				cfg.UsageTracker.SnapshotsStorage.Filesystem.Directory = "/path/to/storage"
				cfg.UsageTracker.SnapshotsStorage.StoragePrefix = "team-a"
			},
		},
		"should succeed if ruler and alertmanager filesystem backends use the same storage prefix in the same directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ruler, AlertManager}
				cfg.RulerStorage.Backend = bucket.Filesystem
				cfg.RulerStorage.Filesystem.Directory = "/path/to/storage"
				cfg.RulerStorage.StoragePrefix = "team-a"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/storage"
				cfg.AlertmanagerStorage.StoragePrefix = "team-a"
			},
		},
		"should fail if alertmanager filesystem backend directory is equal to alertmanager data directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.Alertmanager.DataDir = "/path/to/alertmanager"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/alertmanager/"
			},
			expectedErr: `the configured alertmanager data directory "/path/to/alertmanager" cannot overlap with the configured alertmanager storage filesystem directory "/path/to/alertmanager/"`,
		},
		"should fail if alertmanager filesystem backend directory is a subdirectory of alertmanager data directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.Alertmanager.DataDir = "/path/to/alertmanager"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/alertmanager/subdir"
			},
			expectedErr: `the configured alertmanager data directory "/path/to/alertmanager" cannot overlap with the configured alertmanager storage filesystem directory "/path/to/alertmanager/subdir"`,
		},
		"should fail if alertmanager data directory is a subdirectory of alertmanager filesystem backend directory, and matches with the prefix used to store alerts": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.Alertmanager.DataDir = "/path/to/alertmanager/alerts"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/alertmanager"
			},
			expectedErr: `the configured alertmanager data directory "/path/to/alertmanager/alerts" cannot overlap with the configured alertmanager storage filesystem directory "/path/to/alertmanager"`,
		},
		"should succeed if alertmanager data directory is a subdirectory of alertmanager filesystem backend directory, but doesn't match with the prefix used to store alerts": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.Alertmanager.DataDir = "/path/to/alertmanager/data"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/path/to/alertmanager"
			},
		},
		"should fail if alertmanager data directory (relative) is a subdirectory of alertmanager filesystem backend directory (absolute), and matches with the prefix used to store alertmanager config": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.Alertmanager.DataDir = "./data/alertmanager"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = filepath.Join(cwd, "data")
			},
			expectedErr: fmt.Sprintf(`the configured alertmanager data directory "./data/alertmanager" cannot overlap with the configured alertmanager storage filesystem directory "%s"`, filepath.Join(cwd, "data")),
		},
		"should fail if ruler filesystem backend directory is equal to ruler data directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ruler}
				cfg.Ruler.RulePath = "/path/to/ruler"
				cfg.RulerStorage.Backend = bucket.Filesystem
				cfg.RulerStorage.Filesystem.Directory = "/path/to/ruler/"
			},
			expectedErr: `the configured ruler data directory "/path/to/ruler" cannot overlap with the configured ruler storage filesystem directory "/path/to/ruler/"`,
		},
		"should fail if store-gateway and compactor data directory overlap": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{StoreGateway, Compactor}
				cfg.BlocksStorage.BucketStore.SyncDir = "/path/to/data"
				cfg.Compactor.DataDir = "/path/to/data/compactor"
			},
			expectedErr: `the configured bucket store sync directory "/path/to/data" cannot overlap with the configured compactor data directory "/path/to/data/compactor"`,
		},
		"should succeed if store-gateway and compactor data directory overlap, but it's running only the store-gateway": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{StoreGateway}
				cfg.BlocksStorage.BucketStore.SyncDir = "/path/to/data"
				cfg.Compactor.DataDir = "/path/to/data/compactor"
			},
		},
		"should fail if tsdb directory and blocks storage filesystem directory overlap": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "/path/to/data"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/path/to/data/blocks"
			},
			expectedErr: `the configured blocks storage filesystem directory "/path/to/data/blocks" cannot overlap with the configured tsdb directory "/path/to/data"`,
		},
		"should succeed if tsdb directory and blocks storage filesystem directory overlap, but blocks storage has prefix configured": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "/path/to/data/tsdb"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem

				// The storage directory itself overlaps with TSDB data directory,
				// but it doesn't if you also apply the prefix.
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/path/to/data"
				cfg.BlocksStorage.Bucket.StoragePrefix = "blocks"
			},
		},
		"should succeed if tsdb directory and blocks storage filesystem directory don't overlap": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "/path/to/data/tsdb"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/path/to/data/blocks"
			},
		},
		"should succeed if tsdb directory and blocks storage filesystem directory don't overlap and one has the same prefix of the other one": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "/path/to/data"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/path/to/data-blocks"
			},
		},
		"should succeed if tsdb directory and blocks storage filesystem directory don't overlap and they're both root directories": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "/data"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "/data-blocks"
			},
		},
		"should succeed if tsdb directory and blocks storage filesystem directory don't overlap and they're both child of the same directory": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{Ingester}
				cfg.BlocksStorage.TSDB.Dir = "./data"
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "./data-blocks"
			},
		},
		"should succeed if blocks storage filesystem directory overlaps with alertmanager data directory, but we're running alertmanager in microservices mode": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{AlertManager}
				cfg.BlocksStorage.Bucket.Backend = bucket.Filesystem
				cfg.BlocksStorage.Bucket.Filesystem.Directory = "blocks"
				cfg.AlertmanagerStorage.Backend = bucket.Filesystem
				cfg.AlertmanagerStorage.Filesystem.Directory = "/data/alertmanager"
				cfg.Alertmanager.DataDir = cwd
			},
		},
		"should fail if blocks storage filesystem directory overlaps with alertmanager data directory, and alertmanager is running along with other components": {
			setup: func(cfg *Config) {
				cfg.Target = flagext.StringSliceCSV{All, AlertManager}
				cfg.Common.Storage.Backend = bucket.Filesystem
				cfg.Common.Storage.Filesystem.Directory = "blocks"
				cfg.Alertmanager.DataDir = cwd
			},
			expectedErr: fmt.Sprintf(`the configured blocks storage filesystem directory "blocks" cannot overlap with the configured alertmanager data directory "%s"`, cwd),
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			cfg := Config{}
			flagext.DefaultValues(&cfg)
			testData.setup(&cfg)

			actualErr := cfg.validateFilesystemPaths(log.NewNopLogger())

			if testData.expectedErr != "" {
				require.Error(t, actualErr)
				require.Contains(t, actualErr.Error(), testData.expectedErr)
			} else {
				require.NoError(t, actualErr)
			}
		})
	}
}

func TestIsAbsPathOverlapping(t *testing.T) {
	tests := []struct {
		first    string
		second   string
		expected bool
	}{
		{
			first:    "/",
			second:   "/",
			expected: true,
		},
		{
			first:    "/data",
			second:   "/",
			expected: true,
		},
		{
			first:    "/",
			second:   "/data",
			expected: true,
		},
		{
			first:    "/",
			second:   "/data/tsdb",
			expected: true,
		},
		{
			first:    "/data/tsdb",
			second:   "/",
			expected: true,
		},
		{
			first:    "/data",
			second:   "/data-more",
			expected: false,
		},
		{
			first:    "/path/to/data",
			second:   "/path/to/data",
			expected: true,
		},
		{
			first:    "/path/to/data",
			second:   "/path/to/data/more",
			expected: true,
		},
		{
			first:    "/path/to/data",
			second:   "/path/to/data-more",
			expected: false,
		},
		{
			first:    "/path/to/data",
			second:   "/path/to/more/data",
			expected: false,
		},
		// Paths at different depths where one is a string prefix of the other
		// but NOT a path ancestor (regression test for path boundary check).
		{
			first:    "/data/tsdb",
			second:   "/data/tsdb-compactor/cache",
			expected: false,
		},
		{
			first:    "/data/tsdb-compactor/cache",
			second:   "/data/tsdb",
			expected: false,
		},
		{
			first:    "/data/tsdb",
			second:   "/data/tsdb/wal",
			expected: true,
		},
	}

	for _, testData := range tests {
		t.Run(fmt.Sprintf("check if %q overlaps %q", testData.first, testData.second), func(t *testing.T) {
			assert.Equal(t, testData.expected, isAbsPathOverlapping(testData.first, testData.second))
		})
	}
}

func TestGrpcAuthMiddleware(t *testing.T) {
	cfg := Config{
		MultitenancyEnabled: true, // We must enable this to enable Auth middleware for gRPC server.
		Server:              getServerConfig(t, dslog.LogfmtFormat, "debug"),
		Target:              []string{API}, // Something innocent that doesn't require much config.
	}

	msch := &mockGrpcServiceHandler{}
	ctx := context.Background()

	// Setup server, using Mimir config. This includes authentication middleware.
	{
		c, err := New(cfg, prometheus.NewPedanticRegistry())
		require.NoError(t, err)

		serv, err := c.initServer()
		require.NoError(t, err)

		schedulerpb.RegisterSchedulerForQuerierServer(c.Server.GRPC, msch)
		ruler.RegisterRulerServer(c.Server.GRPC, msch)

		require.NoError(t, services.StartAndAwaitRunning(ctx, serv))
		defer func() {
			require.NoError(t, services.StopAndAwaitTerminated(ctx, serv))
		}()
	}

	// nolint:staticcheck // grpc.Dial() has been deprecated; we'll address it before upgrading to gRPC 2.
	conn, err := grpc.Dial(net.JoinHostPort(cfg.Server.GRPCListenAddress, strconv.Itoa(cfg.Server.GRPCListenPort)), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, conn.Close())
	}()

	{
		// Verify that we can call schedulerClient.NotifyQuerierShutdown without user in the context, and we don't get any error.
		require.False(t, msch.querierShutdownCalled.Load())
		schedulerClient := schedulerpb.NewSchedulerForQuerierClient(conn)
		_, err = schedulerClient.NotifyQuerierShutdown(ctx, &schedulerpb.NotifyQuerierShutdownRequest{QuerierID: "random-querier-id"})
		require.NoError(t, err)
		require.True(t, msch.querierShutdownCalled.Load())
	}
	{
		// Verify that we can call rulerClient.SyncRules without user in the context, and we don't get any error.
		require.False(t, msch.rulerSyncRulesCalled.Load())
		rulerClient := ruler.NewRulerClient(conn)
		_, err = rulerClient.SyncRules(ctx, &ruler.SyncRulesRequest{UserIds: []string{"random-user-id"}})
		require.NoError(t, err)
		require.True(t, msch.rulerSyncRulesCalled.Load())
	}
}

func TestFlagDefaults(t *testing.T) {
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	c := Config{}

	f := flag.NewFlagSet("test", flag.PanicOnError)
	c.RegisterFlags(f, log.NewNopLogger())

	buf := bytes.Buffer{}

	f.SetOutput(&buf)
	f.PrintDefaults()

	const delim = '\n'

	minTimeChecked := false
	pingWithoutStreamChecked := false
	compressionAlgoChecked := false
	for {
		line, err := buf.ReadString(delim)
		if errors.Is(err, io.EOF) {
			break
		}

		require.NoError(t, err)

		if strings.Contains(line, "-server.grpc.keepalive.min-time-between-pings") {
			nextLine, err := buf.ReadString(delim)
			require.NoError(t, err)
			assert.Contains(t, nextLine, "(default 10s)")
			minTimeChecked = true
		}

		if strings.Contains(line, "-server.grpc.keepalive.ping-without-stream-allowed") {
			nextLine, err := buf.ReadString(delim)
			require.NoError(t, err)
			assert.Contains(t, nextLine, "(default true)")
			pingWithoutStreamChecked = true
		}

		if strings.Contains(line, "-memberlist.compression-algorithm") {
			nextLine, err := buf.ReadString(delim)
			require.NoError(t, err)
			assert.Contains(t, nextLine, `(default "lzw")`)
			compressionAlgoChecked = true
		}
	}

	require.True(t, minTimeChecked)
	require.True(t, pingWithoutStreamChecked)
	require.True(t, compressionAlgoChecked)

	require.Equal(t, true, c.Server.GRPCServerPingWithoutStreamAllowed)
	require.Equal(t, 10*time.Second, c.Server.GRPCServerMinTimeBetweenPings)
}

func TestOnlyValidRuntimeConfigIsLoaded(t *testing.T) {
	dir := t.TempDir()
	loadPath := filepath.Join(dir, "test")

	userID := "12345"

	initialValidConfig := `
overrides:
  '12345':
    query_ingesters_within: 15h
`
	err := os.WriteFile(loadPath, []byte(initialValidConfig), 0600)
	require.NoError(t, err)

	cfg := Config{}
	flagext.DefaultValues(&cfg)

	cfg.Target = []string{Overrides}

	cfg.RuntimeConfig.LoadPath = []string{loadPath}
	cfg.RuntimeConfig.ReloadPeriod = 100 * time.Millisecond
	cfg.Querier.QueryStoreAfter = 12 * time.Hour
	cfg.LimitsConfig.QueryIngestersWithin = model.Duration(13 * time.Hour)

	registry := prometheus.NewPedanticRegistry()
	c, err := New(cfg, registry)
	require.NoError(t, err)

	// init services
	sm, err := c.ModuleManager.InitModuleServices(cfg.Target...)
	require.NoError(t, err)
	defer c.Server.Stop()

	servs := []services.Service(nil)
	for _, s := range sm {
		servs = append(servs, s)
	}
	m, err := services.NewManager(servs...)
	require.NoError(t, err)

	// before the services start, all users have the default limits
	duration := c.Overrides.QueryIngestersWithin(userID)
	require.Equal(t, cfg.LimitsConfig.QueryIngestersWithin, model.Duration(duration))

	// start services
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	require.NoError(t, m.StartAsync(ctx))
	require.NoError(t, m.AwaitHealthy(ctx))

	// the runtime config is now loaded, so the content of initialValidConfig will be used
	duration = c.Overrides.QueryIngestersWithin(userID)
	require.Equal(t, 15*time.Hour, duration)

	// check load is successful via metric
	metrics, err := dskit_metrics.NewMetricFamilyMapFromGatherer(registry)
	require.NoError(t, err)
	metric := metrics["cortex_runtime_config_last_reload_successful"].Metric[0]
	require.NotNil(t, metric.Gauge.Value)
	require.Equal(t, 1., metric.Gauge.GetValue())

	// write invalid config with query_ingesters_with < query_store_after
	configYAML2 := `
overrides:
  '12345':
    query_ingesters_within: 2h
`
	err = os.WriteFile(loadPath, []byte(configYAML2), 0600)
	require.NoError(t, err)

	// wait sufficient time for new runtime config to be loaded
	time.Sleep(cfg.RuntimeConfig.ReloadPeriod * 2)

	// invalid config is ignored, still using initialValidConfig
	duration = c.Overrides.QueryIngestersWithin(userID)
	require.Equal(t, 15*time.Hour, duration)

	// check load was unsuccessful via metric
	metrics, err = dskit_metrics.NewMetricFamilyMapFromGatherer(registry)
	require.NoError(t, err)
	metric = metrics["cortex_runtime_config_last_reload_successful"].Metric[0]
	require.NotNil(t, metric.Gauge.Value)
	require.Equal(t, 0., metric.Gauge.GetValue())

	// write a new valid config
	anotherValidConfig := `
overrides:
  '12345':
    query_ingesters_within: 20h
`
	err = os.WriteFile(loadPath, []byte(anotherValidConfig), 0600)
	require.NoError(t, err)

	// wait sufficient time for new runtime config to be loaded
	time.Sleep(cfg.RuntimeConfig.ReloadPeriod * 2)

	// check config has been updated to anotherValidConfig
	duration = c.Overrides.QueryIngestersWithin(userID)
	require.Equal(t, 20*time.Hour, duration)

	// check load is successful via metric
	metrics, err = dskit_metrics.NewMetricFamilyMapFromGatherer(registry)
	require.NoError(t, err)
	metric = metrics["cortex_runtime_config_last_reload_successful"].Metric[0]
	require.NotNil(t, metric.Gauge.Value)
	require.Equal(t, 1., metric.Gauge.GetValue())
}

// Generates server config, with gRPC listening on random port.
func getServerConfig(t *testing.T, logFormat, logLevel string) server.Config {
	grpcHost, grpcPortNum := getHostnameAndRandomPort(t)
	httpHost, httpPortNum := getHostnameAndRandomPort(t)

	cfg := server.Config{
		HTTPListenAddress: httpHost,
		HTTPListenPort:    httpPortNum,

		GRPCListenAddress: grpcHost,
		GRPCListenPort:    grpcPortNum,

		GRPCServerMaxRecvMsgSize: 1024,
		LogFormat:                logFormat,
		Registerer:               prometheus.NewPedanticRegistry(),
	}
	require.NoError(t, cfg.LogLevel.Set(logLevel))
	return cfg
}

func getHostnameAndRandomPort(t *testing.T) (string, int) {
	listen, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	host, port, err := net.SplitHostPort(listen.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listen.Close())

	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)
	return host, portNum
}

func TestNewReturnsErrorOnEmptyTarget(t *testing.T) {
	args := []string{
		"-target=",
	}
	var cfg Config
	fs := flag.NewFlagSet("test", flag.PanicOnError)
	cfg.RegisterFlags(fs, log.NewNopLogger())
	require.NoError(t, fs.Parse(args))

	_, err := New(cfg, prometheus.NewPedanticRegistry())
	require.Error(t, err)
	require.Contains(t, err.Error(), "no target module specified")
}

type mockGrpcServiceHandler struct {
	querierShutdownCalled atomic.Bool
	rulerSyncRulesCalled  atomic.Bool
}

func (m *mockGrpcServiceHandler) NotifyQuerierShutdown(_ context.Context, _ *schedulerpb.NotifyQuerierShutdownRequest) (*schedulerpb.NotifyQuerierShutdownResponse, error) {
	m.querierShutdownCalled.Store(true)
	return &schedulerpb.NotifyQuerierShutdownResponse{}, nil
}

func (m *mockGrpcServiceHandler) SyncRules(_ context.Context, _ *ruler.SyncRulesRequest) (*ruler.SyncRulesResponse, error) {
	m.rulerSyncRulesCalled.Store(true)
	return &ruler.SyncRulesResponse{}, nil
}

func (m *mockGrpcServiceHandler) Rules(_ context.Context, _ *ruler.RulesRequest) (*ruler.RulesResponse, error) {
	return &ruler.RulesResponse{}, nil
}

func (m *mockGrpcServiceHandler) QuerierLoop(_ schedulerpb.SchedulerForQuerier_QuerierLoopServer) error {
	panic("implement me")
}
