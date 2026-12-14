// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/cortex.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	goregexp "regexp" //lint:ignore faillint the Prometheus client library requires us to pass a regexp from this package
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gorilla/mux"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/clusterutil"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/kv/memberlist"
	"github.com/grafana/dskit/modules"
	"github.com/grafana/dskit/multierror"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/runtimeconfig"
	"github.com/grafana/dskit/server"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/signals"
	"github.com/okzk/sdnotify"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/prometheus/promql"
	prom_storage "github.com/prometheus/prometheus/storage"
	"go.uber.org/atomic"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/grafana/mimir/pkg/alertmanager"
	"github.com/grafana/mimir/pkg/alertmanager/alertstore"
	alertbucketclient "github.com/grafana/mimir/pkg/alertmanager/alertstore/bucketclient"
	alertstorelocal "github.com/grafana/mimir/pkg/alertmanager/alertstore/local"
	"github.com/grafana/mimir/pkg/api"
	"github.com/grafana/mimir/pkg/blockbuilder"
	blockbuilderscheduler "github.com/grafana/mimir/pkg/blockbuilder/scheduler"
	"github.com/grafana/mimir/pkg/compactor"
	compactorscheduler "github.com/grafana/mimir/pkg/compactor/scheduler"
	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/continuoustest"
	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/distributor"
	"github.com/grafana/mimir/pkg/frontend"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/ingester"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/querier/tenantfederation"
	querier_worker "github.com/grafana/mimir/pkg/querier/worker"
	"github.com/grafana/mimir/pkg/ruler"
	"github.com/grafana/mimir/pkg/ruler/rulestore"
	rulebucketclient "github.com/grafana/mimir/pkg/ruler/rulestore/bucketclient"
	"github.com/grafana/mimir/pkg/scheduler"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storegateway"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
	"github.com/grafana/mimir/pkg/usagestats"
	"github.com/grafana/mimir/pkg/usagetracker"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/activitytracker"
	util_log "github.com/grafana/mimir/pkg/util/log"
	"github.com/grafana/mimir/pkg/util/noauth"
	"github.com/grafana/mimir/pkg/util/process"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/validation"
	"github.com/grafana/mimir/pkg/util/validation/exporter"
	"github.com/grafana/mimir/pkg/vault"
)

var errInvalidBucketConfig = errors.New("invalid bucket config")

// The design pattern for Mimir is a series of config objects, which are
// registered for command line flags, and then a series of components that
// are instantiated and composed.  Some rules of thumb:
// - Config types should only contain 'simple' types (ints, strings, urls etc).
// - Flag validation should be done by the flag; use a flag.Value where
//   appropriate.
// - Config types should map 1:1 with a component type.
// - Config types should define flags with a common prefix.
// - It's fine to nest configs within configs, but this should match the
//   nesting of components within components.
// - Limit as much is possible sharing of configuration between config types.
//   Where necessary, use a pointer for this - avoid repetition.
// - Where a nesting of components is not obvious, it's fine to pass
//   references to other components constructors to compose them.
// - First argument for a components constructor should be its matching config
//   object.

// Config is the root config for Mimir.
type Config struct {
	Target                          flagext.StringSliceCSV `yaml:"target"`
	MultitenancyEnabled             bool                   `yaml:"multitenancy_enabled"`
	NoAuthTenant                    string                 `yaml:"no_auth_tenant" category:"advanced"`
	ShutdownDelay                   time.Duration          `yaml:"shutdown_delay" category:"advanced"`
	MaxSeparateMetricsGroupsPerUser int                    `yaml:"max_separate_metrics_groups_per_user" category:"experimental"`
	EnableGoRuntimeMetrics          bool                   `yaml:"enable_go_runtime_metrics" category:"advanced"`
	PrintConfig                     bool                   `yaml:"-"`
	ApplicationName                 string                 `yaml:"-"`

	API                            api.Config                      `yaml:"api"`
	Server                         server.Config                   `yaml:"server"`
	Distributor                    distributor.Config              `yaml:"distributor"`
	Querier                        querier.Config                  `yaml:"querier"`
	IngesterClient                 client.Config                   `yaml:"ingester_client"`
	Ingester                       ingester.Config                 `yaml:"ingester"`
	LimitsConfig                   validation.Limits               `yaml:"limits"`
	Worker                         querier_worker.Config           `yaml:"frontend_worker"`
	Frontend                       frontend.CombinedFrontendConfig `yaml:"frontend"`
	IngestStorage                  ingest.Config                   `yaml:"ingest_storage"`
	Compartments                   compartments.Config             `yaml:"compartments" doc:"hidden"`
	BlockBuilder                   blockbuilder.Config             `yaml:"block_builder" doc:"hidden"`
	BlockBuilderScheduler          blockbuilderscheduler.Config    `yaml:"block_builder_scheduler" doc:"hidden"`
	BlocksStorage                  tsdb.BlocksStorageConfig        `yaml:"blocks_storage"`
	Compactor                      compactor.Config                `yaml:"compactor"`
	CompactorScheduler             compactorscheduler.Config       `yaml:"compactor_scheduler"`
	StoreGateway                   storegateway.Config             `yaml:"store_gateway"`
	TenantFederation               tenantfederation.Config         `yaml:"tenant_federation"`
	ActivityTracker                activitytracker.Config          `yaml:"activity_tracker"`
	IncludeTenantIDInProfileLabels bool                            `yaml:"include_tenant_id_in_profile_labels" category:"experimental"`
	Vault                          vault.Config                    `yaml:"vault"`

	Ruler               ruler.Config                               `yaml:"ruler"`
	RulerStorage        rulestore.Config                           `yaml:"ruler_storage"`
	Alertmanager        alertmanager.MultitenantAlertmanagerConfig `yaml:"alertmanager"`
	AlertmanagerStorage alertstore.Config                          `yaml:"alertmanager_storage"`
	RuntimeConfig       RuntimeConfigConfig                        `yaml:"runtime_config"`
	MemberlistKV        memberlist.KVConfig                        `yaml:"memberlist"`
	QueryScheduler      scheduler.Config                           `yaml:"query_scheduler"`
	UsageStats          usagestats.Config                          `yaml:"usage_stats"`
	UsageTracker        usagetracker.Config                        `yaml:"usage_tracker" doc:"hidden"`
	ContinuousTest      continuoustest.Config                      `yaml:"-"`
	OverridesExporter   exporter.Config                            `yaml:"overrides_exporter"`

	Common CommonConfig `yaml:"common"`

	TimeseriesUnmarshalCachingOptimizationEnabled bool `yaml:"timeseries_unmarshal_caching_optimization_enabled" category:"experimental"`

	CostAttributionEvictionInterval time.Duration `yaml:"cost_attribution_eviction_interval" category:"experimental"`
	CostAttributionRegistryPath     string        `yaml:"cost_attribution_registry_path" category:"experimental"`
	CostAttributionCleanupInterval  time.Duration `yaml:"cost_attribution_cleanup_interval" category:"experimental"`

	InstrumentRefLeaks mimirpb.InstrumentRefLeaksConfig `yaml:"instrument_ref_leaks" category:"experimental"`

	LabelAccessControlEnabled bool `yaml:"label_access_control_enabled" category:"experimental"`
}

// RegisterFlags registers flags.
func (c *Config) RegisterFlags(f *flag.FlagSet, logger log.Logger) {
	c.ApplicationName = "Grafana Mimir"
	c.Server.MetricsNamespace = "cortex"
	// Enable native histograms for enabled scrapers with 10% bucket growth.
	c.Server.MetricsNativeHistogramFactor = 1.1
	c.Server.ExcludeRequestInLog = true
	c.Server.DisableRequestSuccessLog = true

	// Set the default module list to 'all'
	c.Target = []string{All}

	f.Var(&c.Target, "target", "Comma-separated list of components to include in the instantiated process. "+
		"The default value 'all' includes all components that are required to form a functional Grafana Mimir instance in single-binary mode. "+
		"Use the '-modules' command line flag to get a list of available components, and to see which components are included with 'all'.")

	f.BoolVar(&c.MultitenancyEnabled, "auth.multitenancy-enabled", true, "When set to true, incoming HTTP requests must specify tenant ID in HTTP X-Scope-OrgId header. When set to false, tenant ID from -auth.no-auth-tenant is used instead.")
	f.StringVar(&c.NoAuthTenant, "auth.no-auth-tenant", "anonymous", "Tenant ID to use when multitenancy is disabled.")
	f.BoolVar(&c.LabelAccessControlEnabled, "auth.label-access-control-enabled", false, "If enabled, Mimir enforces label-based access control on metric read queries using the X-Prom-Label-Policy HTTP header.")
	f.BoolVar(&c.PrintConfig, "print.config", false, "Print the config and exit.")
	f.DurationVar(&c.ShutdownDelay, "shutdown-delay", 0, "How long to wait between SIGTERM and shutdown. After receiving SIGTERM, Mimir will report not-ready status via /ready endpoint.")
	f.IntVar(&c.MaxSeparateMetricsGroupsPerUser, "max-separate-metrics-groups-per-user", 1000, "Maximum number of groups allowed per user by which specified distributor and ingester metrics can be further separated.")
	f.BoolVar(&c.EnableGoRuntimeMetrics, "enable-go-runtime-metrics", false, "Set to true to enable all Go runtime metrics, such as go_sched_* and go_memstats_*.")
	f.BoolVar(&c.TimeseriesUnmarshalCachingOptimizationEnabled, "timeseries-unmarshal-caching-optimization-enabled", true, "Enables optimized marshaling of timeseries.")
	f.StringVar(&c.CostAttributionRegistryPath, "cost-attribution.registry-path", "", "Defines a custom path for the registry. When specified, Mimir exposes cost attribution metrics through this custom path. If not specified, cost attribution metrics aren't exposed.")
	f.DurationVar(&c.CostAttributionEvictionInterval, "cost-attribution.eviction-interval", 20*time.Minute, "Specifies how often inactive cost attributions for received and discarded sample trackers are evicted from the counter, ensuring they do not contribute to the cost attribution cardinality per user limit. This setting does not apply to active series, which are managed separately.")
	f.DurationVar(&c.CostAttributionCleanupInterval, "cost-attribution.cleanup-interval", 3*time.Minute, "Time interval at which the cost attribution cleanup process runs, ensuring inactive cost attribution entries are purged.")
	f.BoolVar(&c.IncludeTenantIDInProfileLabels, "include-tenant-id-in-profile-labels", true, "Include tenant ID in pprof labels for profiling. Currently only supported by the ingester. This can help debug performance issues for specific tenants.")

	c.API.RegisterFlags(f)
	c.registerServerFlagsWithChangedDefaultValues(f)
	c.registerMemberlistKVFlagsWithChangedDefaultValues(f)
	c.Distributor.RegisterFlags(f, logger)
	c.Querier.RegisterFlags(f, logger)
	c.IngesterClient.RegisterFlags(f)
	c.Ingester.RegisterFlags(f, logger)
	c.LimitsConfig.RegisterFlags(f)
	c.Worker.RegisterFlags(f)
	c.Frontend.RegisterFlags(f, logger)
	c.IngestStorage.RegisterFlags(f)
	c.Compartments.RegisterFlags(f)
	c.BlockBuilder.RegisterFlags(f, logger)
	c.BlockBuilderScheduler.RegisterFlags(f)
	c.BlocksStorage.RegisterFlags(f)
	c.Compactor.RegisterFlags(f, logger)
	c.CompactorScheduler.RegisterFlags(f)
	c.StoreGateway.RegisterFlags(f, logger)
	c.TenantFederation.RegisterFlags(f)
	c.Ruler.RegisterFlags(f, logger)
	c.RulerStorage.RegisterFlags(f)
	c.Vault.RegisterFlags(f)
	c.Alertmanager.RegisterFlags(f, logger)
	c.AlertmanagerStorage.RegisterFlags(f)
	c.RuntimeConfig.RegisterFlags(f)
	c.ActivityTracker.RegisterFlags(f)
	c.QueryScheduler.RegisterFlags(f, logger)
	c.UsageStats.RegisterFlags(f)
	c.UsageTracker.RegisterFlags(f, logger)
	c.ContinuousTest.RegisterFlags(f)
	c.OverridesExporter.RegisterFlags(f, logger)

	c.Common.RegisterFlags(f)

	c.InstrumentRefLeaks.RegisterFlagsWithPrefix("instrument-reference-leaks.", f)
}

func (c *Config) CommonConfigInheritance() CommonConfigInheritance {
	return CommonConfigInheritance{
		Storage: map[string]*bucket.StorageBackendConfig{
			"blocks_storage":                  &c.BlocksStorage.Bucket.StorageBackendConfig,
			"ruler_storage":                   &c.RulerStorage.StorageBackendConfig,
			"alertmanager_storage":            &c.AlertmanagerStorage.StorageBackendConfig,
			"usage_tracker_snapshots_storage": &c.UsageTracker.SnapshotsStorage.StorageBackendConfig,
		},
		ClientClusterValidation: map[string]*clusterutil.ClusterValidationConfig{
			"ingester_client":                  &c.IngesterClient.GRPCClientConfig.ClusterValidation,
			"frontend_worker_frontend_client":  &c.Worker.QueryFrontendGRPCClientConfig.ClusterValidation,
			"frontend_worker_scheduler_client": &c.Worker.QuerySchedulerGRPCClientConfig.ClusterValidation,
			"compactor_scheduler_client":       &c.Compactor.SchedulerClientConfig.GRPCClientConfig.ClusterValidation,
			"block_builder_scheduler_client":   &c.BlockBuilder.SchedulerConfig.GRPCClientConfig.ClusterValidation,
			"frontend_query_scheduler_client":  &c.Frontend.FrontendV2.GRPCClientConfig.ClusterValidation,
			"querier_store_gateway_client":     &c.Querier.StoreGatewayClient.ClusterValidation,
			"query_frontend_client":            &c.Frontend.ClusterValidationConfig,
			"scheduler_query_frontend_client":  &c.QueryScheduler.GRPCClientConfig.ClusterValidation,
			"ruler_client":                     &c.Ruler.ClientTLSConfig.ClusterValidation,
			"ruler_distributor_client":         &c.Ruler.Distributor.GRPCClientConfig.ClusterValidation,
			"ruler_query_frontend_client":      &c.Ruler.QueryFrontend.GRPCClientConfig.ClusterValidation,
			"alert_manager_client":             &c.Alertmanager.AlertmanagerClient.GRPCClientConfig.ClusterValidation,
			"usage_tracker_client":             &c.Distributor.UsageTrackerClient.GRPCClientConfig.ClusterValidation,
			"runtime_config_http_client":       &c.RuntimeConfig.HTTPClientClusterValidation,
		},
	}
}

// ConfigWithCommon should be passed to yaml.Unmarshal to properly unmarshal Common values.
// We don't implement UnmarshalYAML on Config itself because that would disallow inlining it in other configs.
type ConfigWithCommon Config

func (c *ConfigWithCommon) UnmarshalYAML(value *yaml.Node) error {
	if err := UnmarshalCommonYAML(value, (*Config)(c)); err != nil {
		return err
	}

	// Then unmarshal config in a standard way.
	// This will override previously set common values by the specific ones, if they're provided.
	// (YAML specific takes precedence over YAML common)
	return value.DecodeWithOptions((*Config)(c), yaml.DecodeOptions{KnownFields: true})
}

// Validate the mimir config and return an error if the validation
// doesn't pass
func (c *Config) Validate(log log.Logger) error {
	if c.Server.EnableOpenMetricsTextCreatedSamples && !c.Server.RegisterInstrumentation {
		return errors.New("server.enable-open-metrics-text-created-samples can only be used if server.register-instrumentation is set to true")
	}
	if err := c.validateBucketConfigs(); err != nil {
		return fmt.Errorf("%w: %s", errInvalidBucketConfig, err)
	}
	if err := c.validateFilesystemPaths(log); err != nil {
		return err
	}
	if err := c.RulerStorage.Validate(); err != nil {
		return errors.Wrap(err, "invalid rulestore config")
	}
	if err := c.Ruler.Validate(c.LimitsConfig); err != nil {
		return errors.Wrap(err, "invalid ruler config")
	}
	if err := c.IngestStorage.Validate(); err != nil {
		return errors.Wrap(err, "invalid ingest storage config")
	}
	if err := c.Compartments.Validate(); err != nil {
		return errors.Wrap(err, "invalid compartments config")
	}
	if c.Compartments.Enabled {
		if !c.IngestStorage.Enabled {
			return errors.New("compartments require ingest storage to be enabled")
		}
		if c.IngestStorage.Migration.DistributorSendToIngestersEnabled {
			return errors.New("compartments cannot be enabled together with ingest storage migration's distributor-send-to-ingesters")
		}
		// The distributor produces to every read compartment's topic, and the query-frontend monitors every
		// read compartment's topic to enforce strong read consistency, so both need the topic parameterised
		// by read compartment. An ingester consumes a single read compartment's topic, so it may use either
		// the placeholder (resolved at runtime from -ingester.read-compartment-id) or an already-resolved
		// explicit topic.
		if c.isDistributorEnabled() || c.isQueryFrontendEnabled() {
			if !strings.Contains(c.IngestStorage.KafkaConfig.Topic, compartments.ReadCompartmentIDPlaceholder) {
				return fmt.Errorf("when compartments are enabled, -ingest-storage.kafka.topic must contain the %q placeholder for the distributor and query-frontend", compartments.ReadCompartmentIDPlaceholder)
			}
		}
		// The ingester consumes its partition from every write compartment's Kafka cluster, and the
		// query-frontend monitors the last produced offsets of every write compartment's Kafka cluster,
		// both resolving each configured address per write compartment. With more than one write
		// compartment and an address without the placeholder, every compartment resolves to the same
		// cluster: the ingester would consume each partition once per write compartment and duplicate
		// samples, and the query-frontend would monitor the same cluster repeatedly. A single write
		// compartment (or other components, like the distributor, that target just one cluster) doesn't
		// need the placeholder.
		if (c.isIngesterEnabled() || c.isQueryFrontendEnabled()) && c.Compartments.Write.NumCompartments > 1 {
			for _, addr := range c.IngestStorage.KafkaConfig.Address {
				if !strings.Contains(addr, compartments.WriteCompartmentIDPlaceholder) {
					return fmt.Errorf("when compartments are enabled with more than one write compartment, every -ingest-storage.kafka.address must contain the %q placeholder for the ingester and query-frontend", compartments.WriteCompartmentIDPlaceholder)
				}
			}
		}
		// The querier resolves the read-compartment placeholder in the blocks bucket name to query each
		// read compartment's bucket, so the bucket name must carry it. Components that serve a single
		// compartment (store-gateway, compactor, block-builder, ingester) use an explicit bucket name and
		// don't need it. The ruler queries blocks only through remote rule evaluation (required with
		// compartments), so it doesn't build a local compartment-aware queryable.
		if c.isQuerierEnabled() {
			if !strings.HasSuffix(c.BlocksStorage.Bucket.BucketName(), compartments.ReadCompartmentIDPlaceholder) {
				return fmt.Errorf("when compartments are enabled, the blocks storage bucket name must end with the %q placeholder for the querier", compartments.ReadCompartmentIDPlaceholder)
			}
		}
	} else if c.IngestStorage.KafkaConfig.Overrides.Configured() {
		return errors.New("the -ingest-storage.kafka.overrides.* settings require compartments to be enabled")
	}
	if c.isIngesterEnabled() {
		if !c.IngestStorage.Enabled && !c.Ingester.PushGrpcMethodEnabled {
			return errors.New("cannot disable Push gRPC method in ingester, while ingest storage (-ingest-storage.enabled) is not enabled")
		}
	}
	if err := c.MemberlistKV.Validate(); err != nil {
		return errors.Wrap(err, "invalid memberlist config")
	}
	if err := c.BlocksStorage.Validate(c.Ingester.ActiveSeriesMetrics, c.Compartments); err != nil {
		return errors.Wrap(err, "invalid TSDB config")
	}
	if err := c.Distributor.Validate(c.LimitsConfig, c.Compartments); err != nil {
		return errors.Wrap(err, "invalid distributor config")
	}
	if err := c.Querier.Validate(); err != nil {
		return errors.Wrap(err, "invalid querier config")
	}
	if c.Querier.EngineConfig.Timeout > c.Server.HTTPServerWriteTimeout {
		return fmt.Errorf("querier timeout (%s) must be lower than or equal to HTTP server write timeout (%s)",
			c.Querier.EngineConfig.Timeout, c.Server.HTTPServerWriteTimeout)
	}
	if err := c.IngesterClient.Validate(); err != nil {
		return errors.Wrap(err, "invalid ingester_client config")
	}
	if err := c.Ingester.Validate(c.Compartments); err != nil {
		// We check for "ingester" module here because, as of today, its config has a special mode, that assumes
		// passing a unique set of per instance flags, e.g. "-ingester.ring.instance-id".
		// Such a scenario breaks the validation of other modules if those flags aren't also passed to each instance (ref
		// grafana/mimir#7822). Otherwise, log the fact and move on.
		if c.isIngesterEnabled() || !errors.Is(err, ingester.ErrSpreadMinimizingValidation) {
			return errors.Wrap(err, "invalid ingester config")
		}
		level.Debug(log).Log("msg", "ingester config is invalid; moving on because the \"ingester\" module is not in this process's targets", "err", err.Error())
	}
	if err := c.Worker.Validate(); err != nil {
		return errors.Wrap(err, "invalid frontend_worker config")
	}
	if err := c.Frontend.Validate(); err != nil {
		return errors.Wrap(err, "invalid query-frontend config")
	}
	if err := c.StoreGateway.Validate(c.LimitsConfig, c.Compartments); err != nil {
		return errors.Wrap(err, "invalid store-gateway config")
	}
	if err := c.Compactor.Validate(c.Compartments, log); err != nil {
		return errors.Wrap(err, "invalid compactor config")
	}
	if err := c.CompactorScheduler.Validate(); err != nil {
		return errors.Wrap(err, "invalid compactor-scheduler config")
	}
	if err := c.AlertmanagerStorage.Validate(); err != nil {
		return errors.Wrap(err, "invalid alertmanager storage config")
	}
	if err := c.QueryScheduler.Validate(); err != nil {
		return errors.Wrap(err, "invalid query-scheduler config")
	}
	if err := c.UsageStats.Validate(); err != nil {
		return errors.Wrap(err, "invalid usage stats config")
	}
	if c.isDistributorEnabled() {
		if err := c.UsageTracker.ValidateForClient(); err != nil {
			return errors.Wrap(err, "invalid usage-tracker config")
		}
	}
	if c.isUsageTrackerEnabled() {
		if err := c.UsageTracker.ValidateForUsageTracker(); err != nil {
			return errors.Wrap(err, "invalid usage-tracker config")
		}
	}
	if err := c.Vault.Validate(); err != nil {
		return errors.Wrap(err, "invalid vault config")
	}
	if c.isAlertManagerEnabled() {
		if err := c.Alertmanager.Validate(); err != nil {
			return errors.Wrap(err, "invalid alertmanager config")
		}
	}
	if err := c.OverridesExporter.Validate(); err != nil {
		return errors.Wrap(err, "invalid overrides-exporter config")
	}
	if err := c.InstrumentRefLeaks.Validate(); err != nil {
		return errors.Wrap(err, "invalid instrument-ref-leaks config")
	}
	if err := c.API.Validate(); err != nil {
		return errors.Wrap(err, "invalid API config")
	}

	// validate the default limits
	if err := c.ValidateLimits(&c.LimitsConfig); err != nil {
		return err
	}

	return nil
}

// ValidateLimits validates the runtime limits.
func (c *Config) ValidateLimits(limits *validation.Limits) error {
	if err := limits.BlockedQueries.Validate(); err != nil {
		return err
	}
	if err := c.Querier.ValidateLimits(*limits); err != nil {
		return errors.Wrap(err, "invalid limits config for querier")
	}
	return limits.Validate()
}

func (c *Config) isModuleExplicitlyTargeted(m string) bool {
	return slices.Contains(c.Target, m)
}

func (c *Config) isAnyModuleExplicitlyTargeted(modules ...string) bool {
	for _, m := range modules {
		if c.isModuleExplicitlyTargeted(m) {
			return true
		}
	}

	return false
}

func (c *Config) isIngesterEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, Ingester)
}

func (c *Config) isAlertManagerEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(AlertManager)
}

func (c *Config) isRulerEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, Ruler)
}

func (c *Config) shouldInitRulerStorage() bool {
	return !c.isAnyModuleExplicitlyTargeted(All) || !c.RulerStorage.IsDefaults()
}

func (c *Config) rulerRemoteWritesEnabled() bool {
	return c.Ruler.RuleEvaluationWriteEnabled && c.Ruler.Distributor.Address != ""
}

func (c *Config) rulerLocalWritesEnabled() bool {
	return c.Ruler.RuleEvaluationWriteEnabled && c.Ruler.Distributor.Address == ""
}

func (c *Config) isStoreGatewayEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, StoreGateway)
}

func (c *Config) isCompactorEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, Compactor)
}

func (c *Config) isQueryFrontendEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, QueryFrontend)
}

func (c *Config) isQuerySchedulerEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, QueryScheduler)
}

func (c *Config) isQuerierEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, Querier)
}

func (c *Config) isDistributorEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(All, Distributor)
}

func (c *Config) isUsageTrackerEnabled() bool {
	return c.isAnyModuleExplicitlyTargeted(UsageTracker)
}

func (c *Config) validateBucketConfigs() error {
	errs := multierror.New()

	// Validate alertmanager bucket config.
	if c.isAlertManagerEnabled() && c.AlertmanagerStorage.Backend != alertstorelocal.Name {
		errs.Add(errors.Wrap(validateBucketConfig(c.AlertmanagerStorage.Config, c.BlocksStorage.Bucket), "alertmanager storage"))
	}

	// Validate ruler bucket config.
	if c.isRulerEnabled() && c.RulerStorage.Backend != rulestore.BackendLocal {
		errs.Add(errors.Wrap(validateBucketConfig(c.RulerStorage.Config, c.BlocksStorage.Bucket), "ruler storage"))
	}

	// Validate usage tracker snapshots bucket config.
	if c.isUsageTrackerEnabled() && c.UsageTracker.SnapshotsStorage.Backend != bucket.Filesystem {
		errs.Add(errors.Wrap(validateBucketConfig(c.UsageTracker.SnapshotsStorage, c.BlocksStorage.Bucket), "usage-tracker snapshots storage"))
	}

	errs.Add(c.validateNestedStoragePrefixes())

	return errs.Err()
}

// validateNestedStoragePrefixes checks that the alertmanager, ruler, and usage-tracker snapshots storages don't use
// nested storage prefixes in the same bucket. These storages may share the same bucket and storage prefix, because
// each of them stores its objects under its own path, but nesting one storage prefix under another could place
// objects inside another storage's path.
//
// These storages are checked regardless of which modules are enabled, because they usually run in different
// processes. Storages that aren't used keep the default filesystem backend and aren't checked here.
func (c *Config) validateNestedStoragePrefixes() error {
	type namedBucketConfig struct {
		name string
		cfg  bucket.Config
	}

	var bucketCfgs []namedBucketConfig
	if c.AlertmanagerStorage.Backend != alertstorelocal.Name && c.AlertmanagerStorage.Backend != bucket.Filesystem {
		bucketCfgs = append(bucketCfgs, namedBucketConfig{name: "alertmanager storage", cfg: c.AlertmanagerStorage.Config})
	}
	if c.RulerStorage.Backend != rulestore.BackendLocal && c.RulerStorage.Backend != bucket.Filesystem {
		bucketCfgs = append(bucketCfgs, namedBucketConfig{name: "ruler storage", cfg: c.RulerStorage.Config})
	}
	if c.UsageTracker.SnapshotsStorage.Backend != bucket.Filesystem {
		bucketCfgs = append(bucketCfgs, namedBucketConfig{name: "usage-tracker snapshots storage", cfg: c.UsageTracker.SnapshotsStorage})
	}

	errs := multierror.New()
	for i, first := range bucketCfgs {
		for _, second := range bucketCfgs[i+1:] {
			if sameBucket(first.cfg, second.cfg) && storagePrefixesNested(first.cfg.StoragePrefix, second.cfg.StoragePrefix) {
				errs.Add(fmt.Errorf("%s and %s: storage prefixes cannot be nested within each other when using the same bucket", first.name, second.name))
			}
		}
	}
	return errs.Err()
}

func validateBucketConfig(cfg bucket.Config, blockStorageBucketCfg bucket.Config) error {
	if !sameBucket(cfg, blockStorageBucketCfg) || !storagePrefixesOverlap(cfg.StoragePrefix, blockStorageBucketCfg.StoragePrefix) {
		return nil
	}

	switch cfg.Backend {
	case bucket.S3:
		return errors.New("S3 bucket name and storage prefix cannot overlap with the ones used in blocks storage config")
	case bucket.GCS:
		return errors.New("GCS bucket name and storage prefix cannot overlap with the ones used in blocks storage config")
	case bucket.Azure:
		return errors.New("Azure container and account names and storage prefix cannot overlap with the ones used in blocks storage config")
	case bucket.Swift:
		return errors.New("Swift container and project names and storage prefix cannot overlap with the ones used in blocks storage config")
	}
	return nil
}

// sameBucket returns whether two bucket configs point to the same bucket.
func sameBucket(first, second bucket.Config) bool {
	if first.Backend != second.Backend {
		return false
	}

	switch first.Backend {
	case bucket.S3:
		return first.S3.BucketName == second.S3.BucketName
	case bucket.GCS:
		return first.GCS.BucketName == second.GCS.BucketName
	case bucket.Azure:
		return first.Azure.ContainerName == second.Azure.ContainerName && first.Azure.StorageAccountName == second.Azure.StorageAccountName
	// To keep it simple here we only check that container and project names are not the same.
	// We could also verify both configuration endpoints to determine uniqueness,
	// however different auth URLs do not imply different clusters, since a single cluster
	// may have several configured endpoints.
	case bucket.Swift:
		return first.Swift.ContainerName == second.Swift.ContainerName && first.Swift.ProjectName == second.Swift.ProjectName
	}
	return false
}

// storagePrefixesOverlap returns whether two storage prefixes are equal or one is nested within the other.
func storagePrefixesOverlap(first, second string) bool {
	return first == second || storagePrefixesNested(first, second)
}

// storagePrefixesNested returns whether one storage prefix is a strict parent path of the other.
func storagePrefixesNested(first, second string) bool {
	return strings.HasPrefix(first, second+"/") || strings.HasPrefix(second, first+"/")
}

// validateFilesystemPaths checks all configured filesystem paths and return error if it finds two of them
// overlapping (Mimir expects all filesystem paths to not overlap).
func (c *Config) validateFilesystemPaths(logger log.Logger) error {
	type pathConfig struct {
		name       string
		cfgValue   string
		checkValue string
	}

	var paths []pathConfig

	// Blocks storage (check only for components using it).
	if (c.isIngesterEnabled() || c.isQuerierEnabled() || c.isStoreGatewayEnabled() || c.isCompactorEnabled() || c.isRulerEnabled()) && c.BlocksStorage.Bucket.Backend == bucket.Filesystem {
		// Add the optional prefix to the path, because that's the actual location where blocks will be stored.
		paths = append(paths, pathConfig{
			name:       "blocks storage filesystem directory",
			cfgValue:   c.BlocksStorage.Bucket.Filesystem.Directory,
			checkValue: filepath.Join(c.BlocksStorage.Bucket.Filesystem.Directory, c.BlocksStorage.Bucket.StoragePrefix),
		})
	}

	// Ingester.
	if c.isIngesterEnabled() {
		paths = append(paths, pathConfig{
			name:       "tsdb directory",
			cfgValue:   c.BlocksStorage.TSDB.Dir,
			checkValue: c.BlocksStorage.TSDB.Dir,
		})
	}

	// Store-gateway.
	if c.isStoreGatewayEnabled() {
		paths = append(paths, pathConfig{
			name:       "bucket store sync directory",
			cfgValue:   c.BlocksStorage.BucketStore.SyncDir,
			checkValue: c.BlocksStorage.BucketStore.SyncDir,
		})
	}

	// Compactor.
	if c.isCompactorEnabled() {
		paths = append(paths, pathConfig{
			name:       "compactor data directory",
			cfgValue:   c.Compactor.DataDir,
			checkValue: c.Compactor.DataDir,
		})
	}

	// Ruler.
	if c.isRulerEnabled() {
		paths = append(paths, pathConfig{
			name:       "ruler data directory",
			cfgValue:   c.Ruler.RulePath,
			checkValue: c.Ruler.RulePath,
		})

		if c.RulerStorage.Backend == bucket.Filesystem {
			// All ruler configuration is stored under the optional storage prefix and a hardcoded prefix that we're taking in account here.
			paths = append(paths, pathConfig{
				name:       "ruler storage filesystem directory",
				cfgValue:   c.RulerStorage.Filesystem.Directory,
				checkValue: filepath.Join(c.RulerStorage.Filesystem.Directory, c.RulerStorage.StoragePrefix, rulebucketclient.RulesPrefix),
			})
		}
		if c.RulerStorage.Backend == rulestore.BackendLocal {
			paths = append(paths, pathConfig{
				name:       "ruler storage local directory",
				cfgValue:   c.RulerStorage.Local.Directory,
				checkValue: c.RulerStorage.Local.Directory,
			})
		}
	}

	// Alertmanager.
	if c.isAlertManagerEnabled() {
		paths = append(paths, pathConfig{
			name:       "alertmanager data directory",
			cfgValue:   c.Alertmanager.DataDir,
			checkValue: c.Alertmanager.DataDir,
		})

		if c.AlertmanagerStorage.Backend == bucket.Filesystem {
			var (
				name     = "alertmanager storage filesystem directory"
				cfgValue = c.AlertmanagerStorage.Filesystem.Directory
			)

			// All alertmanager configuration is stored under the optional storage prefix and hardcoded prefixes that we're taking into account here.
			paths = append(paths, pathConfig{name: name, cfgValue: cfgValue, checkValue: filepath.Join(c.AlertmanagerStorage.Filesystem.Directory, c.AlertmanagerStorage.StoragePrefix, alertbucketclient.AlertsPrefix)})
			paths = append(paths, pathConfig{name: name, cfgValue: cfgValue, checkValue: filepath.Join(c.AlertmanagerStorage.Filesystem.Directory, c.AlertmanagerStorage.StoragePrefix, alertbucketclient.AlertmanagerPrefix)})
		}

		if c.AlertmanagerStorage.Backend == alertstorelocal.Name {
			paths = append(paths, pathConfig{
				name:       "alertmanager storage local directory",
				cfgValue:   c.AlertmanagerStorage.Local.Path,
				checkValue: c.AlertmanagerStorage.Local.Path,
			})
		}
	}

	// Usage-tracker.
	if c.isUsageTrackerEnabled() {
		if c.UsageTracker.SnapshotsStorage.Backend == bucket.Filesystem {
			// Snapshots are stored directly under the optional storage prefix.
			paths = append(paths, pathConfig{
				name:       "usage tracker snapshot storage filesystem directory",
				cfgValue:   c.UsageTracker.SnapshotsStorage.Filesystem.Directory,
				checkValue: filepath.Join(c.UsageTracker.SnapshotsStorage.Filesystem.Directory, c.UsageTracker.SnapshotsStorage.StoragePrefix),
			})
		}
	}

	// Convert all check paths to absolute clean paths.
	for idx, path := range paths {
		abs, err := filepath.Abs(path.checkValue)
		if err != nil {
			// We prefer to log a warning instead of returning an error to ensure that if we're unable to
			// run the sanity check Mimir could start anyway.
			level.Warn(logger).Log("msg", "the configuration sanity check for the filesystem directory has been skipped because can't get the absolute path", "path", path, "err", err)
			paths[idx].checkValue = ""
			continue
		}

		paths[idx].checkValue = abs
	}

	for _, firstPath := range paths {
		for _, secondPath := range paths {
			// Skip the same config field.
			if firstPath.name == secondPath.name {
				continue
			}

			// Skip if we've been unable to get the absolute path of one of the two paths.
			if firstPath.checkValue == "" || secondPath.checkValue == "" {
				continue
			}

			if isAbsPathOverlapping(firstPath.checkValue, secondPath.checkValue) {
				// Report the configured path in the error message, otherwise it's harder for the user to spot it.
				return fmt.Errorf("the configured %s %q cannot overlap with the configured %s %q; please set different paths, also ensuring one is not a subdirectory of the other one", firstPath.name, firstPath.cfgValue, secondPath.name, secondPath.cfgValue)
			}
		}
	}

	return nil
}

// isAbsPathOverlapping returns whether the two input absolute paths overlap.
func isAbsPathOverlapping(firstAbsPath, secondAbsPath string) bool {
	// The root "/" overlaps with every absolute path.
	if firstAbsPath == "/" || secondAbsPath == "/" {
		return true
	}

	firstBase, firstName := filepath.Split(firstAbsPath)
	secondBase, secondName := filepath.Split(secondAbsPath)

	if firstBase == secondBase {
		// The base directories are the same, so they overlap if the last segment of the path (name)
		// is the same or it's missing (happens when the input path is the root "/").
		return firstName == secondName || firstName == "" || secondName == ""
	}

	// The base directories are different, but they could still overlap if one is the child of the other one.
	// We append "/" to ensure we match on path segment boundaries and avoid false positives
	// like "/data/tsdb" matching "/data/tsdb-compactor/cache".
	return strings.HasPrefix(firstAbsPath, secondAbsPath+"/") || strings.HasPrefix(secondAbsPath, firstAbsPath+"/")
}

func (c *Config) registerServerFlagsWithChangedDefaultValues(fs *flag.FlagSet) {
	throwaway := flag.NewFlagSet("throwaway", flag.PanicOnError)

	// Register to throwaway flags first. Default values are remembered during registration and cannot be changed,
	// but we can take values from throwaway flag set and re-register into supplied flag set with new default values.
	c.Server.RegisterFlags(throwaway)

	defaultsOverrides := map[string]string{
		"server.grpc-max-recv-msg-size-bytes":                       strconv.Itoa(100 * 1024 * 1024),
		"server.grpc-max-send-msg-size-bytes":                       strconv.Itoa(100 * 1024 * 1024),
		"server.grpc.keepalive.min-time-between-pings":              "10s",
		"server.grpc.keepalive.ping-without-stream-allowed":         "true",
		"server.grpc.num-workers":                                   "100",
		"server.http-listen-port":                                   "8080",
		"server.http-write-timeout":                                 "2m",
		"server.report-grpc-codes-in-instrumentation-label-enabled": "true",
	}

	throwaway.VisitAll(func(f *flag.Flag) {
		if defaultValue, overridden := defaultsOverrides[f.Name]; overridden {
			// Ignore errors when setting new values. We have a test to verify that it works.
			_ = f.Value.Set(defaultValue)
		}

		fs.Var(f.Value, f.Name, f.Usage)
	})
}

func (c *Config) registerMemberlistKVFlagsWithChangedDefaultValues(fs *flag.FlagSet) {
	throwaway := flag.NewFlagSet("throwaway", flag.PanicOnError)

	c.MemberlistKV.RegisterFlags(throwaway)

	defaultsOverrides := map[string]string{
		"memberlist.packet-dial-timeout":    "500ms",
		"memberlist.packet-write-timeout":   "500ms",
		"memberlist.max-concurrent-writes":  "5",
		"memberlist.acquire-writer-timeout": "1s",
	}

	throwaway.VisitAll(func(f *flag.Flag) {
		if defaultValue, overridden := defaultsOverrides[f.Name]; overridden {
			// Ignore errors when setting new values. We have a test to verify that it works.
			_ = f.Value.Set(defaultValue)
		}

		fs.Var(f.Value, f.Name, f.Usage)
	})
}

// CommonConfigInheriter abstracts config that inherit common config values.
type CommonConfigInheriter interface {
	CommonConfigInheritance() CommonConfigInheritance
}

// UnmarshalCommonYAML provides the implementation for UnmarshalYAML functions to unmarshal the CommonConfig.
// A list of CommonConfig inheriters can be provided.
func UnmarshalCommonYAML(value *yaml.Node, inheriters ...CommonConfigInheriter) error {
	for _, inh := range inheriters {
		specificStorageLocations := specificLocationsUnmarshaler{}
		inheritance := inh.CommonConfigInheritance()
		for name, loc := range inheritance.Storage {
			specificStorageLocations[name] = loc
		}
		specificClusterValidationLocations := specificLocationsUnmarshaler{}
		for name, loc := range inheritance.ClientClusterValidation {
			specificClusterValidationLocations[name] = loc
		}

		common := configWithCustomCommonUnmarshaler{
			Common: &commonConfigUnmarshaler{
				Storage:                 &specificStorageLocations,
				ClientClusterValidation: &specificClusterValidationLocations,
			},
		}

		if err := value.DecodeWithOptions(&common, yaml.DecodeOptions{KnownFields: true}); err != nil {
			return fmt.Errorf("can't unmarshal common config: %w", err)
		}
	}

	return nil
}

// InheritCommonFlagValues will inherit the values of the provided common flags to all the inheriters.
func InheritCommonFlagValues(log log.Logger, fs *flag.FlagSet, common CommonConfig, inheriters ...CommonConfigInheriter) error {
	setFlags := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	for _, inh := range inheriters {
		inheritance := inh.CommonConfigInheritance()
		for desc, loc := range inheritance.Storage {
			if err := inheritFlags(log, &common.Storage, loc, setFlags); err != nil {
				return fmt.Errorf("can't inherit common flags for %q: %w", desc, err)
			}
		}
		for desc, loc := range inheritance.ClientClusterValidation {
			if err := inheritFlags(log, &common.ClientClusterValidation, loc, setFlags); err != nil {
				return fmt.Errorf("can't inherit common flags for %q: %w", desc, err)
			}
		}
	}

	return nil
}

// inheritFlags takes flags from the origin set and sets them to the equivalent flags in the dest set, unless those are already set.
func inheritFlags(log log.Logger, orig flagext.RegisteredFlagsTracker, dest flagext.RegisteredFlagsTracker, set map[string]bool) error {
	origFlags := orig.RegisteredFlags()
	destFlags := dest.RegisteredFlags()
	for f, o := range origFlags.Flags {
		d, ok := destFlags.Flags[f]
		if !ok {
			return fmt.Errorf("implementation error: flag %q was in flags prefixed with %q (%q) but was not in flags prefixed with %q (%q)", f, origFlags.Prefix, o.Name, destFlags.Prefix, d.Name)
		}
		if !set[o.Name] {
			// Nothing to inherit because origin was not set.
			continue
		}
		if set[d.Name] {
			// Can't inherit because destination was set.
			continue
		}
		if o.Value.String() == d.Value.String() {
			// Already the same, no need to touch.
			continue
		}
		level.Debug(log).Log(
			"msg", "Inheriting flag value",
			"origin_flag", o.Name, "origin_value", o.Value,
			"destination_flag", d.Name, "destination_value", d.Value,
		)
		if err := d.Value.Set(o.Value.String()); err != nil {
			return fmt.Errorf("can't set flag %q to flag's %q value %q: %s", d.Name, o.Name, o.Value, err)
		}
	}
	return nil
}

type CommonConfig struct {
	Storage                 bucket.StorageBackendConfig         `yaml:"storage"`
	ClientClusterValidation clusterutil.ClusterValidationConfig `yaml:"client_cluster_validation" category:"experimental"`
}

type CommonConfigInheritance struct {
	Storage                 map[string]*bucket.StorageBackendConfig
	ClientClusterValidation map[string]*clusterutil.ClusterValidationConfig
}

// RegisterFlags registers flag.
func (c *CommonConfig) RegisterFlags(f *flag.FlagSet) {
	c.Storage.RegisterFlagsWithPrefix("common.storage.", f)
	c.ClientClusterValidation.RegisterFlagsWithPrefix("common.client-cluster-validation.", f)
}

// configWithCustomCommonUnmarshaler unmarshals config with custom unmarshaler for the `common` field.
type configWithCustomCommonUnmarshaler struct {
	// Common will unmarshal `common` yaml key using a custom unmarshaler.
	Common *commonConfigUnmarshaler `yaml:"common"`
	// Throwaway will contain the rest of the configuration options,
	// so we can still use strict unmarshaling for common,
	// but we won't complain about not knowing the rest of the config keys.
	Throwaway map[string]interface{} `yaml:",inline"`
}

// commonConfigUnmarshaler will unmarshal each field of the common config into specific locations.
type commonConfigUnmarshaler struct {
	Storage                 *specificLocationsUnmarshaler `yaml:"storage"`
	ClientClusterValidation *specificLocationsUnmarshaler `yaml:"client_cluster_validation"`
}

// specificLocationsUnmarshaler will unmarshal yaml into specific locations.
// Keys are names (used to provide meaningful errors) and values are references to places
// where this should be unmarshaled.
type specificLocationsUnmarshaler map[string]interface{}

func (m specificLocationsUnmarshaler) UnmarshalYAML(value *yaml.Node) error {
	for l, v := range m {
		if err := value.DecodeWithOptions(v, yaml.DecodeOptions{KnownFields: true}); err != nil {
			return fmt.Errorf("key %q: %w", l, err)
		}
	}
	return nil
}

// Mimir is the root datastructure for Mimir.
type Mimir struct {
	Cfg        Config
	Registerer prometheus.Registerer

	// set during initialization
	ServiceMap    map[string]services.Service
	ModuleManager *modules.Manager

	API                                 *api.API
	Server                              *server.Server
	ServerMetrics                       *server.Metrics
	IngesterRing                        *ring.Ring
	IngesterPartitionRingWatchers       *ring.PartitionRingWatchers
	IngesterPartitionInstanceRings      *ring.PartitionInstanceRings
	TenantLimits                        validation.TenantLimits
	Overrides                           *validation.Overrides
	QueryLimitsProvider                 streamingpromql.QueryLimitsProvider
	ActiveGroupsCleanup                 *util.ActiveGroupsCleanupService
	Distributor                         *distributor.Distributor
	Ingester                            *ingester.Ingester
	RuntimeConfig                       *runtimeconfig.Manager
	QuerierQueryable                    prom_storage.SampleAndChunkQueryable
	ExemplarQueryable                   prom_storage.ExemplarQueryable
	StoreQueryable                      prom_storage.Queryable
	MetadataSupplier                    querier.MetadataSupplier
	QuerierEngine                       promql.QueryEngine
	QuerierLifecycler                   *ring.BasicLifecycler
	QuerierRing                         *ring.Ring
	QuerierStreamingEngine              *streamingpromql.Engine // The MQE instance in QuerierEngine (without fallback wrapper), or nil if MQE is disabled.
	QueryFrontendStreamingEngine        *streamingpromql.Engine // The MQE instance used by the query-frontend (without fallback wrapper), or nil if MQE is disabled.
	QueryFrontendTripperware            querymiddleware.Tripperware
	QueryFrontendOffsetsReader          querymiddleware.ReadConsistencyOffsetsReader
	QueryFrontendCodec                  querymiddleware.Codec
	QueryFrontendCacheClient            cache.Cache
	QueryFrontendCardinalityCacheClient cache.Cache
	Ruler                               *ruler.Ruler
	RulerDistributorClient              *ruler.DistributorGRPCClient
	RulerStorage                        rulestore.RuleStore
	Alertmanager                        *alertmanager.MultitenantAlertmanager
	Compactor                           *compactor.MultitenantCompactor
	CompactorScheduler                  *compactorscheduler.Scheduler
	StoreGateway                        *storegateway.StoreGateway
	MemberlistKV                        *memberlist.KVInitService
	ActivityTracker                     *activitytracker.ActivityTracker
	Vault                               *vault.Vault
	UsageStatsReporter                  *usagestats.Reporter
	UsageTracker                        *usagetracker.UsageTracker
	UsageTrackerPartitionRing           *ring.MultiPartitionInstanceRing
	UsageTrackerInstanceRing            *ring.Ring
	BlockBuilder                        *blockbuilder.BlockBuilder
	BlockBuilderScheduler               *blockbuilderscheduler.BlockBuilderScheduler
	ContinuousTestManager               *continuoustest.Manager
	BuildInfoHandler                    http.Handler
	CostAttributionManager              *costattribution.Manager

	// Extractors are used by queriers to extract HTTP headers / metadata from incoming requests.
	// We use an abstraction here to support both httpgrpc requests and Protobuf requests.
	Extractors []propagation.Extractor

	// Injectors are used by query-frontends to inject HTTP headers / metadata into outgoing requests to queriers.
	// We use an abstraction here to support both httpgrpc requests and Protobuf requests.
	Injectors []propagation.Injector

	QueryFrontendQueryPlanner *streamingpromql.QueryPlanner
	// The separate planner for queriers is a temporary thing until all query planning is happening solely in query-frontends,
	// and support for sending queries directly to queriers via the Prometheus HTTP API endpoints is removed.
	// Until then, we need separate instances as the remote execution optimisation pass must only be applied in query-frontends,
	// including when running in monolithic and read/write modes.
	QuerierQueryPlanner *streamingpromql.QueryPlanner

	// ExtraQueryFrontendASTOptimizationPasses are registered on the query-frontend planner only (not the
	// querier planner).
	// They let downstream builds run query-mutating logic as MQE optimisation passes whose effect is visible
	// via the analysis endpoint. They run after the built-in passes and before sharding/subquery-spinoff, and
	// must be set before the query planner modules initialise.
	ExtraQueryFrontendASTOptimizationPasses []optimize.ASTOptimizationPass
}

// New makes a new Mimir.
func New(cfg Config, reg prometheus.Registerer) (*Mimir, error) {
	if len(cfg.Target) == 0 {
		return nil, fmt.Errorf("no target module specified, the -target flag must be set to a valid module (e.g. \"all\")")
	}

	if cfg.PrintConfig {
		if err := yaml.NewEncoder(os.Stdout).Encode(&cfg); err != nil {
			fmt.Println("Error encoding config:", err)
		}
		os.Exit(0)
	}

	setUpGoRuntimeMetrics(cfg, reg)

	mimirpb.CustomCodecConfig{
		InstrumentRefLeaksConfig: cfg.InstrumentRefLeaks,
	}.RegisterGlobally(reg)

	if cfg.TenantFederation.Enabled && cfg.Ruler.TenantFederation.Enabled {
		util_log.WarnExperimentalUse("ruler.tenant-federation")
	}
	cfg.Server.GRPCMiddleware = append(cfg.Server.GRPCMiddleware, querierapi.ReadConsistencyServerUnaryInterceptor)
	cfg.Server.GRPCStreamMiddleware = append(cfg.Server.GRPCStreamMiddleware, querierapi.ReadConsistencyServerStreamInterceptor)

	if cfg.isIngesterEnabled() {
		// Propagate only-replica markers for ingester queries
		cfg.Server.GRPCTapHandles = append(cfg.Server.GRPCTapHandles, client.OnlyReplicaTapHandle)
		cfg.Server.GRPCMiddleware = append(cfg.Server.GRPCMiddleware, client.OnlyReplicaServerUnaryInterceptor)
		cfg.Server.GRPCStreamMiddleware = append(cfg.Server.GRPCStreamMiddleware, client.OnlyReplicaServerStreamInterceptor)
	}

	cfg.API.HTTPAuthMiddleware = noauth.SetupAuthMiddleware(
		&cfg.Server,
		cfg.MultitenancyEnabled,
		cfg.NoAuthTenant,
		// Also don't check auth for these gRPC methods, since single call is used for multiple users (or no user like health check).
		[]string{
			"/grpc.health.v1.Health/Check",
			"/frontend.Frontend/Process",
			"/frontend.Frontend/NotifyClientShutdown",
			"/ruler.Ruler/SyncRules",
			"/schedulerpb.SchedulerForFrontend/FrontendLoop",
			"/schedulerpb.SchedulerForQuerier/QuerierLoop",
			"/schedulerpb.SchedulerForQuerier/NotifyQuerierShutdown",
			"/schedulerpb.BlockBuilderScheduler/AssignJob",
			"/schedulerpb.BlockBuilderScheduler/UpdateJob",
			"/usagetrackerpb.UsageTracker/GetUsersCloseToLimit",
			"/usagetrackerpb.UsageTracker/TrackSeriesBatch",
		})

	// Inject the registerer in the Server config too.
	cfg.Server.Registerer = reg

	mimir := &Mimir{
		Cfg:        cfg,
		Registerer: reg,
	}

	mimir.Cfg.Server.Router = mux.NewRouter()

	if err := mimir.setupModuleManager(); err != nil {
		return nil, err
	}

	return mimir, nil
}

func setUpGoRuntimeMetrics(cfg Config, reg prometheus.Registerer) {
	rules := []collectors.GoRuntimeMetricsRule{
		// Enable the mutex wait time metric.
		{Matcher: goregexp.MustCompile(`^/sync/mutex/wait/total:seconds$`)},
		// Enable the GC total CPU time metric.
		{Matcher: goregexp.MustCompile(`^/cpu/classes/gc/total:cpu-seconds$`)},
		// Enable the total available CPU time metric.
		{Matcher: goregexp.MustCompile(`^/cpu/classes/total:cpu-seconds$`)},
		// Enable the total idle CPU time metric.
		{Matcher: goregexp.MustCompile(`^/cpu/classes/idle:cpu-seconds$`)},
	}

	if cfg.EnableGoRuntimeMetrics {
		// Enable all available runtime metrics.
		rules = append(rules, collectors.MetricsAll)
	}

	// Unregister the default Go collector...
	reg.Unregister(collectors.NewGoCollector())

	// ...and replace it with our own that adds our extra rules.
	reg.MustRegister(collectors.NewGoCollector(
		collectors.WithGoCollectorRuntimeMetrics(rules...),
	))
}

// Run starts Mimir running, and blocks until a Mimir stops.
func (t *Mimir) Run() error {
	mimirpb.TimeseriesUnmarshalCachingEnabled = t.Cfg.TimeseriesUnmarshalCachingOptimizationEnabled
	defer util_log.Flush()

	// Register custom process metrics.
	if c, err := process.NewProcessCollector(); err == nil {
		if t.Registerer != nil {
			t.Registerer.MustRegister(c)
		}
	} else {
		level.Warn(util_log.Logger).Log("msg", "skipped registration of custom process metrics collector", "err", err)
	}

	// Update the usage stats before we initialize modules.
	usagestats.SetTarget(t.Cfg.Target.String())

	for _, module := range t.Cfg.Target {
		if !t.ModuleManager.IsTargetableModule(module) {
			return fmt.Errorf("selected target (%s) is an internal module, which is not allowed", module)
		}
	}

	var err error
	t.ServiceMap, err = t.ModuleManager.InitModuleServices(t.Cfg.Target...)
	if err != nil {
		return err
	}

	t.API.RegisterServiceMapHandler(http.HandlerFunc(t.servicesHandler))

	// register ingester ring handlers, if they exist prefer the full ring
	// implementation provided by module.Ring over the BasicLifecycler
	// available in ingesters
	if t.IngesterRing != nil {
		t.API.RegisterIngesterRing(t.IngesterRing)
	} else if t.Ingester != nil {
		t.API.RegisterIngesterRing(t.Ingester.RingHandler())
	}

	// Register the querier ring handler if it exists,
	// preferring the one exposed by the ring instance over the BasicLifecycler.
	if t.QuerierRing != nil {
		t.API.RegisterQuerierRing(t.QuerierRing)
	} else if t.QuerierLifecycler != nil {
		t.API.RegisterQuerierRing(t.QuerierLifecycler)
	}

	// get all services, create service manager and tell it to start
	servs := []services.Service(nil)
	for _, s := range t.ServiceMap {
		servs = append(servs, s)
	}

	sm, err := services.NewManager(servs...)
	if err != nil {
		return err
	}

	// Used to delay shutdown but return "not ready" during this delay.
	shutdownRequested := atomic.NewBool(false)

	// before starting servers, register /ready handler and gRPC health check service.
	t.Server.HTTP.Path("/ready").Handler(t.readyHandler(sm, shutdownRequested))
	grpc_health_v1.RegisterHealthServer(t.Server.GRPC, grpcutil.NewHealthCheckFrom(
		grpcutil.WithShutdownRequested(shutdownRequested),
		grpcutil.WithManager(sm),
	))

	// Let's listen for events from this manager, log them and send sd_notify event
	healthy := func() {
		level.Info(util_log.Logger).Log("msg", "Application started")
		_ = sdnotify.Ready()
	}
	stopped := func() {
		level.Info(util_log.Logger).Log("msg", "Application stopped")
		_ = sdnotify.Stopping()
	}
	serviceFailed := func(service services.Service) {
		// if any service fails, stop entire Mimir
		sm.StopAsync()

		// let's find out which module failed
		for m, s := range t.ServiceMap {
			if s == service {
				switch {
				case errors.Is(service.FailureCase(), modules.ErrStopProcess):
					level.Info(util_log.Logger).Log("msg", "received stop signal via return error", "module", m, "err", service.FailureCase())
				case shutdownRequested.Load():
					level.Info(util_log.Logger).Log("msg", "module startup aborted by shutdown signal", "module", m, "err", service.FailureCase())
				default:
					level.Error(util_log.Logger).Log("msg", "module failed", "module", m, "err", service.FailureCase())
				}
				return
			}
		}

		level.Error(util_log.Logger).Log("msg", "module failed", "module", "unknown", "err", service.FailureCase())
	}

	sm.AddListener(services.NewManagerListener(healthy, stopped, serviceFailed))

	// Setup signal handler to gracefully shutdown in response to SIGTERM or SIGINT
	handler := signals.NewHandler(t.Server.Log)
	go func() {
		handler.Loop()

		shutdownRequested.Store(true)
		t.Server.HTTPServer.SetKeepAlivesEnabled(false)

		if t.Cfg.ShutdownDelay > 0 {
			time.Sleep(t.Cfg.ShutdownDelay)
		}

		sm.StopAsync()
	}()

	// Start all services. This can really only fail if some service is already
	// in other state than New, which should not be the case.
	err = sm.StartAsync(context.Background())
	if err == nil {
		// Wait until service manager stops. It can stop in two ways:
		// 1) Signal is received and manager is stopped.
		// 2) Any service fails.
		err = sm.AwaitStopped(context.Background())
	}

	// If there is no error yet (= service manager started and then stopped without problems),
	// but any service failed, report that failure as an error to caller.
	//
	// A shutdown signal received while services are still starting cancels their start
	// context and leaves them in Failed state. That is a requested shutdown, not a
	// failure, so it must not be reported as one: doing so makes the process exit
	// non-zero for what is a routine restart. The failures are logged either way.
	if err == nil && !shutdownRequested.Load() {
		if failed := sm.ServicesByState()[services.Failed]; len(failed) > 0 {
			for _, f := range failed {
				if !errors.Is(f.FailureCase(), modules.ErrStopProcess) {
					// Details were reported via failure listener before
					err = errors.New("failed services")
					break
				}
			}
		}
	}
	return err
}

func (t *Mimir) readyHandler(sm *services.Manager, shutdownRequested *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if shutdownRequested.Load() {
			level.Debug(util_log.Logger).Log("msg", "application is stopping")
			http.Error(w, "Application is stopping", http.StatusServiceUnavailable)
			return
		}

		if !sm.IsHealthy() {
			var serviceNamesStates []string
			for name, s := range t.ServiceMap {
				if s.State() != services.Running {
					serviceNamesStates = append(serviceNamesStates, fmt.Sprintf("%s: %s", name, s.State()))
				}
			}

			level.Debug(util_log.Logger).Log("msg", "some services are not Running", "services", strings.Join(serviceNamesStates, ", "))
			httpResponse := "Some services are not Running:\n" + strings.Join(serviceNamesStates, "\n")
			http.Error(w, httpResponse, http.StatusServiceUnavailable)
			return
		}

		// Ingester has a special check that makes sure that it was able to register into the ring,
		// and that all other ring entries are OK too.
		if t.Ingester != nil {
			if err := t.Ingester.CheckReady(r.Context()); err != nil {
				http.Error(w, "Ingester not ready: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
		}

		if t.UsageTracker != nil {
			if err := t.UsageTracker.CheckReady(r.Context()); err != nil {
				http.Error(w, "Usage Tracker not ready: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
		}

		util.WriteTextResponse(w, "ready")
	}
}
