// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/runtime_config.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/runtimeconfig"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.yaml.in/yaml/v3"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/distributor"
	"github.com/grafana/mimir/pkg/ingester"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/validation"
)

var (
	errMultipleDocuments = errors.New("the provided runtime configuration contains multiple documents")
)

const (
	// runtimeConfigLoaderMap decodes runtime configuration files directly from
	// their merged map representation using mapstructure.
	runtimeConfigLoaderMap = "map"
	// runtimeConfigLoaderYAML decodes runtime configuration files by round-tripping
	// them through YAML.
	runtimeConfigLoaderYAML = "yaml"
)

// RuntimeConfigConfig wraps dskit's runtimeconfig.Config with Mimir-specific
// options controlling how runtime configuration files are decoded.
// NewRuntimeManager translates them into the appropriate dskit loader
// (Config.MapLoader or Config.Loader).
type RuntimeConfigConfig struct {
	runtimeconfig.Config `yaml:",inline"`

	// Loader selects how runtime configuration files are decoded. Valid values
	// are runtimeConfigLoaderMap and runtimeConfigLoaderYAML.
	Loader string `yaml:"loader" category:"experimental"`

	// IgnoreUnknownFields allows loading runtime configurations that contain
	// fields unknown to this binary, for example during a rollout or rollback
	// when the runtime configuration is written for a newer version. Both
	// loaders then decode with mapstructure, because the YAML decoder can't
	// report which fields it ignored.
	IgnoreUnknownFields bool `yaml:"ignore_unknown_fields" category:"experimental"`
}

// RegisterFlags registers the underlying runtimeconfig.Config flags plus the
// Mimir-specific loader options.
func (c *RuntimeConfigConfig) RegisterFlags(f *flag.FlagSet) {
	c.Config.RegisterFlags(f)
	f.StringVar(&c.Loader, "runtime-config.loader", runtimeConfigLoaderYAML, fmt.Sprintf("Method used to decode the runtime configuration files. Supported values are: %q (decode directly using mapstructure) and %q (decode by round-tripping through YAML).", runtimeConfigLoaderMap, runtimeConfigLoaderYAML))
	f.BoolVar(&c.IgnoreUnknownFields, "runtime-config.ignore-unknown-fields", false, fmt.Sprintf("If enabled, fields in runtime configuration files that are unknown to this version are ignored instead of failing the load. They are logged as a warning and counted in the cortex_runtime_config_unknown_fields metric. This lets older instances load runtime configuration written for a newer version during a rollout or rollback. When enabled, runtime configuration files are decoded as with -runtime-config.loader=%s, whatever the value of that flag.", runtimeConfigLoaderMap))
}

// runtimeConfigValues are values that can be reloaded from configuration file while Mimir is running.
// Reloading is done by runtime_config.Manager, which also keeps the currently loaded config.
// These values are then pushed to the components that are interested in them.
type runtimeConfigValues struct {
	TenantLimits map[string]*validation.Limits `yaml:"overrides"`

	Multi kv.MultiRuntimeConfig `yaml:"multi_kv_config"`

	IngesterLimits    *ingester.InstanceLimits    `yaml:"ingester_limits"`
	DistributorLimits *distributor.InstanceLimits `yaml:"distributor_limits"`

	CompEpochs compartments.Epochs `yaml:"compartments_epochs"`
}

// runtimeConfigTenantLimits provides per-tenant limit overrides based on a runtimeconfig.Manager
// that reads limits from a configuration file on disk and periodically reloads them.
type runtimeConfigTenantLimits struct {
	manager *runtimeconfig.Manager
}

// newTenantLimits creates a new validation.TenantLimits that loads per-tenant limit overrides from
// a runtimeconfig.Manager
func newTenantLimits(manager *runtimeconfig.Manager) validation.TenantLimits {
	return &runtimeConfigTenantLimits{
		manager: manager,
	}
}

func (l *runtimeConfigTenantLimits) ByUserID(userID string) *validation.Limits {
	return l.AllByUserID()[userID]
}

func (l *runtimeConfigTenantLimits) AllByUserID() map[string]*validation.Limits {
	cfg, ok := l.manager.GetConfig().(*runtimeConfigValues)
	if cfg != nil && ok {
		return cfg.TenantLimits
	}

	return nil
}

// runtimeConfigLoader loads and validates the per-tenant limits and the comp epochs.
type runtimeConfigLoader struct {
	validate func(limits *validation.Limits) error

	compartments   compartments.Config
	compEpochsHash *prometheus.GaugeVec

	ignoreUnknownFields bool
	logger              log.Logger
	unknownFieldsGauge  prometheus.Gauge
}

func newRuntimeConfigLoader(cfg *Config, reg prometheus.Registerer, logger log.Logger) *runtimeConfigLoader {
	l := &runtimeConfigLoader{
		validate:     cfg.ValidateLimits,
		compartments: cfg.Compartments,
		compEpochsHash: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name: "compartments_epochs_hash",
			Help: "Hash of the comp epochs in the loaded runtime config, also when it has no comp epochs. Instances that loaded the same comp epochs export the same hash.",
		}, []string{"sha256"}),
		ignoreUnknownFields: cfg.RuntimeConfig.IgnoreUnknownFields,
		logger:              logger,
	}
	if l.ignoreUnknownFields {
		l.unknownFieldsGauge = promauto.With(reg).NewGauge(prometheus.GaugeOpts{
			Name: "runtime_config_unknown_fields",
			Help: "Number of distinct unknown fields ignored while loading the current runtime configuration.",
		})
	}
	return l
}

func (l *runtimeConfigLoader) recordUnknownFields(unknown []string) {
	slices.Sort(unknown)
	unknown = slices.Compact(unknown)
	if l.unknownFieldsGauge != nil {
		l.unknownFieldsGauge.Set(float64(len(unknown)))
	}
	if len(unknown) > 0 && l.logger != nil {
		level.Warn(l.logger).Log(
			"msg", "ignoring unknown fields in runtime configuration",
			"count", len(unknown),
			"fields", strings.Join(unknown, ","),
		)
	}
}

func (l *runtimeConfigLoader) load(r io.Reader) (interface{}, error) {
	if l.ignoreUnknownFields {
		decoder := yaml.NewDecoder(r)
		var raw map[string]any
		if err := decoder.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				l.recordUnknownFields(nil)
				l.exportCompEpochsHash(nil)
				return &runtimeConfigValues{}, nil
			}
			return nil, err
		}
		if err := decoder.Decode(&map[string]any{}); !errors.Is(err, io.EOF) {
			return nil, errMultipleDocuments
		}
		return l.loadFromMap(raw)
	}

	var overrides = &runtimeConfigValues{}

	decoder := yaml.NewDecoder(r)
	decoder.KnownFields(true)

	// Decode the first document. An empty document (EOF) is OK.
	if err := decoder.Decode(&overrides); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}

	// Ensure the provided YAML config is not composed of multiple documents,
	if err := decoder.Decode(&runtimeConfigValues{}); !errors.Is(err, io.EOF) {
		return nil, errMultipleDocuments
	}

	if err := l.validateAll(overrides); err != nil {
		return nil, err
	}

	l.exportCompEpochsHash(overrides.CompEpochs)
	return overrides, nil
}

func (l *runtimeConfigLoader) loadFromMap(m map[string]interface{}) (interface{}, error) {
	overrides := &runtimeConfigValues{}

	if l.ignoreUnknownFields {
		unknown, err := validation.DecodeLimitsMapAllowUnknownFields(m, overrides)
		if err != nil {
			return nil, err
		}
		if err := l.validateAll(overrides); err != nil {
			return nil, err
		}
		l.recordUnknownFields(unknown)
		l.exportCompEpochsHash(overrides.CompEpochs)
		return overrides, nil
	}

	if err := validation.DecodeLimitsMap(m, overrides); err != nil {
		return nil, err
	}

	if err := l.validateAll(overrides); err != nil {
		return nil, err
	}

	l.exportCompEpochsHash(overrides.CompEpochs)
	return overrides, nil
}

func (l *runtimeConfigLoader) validateAll(overrides *runtimeConfigValues) error {
	if err := l.validateCompEpochs(overrides.CompEpochs); err != nil {
		return fmt.Errorf("compartments_epochs: %w", err)
	}

	if l.validate == nil {
		return nil
	}
	for tenantID, limits := range overrides.TenantLimits {
		if limits == nil {
			continue
		}
		if err := l.validate(limits); err != nil {
			return fmt.Errorf("tenant %q: %w", tenantID, err)
		}
	}
	return nil
}

func (l *runtimeConfigLoader) validateCompEpochs(epochs compartments.Epochs) error {
	if len(epochs) == 0 {
		return nil
	}
	// The comp epochs can be configured before compartments are enabled. When compartments are
	// disabled, read.num-compartments is usually not set, so the epochs are checked against the
	// maximum read compartment count.
	numReadCompartments := l.compartments.Read.NumCompartments
	if !l.compartments.Enabled {
		numReadCompartments = compartments.MaxReadCompartments
	}
	return epochs.Validate(numReadCompartments)
}

func (l *runtimeConfigLoader) exportCompEpochsHash(compEpochs compartments.Epochs) {
	if l.compEpochsHash == nil {
		return
	}
	l.compEpochsHash.Reset()
	hash := sha256.New()
	for _, epoch := range compEpochs {
		_, _ = fmt.Fprintf(hash, "%s %s %d %d %d %d\n", epoch.Start.UTC().Format(time.RFC3339), epoch.Type, epoch.ReadCompartments, epoch.FromReadCompartments, epoch.ToReadCompartments, epoch.MigratedPercent)
	}
	l.compEpochsHash.WithLabelValues(fmt.Sprintf("%x", hash.Sum(nil))).Set(1)
}

func multiClientRuntimeConfigChannel(manager *runtimeconfig.Manager) func() <-chan kv.MultiRuntimeConfig {
	if manager == nil {
		return nil
	}
	// returns function that can be used in MultiConfig.ShipperConfigProvider
	return func() <-chan kv.MultiRuntimeConfig {
		outCh := make(chan kv.MultiRuntimeConfig, 1)

		// push initial config to the channel
		val := manager.GetConfig()
		if cfg, ok := val.(*runtimeConfigValues); ok && cfg != nil {
			outCh <- cfg.Multi
		}

		ch := manager.CreateListenerChannel(1)
		go func() {
			for val := range ch {
				if cfg, ok := val.(*runtimeConfigValues); ok && cfg != nil {
					outCh <- cfg.Multi
				}
			}
		}()

		return outCh
	}
}

func ingesterInstanceLimits(manager *runtimeconfig.Manager) func() *ingester.InstanceLimits {
	if manager == nil {
		return nil
	}

	return func() *ingester.InstanceLimits {
		val := manager.GetConfig()
		if cfg, ok := val.(*runtimeConfigValues); ok && cfg != nil {
			return cfg.IngesterLimits
		}
		return nil
	}
}

func distributorInstanceLimits(manager *runtimeconfig.Manager) func() *distributor.InstanceLimits {
	if manager == nil {
		return nil
	}

	return func() *distributor.InstanceLimits {
		val := manager.GetConfig()
		if cfg, ok := val.(*runtimeConfigValues); ok && cfg != nil {
			return cfg.DistributorLimits
		}
		return nil
	}
}

func runtimeConfigHandler(runtimeCfgManager *runtimeconfig.Manager, defaultLimits validation.Limits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cfg, ok := runtimeCfgManager.GetConfig().(*runtimeConfigValues)
		if !ok || cfg == nil {
			util.WriteTextResponse(w, "runtime config file doesn't exist")
			return
		}

		var output interface{}
		switch r.URL.Query().Get("mode") {
		case "diff":
			// Default runtime config is just empty struct, but to make diff work,
			// we set defaultLimits for every tenant that exists in runtime config.
			defaultCfg := runtimeConfigValues{}
			defaultCfg.TenantLimits = map[string]*validation.Limits{}
			for k, v := range cfg.TenantLimits {
				if v != nil {
					defaultCfg.TenantLimits[k] = &defaultLimits
				}
			}

			cfgYaml, err := util.YAMLMarshalUnmarshal(cfg)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			defaultCfgYaml, err := util.YAMLMarshalUnmarshal(defaultCfg)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			output, err = util.DiffConfig(defaultCfgYaml, cfgYaml)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

		default:
			output = cfg
		}
		util.WriteYAMLResponse(w, output)
	}
}

// NewRuntimeManager returns a runtimeconfig.Manager, a services.Service that must be explicitly started to perform any work.
// cfg is initialized as necessary, before being passed to runtimeconfig.New.
func NewRuntimeManager(cfg *Config, name string, reg prometheus.Registerer, logger log.Logger) (*runtimeconfig.Manager, error) {
	loader := newRuntimeConfigLoader(cfg, reg, logger)
	switch cfg.RuntimeConfig.Loader {
	case runtimeConfigLoaderMap:
		cfg.RuntimeConfig.MapLoader = loader.loadFromMap
	case runtimeConfigLoaderYAML, "":
		cfg.RuntimeConfig.Config.Loader = loader.load
	default:
		return nil, fmt.Errorf("invalid runtime config loader %q: supported values are %q and %q", cfg.RuntimeConfig.Loader, runtimeConfigLoaderMap, runtimeConfigLoaderYAML)
	}

	// Make sure to set default limits before we start loading configuration into memory.
	validation.SetDefaultLimitsForYAMLUnmarshalling(cfg.LimitsConfig)
	ingester.SetDefaultInstanceLimitsForYAMLUnmarshalling(cfg.Ingester.DefaultLimits)
	distributor.SetDefaultInstanceLimitsForYAMLUnmarshalling(cfg.Distributor.DefaultLimits)
	return runtimeconfig.New(cfg.RuntimeConfig.Config, name, reg, logger)
}
