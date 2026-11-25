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
	"maps"
	"net/http"
	"reflect"
	"time"

	"github.com/go-kit/log"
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

// RuntimeConfigConfig wraps dskit's runtimeconfig.Config with a Mimir-specific,
// experimental Loader selector that controls how runtime configuration files
// are decoded. NewRuntimeManager translates the selector into the appropriate
// dskit loader (Config.MapLoader or Config.Loader).
type RuntimeConfigConfig struct {
	runtimeconfig.Config `yaml:",inline"`

	// Loader selects how runtime configuration files are decoded. Valid values
	// are runtimeConfigLoaderMap and runtimeConfigLoaderYAML.
	Loader string `yaml:"loader" category:"experimental"`
}

// RegisterFlags registers the underlying runtimeconfig.Config flags plus the
// Mimir-specific loader selector.
func (c *RuntimeConfigConfig) RegisterFlags(f *flag.FlagSet) {
	c.Config.RegisterFlags(f)
	f.StringVar(&c.Loader, "runtime-config.loader", runtimeConfigLoaderYAML, fmt.Sprintf("Method used to decode the runtime configuration files. Supported values are: %q (decode directly using mapstructure) and %q (decode by round-tripping through YAML).", runtimeConfigLoaderMap, runtimeConfigLoaderYAML))
}

// runtimeConfigValues are values that can be reloaded from configuration file while Mimir is running.
// Reloading is done by runtime_config.Manager, which also keeps the currently loaded config.
// These values are then pushed to the components that are interested in them.
type runtimeConfigValues struct {
	TenantLimits map[string]*validation.Limits `yaml:"overrides"`

	Multi kv.MultiRuntimeConfig `yaml:"multi_kv_config"`

	IngesterLimits    *ingester.InstanceLimits    `yaml:"ingester_limits"`
	DistributorLimits *distributor.InstanceLimits `yaml:"distributor_limits"`

	CompartmentEpochs compartments.Epochs `yaml:"compartments_epochs"`

	// compartmentEpochRouters are the routers of CompartmentEpochs. They are nil when there are no
	// compartment epochs or when compartments are disabled.
	compartmentEpochRouters *compartments.EpochRouters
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

// runtimeConfigLoader loads and validates the per-tenant limits and the compartment epochs.
// It isn't safe for concurrent use: the runtimeconfig.Manager calls it from one goroutine at a time.
type runtimeConfigLoader struct {
	validate func(limits *validation.Limits) error

	// lastRawTenantLimits and lastTenantLimits are the raw and the decoded per-tenant overrides of the last
	// successful loadFromMap.
	lastRawTenantLimits map[string]any
	lastTenantLimits    map[string]*validation.Limits

	compartments          compartments.Config
	compartmentEpochsHash *prometheus.GaugeVec

	// lastCompartmentEpochsHash and lastCompartmentEpochRouters are the hash and the routers of the
	// compartment epochs of the last load. The runtime config manager calls the loader from one
	// goroutine at a time.
	lastCompartmentEpochsHash   string
	lastCompartmentEpochRouters *compartments.EpochRouters
}

func newRuntimeConfigLoader(cfg *Config, reg prometheus.Registerer) *runtimeConfigLoader {
	return &runtimeConfigLoader{
		validate:     cfg.ValidateLimits,
		compartments: cfg.Compartments,
		compartmentEpochsHash: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
			Name: "compartments_epochs_hash",
			Help: "Hash of the compartment epochs in the loaded runtime config, also when it has no compartment epochs. Instances that loaded the same compartment epochs export the same hash.",
		}, []string{"sha256"}),
	}
}

func (l *runtimeConfigLoader) load(r io.Reader) (interface{}, error) {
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

	l.loadCompartmentEpochs(overrides)
	return overrides, nil
}

// loadFromMap only decodes and validates the tenants whose raw overrides changed since its last successful
// call, and reuses the limits it decoded then for the others. A reload usually changes the overrides of a few
// tenants at most, and comparing the raw overrides of a tenant costs far less than decoding its limits.
// Reusing them assumes that the default limits don't change between calls, and that nothing modifies the
// decoded limits.
func (l *runtimeConfigLoader) loadFromMap(m map[string]interface{}) (interface{}, error) {
	// "overrides" is the key of runtimeConfigValues.TenantLimits. If its value isn't a map of tenants,
	// every tenant is decoded, which reports any error.
	rawTenantLimits, _ := m["overrides"].(map[string]any)
	var reused map[string]*validation.Limits
	if len(rawTenantLimits) > 0 && len(l.lastTenantLimits) > 0 {
		reused = make(map[string]*validation.Limits, len(rawTenantLimits))
		changed := map[string]any{}
		for tenantID, raw := range rawTenantLimits {
			lastRaw, hasLastRaw := l.lastRawTenantLimits[tenantID]
			last, hasLast := l.lastTenantLimits[tenantID]
			if hasLastRaw && hasLast && reflect.DeepEqual(raw, lastRaw) {
				reused[tenantID] = last
			} else {
				changed[tenantID] = raw
			}
		}
		// Decode the changed tenants together with the rest of the config, without modifying the caller's map.
		m = maps.Clone(m)
		m["overrides"] = changed
	}

	overrides := &runtimeConfigValues{}

	if err := validation.DecodeLimitsMap(m, overrides); err != nil {
		return nil, err
	}

	// The reused limits were validated when they were decoded.
	if err := l.validateAll(overrides); err != nil {
		return nil, err
	}

	if reused != nil {
		// reused is sized for all the tenants, unlike the decoded map of the changed tenants.
		maps.Copy(reused, overrides.TenantLimits)
		overrides.TenantLimits = reused
	}
	// Only a successful load is the base for the next one: the runtimeconfig.Manager keeps the config of the
	// last successful load when one fails.
	l.lastRawTenantLimits, l.lastTenantLimits = rawTenantLimits, overrides.TenantLimits

	l.loadCompartmentEpochs(overrides)
	return overrides, nil
}

func (l *runtimeConfigLoader) validateAll(overrides *runtimeConfigValues) error {
	if err := l.validateCompartmentEpochs(overrides.CompartmentEpochs); err != nil {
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

func (l *runtimeConfigLoader) validateCompartmentEpochs(epochs compartments.Epochs) error {
	if len(epochs) == 0 {
		return nil
	}
	// The compartment epochs can be configured before compartments are enabled. When compartments are
	// disabled, read.num-compartments is usually not set, so the epochs are checked against the
	// maximum read compartment count.
	numReadCompartments := l.compartments.Read.NumCompartments
	if !l.compartments.Enabled {
		numReadCompartments = compartments.MaxReadCompartments
	}
	return epochs.Validate(numReadCompartments)
}

// loadCompartmentEpochs exports the hash of the validated compartment epochs and sets their routers.
func (l *runtimeConfigLoader) loadCompartmentEpochs(overrides *runtimeConfigValues) {
	hasher := sha256.New()
	for _, epoch := range overrides.CompartmentEpochs {
		_, _ = fmt.Fprintf(hasher, "%s %s %d %d %d %d\n", epoch.Start.UTC().Format(time.RFC3339), epoch.Type, epoch.ReadCompartments, epoch.FromReadCompartments, epoch.ToReadCompartments, epoch.MigratedPercent)
	}
	hash := fmt.Sprintf("%x", hasher.Sum(nil))

	if l.compartmentEpochsHash != nil {
		l.compartmentEpochsHash.Reset()
		l.compartmentEpochsHash.WithLabelValues(hash).Set(1)
	}

	if !l.compartments.Enabled || len(overrides.CompartmentEpochs) == 0 {
		return
	}
	// The routers of many read compartments take milliseconds to build, so they are built again only
	// when the compartment epochs change.
	if hash != l.lastCompartmentEpochsHash {
		l.lastCompartmentEpochsHash = hash
		l.lastCompartmentEpochRouters = compartments.NewEpochRouters(overrides.CompartmentEpochs)
	}
	overrides.compartmentEpochRouters = l.lastCompartmentEpochRouters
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

func compartmentEpochRouters(manager *runtimeconfig.Manager) func() *compartments.EpochRouters {
	if manager == nil {
		return nil
	}

	return func() *compartments.EpochRouters {
		val := manager.GetConfig()
		if cfg, ok := val.(*runtimeConfigValues); ok && cfg != nil {
			return cfg.compartmentEpochRouters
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
	// The loader keeps state between loads, so the Manager must call the methods of a single loader.
	loader := newRuntimeConfigLoader(cfg, reg)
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
