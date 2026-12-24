// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/runtime_config.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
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
type runtimeConfigLoader struct {
	validate func(limits *validation.Limits) error

	compartments          compartments.Config
	compartmentEpochsHash *prometheus.GaugeVec

	// lastCompartmentEpochsHash and lastCompartmentEpochRouters are the hash and the routers of the
	// compartment epochs of the last load. The runtime config manager calls the loader from one
	// goroutine at a time.
	lastCompartmentEpochsHash   string
	lastCompartmentEpochRouters *compartments.EpochRouters

	// lastTenantLimits holds, for the tenants of the last successful load by loadFromMap, a fingerprint of
	// their raw overrides and the Limits decoded from them. A tenant whose raw overrides haven't changed since
	// then reuses its decoded Limits, instead of decoding it again. Only a fingerprint is kept, so the raw
	// overrides can be freed after each load. The runtime config manager calls the
	// loader from one goroutine at a time.
	lastTenantLimits            map[string]decodedTenantLimits
	lastDefaultLimitsGeneration uint64
	lastExtensionDefaults       [sha256.Size]byte

	// extensionDefaults returns a fingerprint of the default values of the limits extensions. It is
	// validation.ExtensionDefaultsFingerprint if nil.
	extensionDefaults func() ([sha256.Size]byte, bool)
}

// decodedTenantLimits are the fingerprint of the raw overrides of a tenant and the Limits that were decoded from them.
type decodedTenantLimits struct {
	fingerprint [sha256.Size]byte
	limits      *validation.Limits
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

	if err := l.validateAll(overrides, nil); err != nil {
		return nil, err
	}

	l.loadCompartmentEpochs(overrides)
	return overrides, nil
}

func (l *runtimeConfigLoader) loadFromMap(m map[string]interface{}) (interface{}, error) {
	overrides := &runtimeConfigValues{}

	decodedTenants, reused, err := l.decodeRuntimeConfig(m, overrides)
	if err != nil {
		return nil, err
	}

	// The reused Limits were validated when they were decoded, and they are already used by readers of the
	// previous config. Validation can modify Limits, so it must not run on them again.
	if err := l.validateAll(overrides, reused); err != nil {
		return nil, err
	}

	// Only remember the decoded tenants once the whole config is known to be good.
	l.lastTenantLimits = decodedTenants

	l.loadCompartmentEpochs(overrides)
	return overrides, nil
}

// decodeRuntimeConfig decodes the raw runtime config m into out. The overrides of each tenant are the bulk
// of the work, and they rarely change all at once, so the Limits of tenants whose raw overrides are the same
// as in the last successful load are reused instead of being decoded again. It returns the decoded
// tenants to remember for the next load, and the IDs of the tenants whose Limits were reused.
//
// The reused Limits are shared by the configs of different loads, so they must be treated as read-only,
// as they already are by every reader of the runtime config.
func (l *runtimeConfigLoader) decodeRuntimeConfig(m map[string]interface{}, out *runtimeConfigValues) (decoded map[string]decodedTenantLimits, reused map[string]struct{}, _ error) {
	const overridesKey = "overrides"

	rawTenants, ok := m[overridesKey].(map[string]any)
	if !ok || len(rawTenants) == 0 {
		return nil, nil, validation.DecodeLimitsMap(m, out)
	}

	// Decoded Limits depend on the defaults they were decoded on top of. These are the default limits, and
	// the default values of the limits extensions, which can change without a call to
	// SetDefaultLimitsForYAMLUnmarshalling. If the extension defaults can't be tracked, don't reuse anything.
	extensionDefaults := validation.ExtensionDefaultsFingerprint
	if l.extensionDefaults != nil {
		extensionDefaults = l.extensionDefaults
	}
	extFingerprint, extOK := extensionDefaults()
	gen := validation.DefaultLimitsGeneration()
	if !extOK || gen != l.lastDefaultLimitsGeneration || extFingerprint != l.lastExtensionDefaults {
		l.lastTenantLimits = nil
	}
	l.lastDefaultLimitsGeneration = gen
	l.lastExtensionDefaults = extFingerprint

	// Decode everything but the tenant overrides.
	rest := make(map[string]any, len(m))
	for k, v := range m {
		if k != overridesKey {
			rest[k] = v
		}
	}
	if err := validation.DecodeLimitsMap(rest, out); err != nil {
		return nil, nil, decodeFullAfterFailure(m, err)
	}

	tenantLimits := make(map[string]*validation.Limits, len(rawTenants))
	fingerprints := make(map[string][sha256.Size]byte, len(rawTenants))
	changed := make(map[string]any)
	reused = make(map[string]struct{})
	fp := newFingerprinter()
	for tenantID, raw := range rawTenants {
		sum, ok := fp.fingerprint(raw)
		if !ok {
			changed[tenantID] = raw
			continue
		}
		fingerprints[tenantID] = sum
		if last, found := l.lastTenantLimits[tenantID]; found && last.fingerprint == sum {
			tenantLimits[tenantID] = last.limits
			reused[tenantID] = struct{}{}
			continue
		}
		changed[tenantID] = raw
	}

	if len(changed) > 0 {
		changedValues := &runtimeConfigValues{}
		if err := validation.DecodeLimitsMap(map[string]any{overridesKey: changed}, changedValues); err != nil {
			return nil, nil, decodeFullAfterFailure(m, err)
		}
		for tenantID, limits := range changedValues.TenantLimits {
			tenantLimits[tenantID] = limits
		}
	}
	out.TenantLimits = tenantLimits

	// Remember the tenants that can be reused: those with a fingerprint that decoded to some Limits.
	remembered := make(map[string]decodedTenantLimits, len(tenantLimits))
	for tenantID, limits := range tenantLimits {
		if sum, ok := fingerprints[tenantID]; ok && limits != nil {
			remembered[tenantID] = decodedTenantLimits{fingerprint: sum, limits: limits}
		}
	}
	return remembered, reused, nil
}

// fingerprinter computes SHA-256 fingerprints of raw runtime config values. Two values that decode to
// different Limits never have the same fingerprint, except for a SHA-256 collision.
type fingerprinter struct {
	buf []byte
}

func newFingerprinter() *fingerprinter { return &fingerprinter{} }

// fingerprint returns the fingerprint of v. It returns false if v contains a value of a type that is not
// produced by the YAML or JSON parsers, as such values are never reused.
func (f *fingerprinter) fingerprint(v any) ([sha256.Size]byte, bool) {
	f.buf = f.buf[:0]
	if !f.encode(v) {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256(f.buf), true
}

// encode appends an unambiguous encoding of v: each value starts with a type tag, and strings, lists and maps
// are length-prefixed. Map keys are sorted.
func (f *fingerprinter) encode(v any) bool {
	switch x := v.(type) {
	case nil:
		f.buf = append(f.buf, 'n')
	case bool:
		f.buf = append(f.buf, 'b', 0)
		if x {
			f.buf[len(f.buf)-1] = 1
		}
	case int:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'i'), uint64(x))
	case int64:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'l'), uint64(x))
	case uint64:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'u'), x)
	case float64:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'f'), math.Float64bits(x))
	case string:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 's'), uint64(len(x)))
		f.buf = append(f.buf, x...)
	case []any:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'a'), uint64(len(x)))
		for _, e := range x {
			if !f.encode(e) {
				return false
			}
		}
	case map[string]any:
		f.buf = binary.BigEndian.AppendUint64(append(f.buf, 'm'), uint64(len(x)))
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			f.buf = binary.BigEndian.AppendUint64(append(f.buf, 's'), uint64(len(k)))
			f.buf = append(f.buf, k...)
			if !f.encode(x[k]) {
				return false
			}
		}
	default:
		return false
	}
	return true
}

// decodeFullAfterFailure decodes all of m, to return the error that decoding it in one go reports, which names
// the offending path in the whole config. If that unexpectedly succeeds, the original error is returned.
func decodeFullAfterFailure(m map[string]any, original error) error {
	if err := validation.DecodeLimitsMap(m, &runtimeConfigValues{}); err != nil {
		return err
	}
	return original
}

// validateAll validates the overrides. The tenants in skipTenants are not validated.
func (l *runtimeConfigLoader) validateAll(overrides *runtimeConfigValues, skipTenants map[string]struct{}) error {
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
		if _, skip := skipTenants[tenantID]; skip {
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
