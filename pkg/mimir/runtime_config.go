// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/runtime_config.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/kv"
	"github.com/grafana/dskit/runtimeconfig"
	"github.com/grafana/dskit/services"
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

// RuntimeConfigConfig wraps dskit's runtimeconfig.Config with Mimir-specific,
// experimental options. NewRuntimeManager translates Loader into the
// appropriate dskit loader (Config.MapLoader or Config.Loader) and, when
// LimitsFilterEnabled is true, appends LimitsFilter to HTTP(S) LoadPath URLs.
type RuntimeConfigConfig struct {
	runtimeconfig.Config `yaml:",inline"`

	// Loader selects how runtime configuration files are decoded. Valid values
	// are runtimeConfigLoaderMap and runtimeConfigLoaderYAML.
	Loader string `yaml:"loader" category:"experimental"`

	// LimitsFilterEnabled appends a limits=<names> query parameter to HTTP(S)
	// runtime configuration URLs when only a subset of limits is required.
	LimitsFilterEnabled bool `yaml:"limits_filter_enabled" category:"experimental"`

	// LimitsFilter is the list of limit JSON field names required by the
	// process. It is populated programmatically before calling
	// NewRuntimeManager.
	LimitsFilter []string `yaml:"-"`
}

// RegisterFlags registers the underlying runtimeconfig.Config flags plus the
// Mimir-specific experimental flags.
func (c *RuntimeConfigConfig) RegisterFlags(f *flag.FlagSet) {
	c.Config.RegisterFlags(f)
	f.StringVar(&c.Loader, "runtime-config.loader", runtimeConfigLoaderYAML, fmt.Sprintf("Method used to decode the runtime configuration files. Supported values are: %q (decode directly using mapstructure) and %q (decode by round-tripping through YAML).", runtimeConfigLoaderMap, runtimeConfigLoaderYAML))
	f.BoolVar(&c.LimitsFilterEnabled, "runtime-config.limits-filter-enabled", false, "When enabled, append a limits query parameter to HTTP(S) runtime configuration URLs listing only the limit fields required by this process.")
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

// runtimeConfigGetter is satisfied by *runtimeconfig.Manager and *runtimeConfigService.
type runtimeConfigGetter interface {
	GetConfig() interface{}
}

// runtimeConfigNotifier extends runtimeConfigGetter with change notifications.
type runtimeConfigNotifier interface {
	runtimeConfigGetter
	CreateListenerChannel(buffer int) <-chan interface{}
}

// runtimeConfigTenantLimits provides per-tenant limit overrides based on a runtimeconfig.Manager
// that reads limits from a configuration file on disk and periodically reloads them.
type runtimeConfigTenantLimits struct {
	manager runtimeConfigGetter
}

// newTenantLimits creates a new validation.TenantLimits that loads per-tenant limit overrides from
// a runtimeconfig.Manager
func newTenantLimits(manager runtimeConfigGetter) validation.TenantLimits {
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

func (l *runtimeConfigLoader) loadFromMap(m map[string]interface{}) (interface{}, error) {
	overrides := &runtimeConfigValues{}

	if err := validation.DecodeLimitsMap(m, overrides); err != nil {
		return nil, err
	}

	if err := l.validateAll(overrides); err != nil {
		return nil, err
	}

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

func multiClientRuntimeConfigChannel(manager runtimeConfigNotifier) func() <-chan kv.MultiRuntimeConfig {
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

func ingesterInstanceLimits(manager runtimeConfigGetter) func() *ingester.InstanceLimits {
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

func compartmentEpochRouters(manager runtimeConfigGetter) func() *compartments.EpochRouters {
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

func distributorInstanceLimits(manager runtimeConfigGetter) func() *distributor.InstanceLimits {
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

func runtimeConfigHandler(runtimeCfgManager runtimeConfigGetter, defaultLimits validation.Limits) http.HandlerFunc {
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

func validateRuntimeConfigLoader(loader string) error {
	switch loader {
	case runtimeConfigLoaderMap, runtimeConfigLoaderYAML, "":
		return nil
	default:
		return fmt.Errorf("invalid runtime config loader %q: supported values are %q and %q", loader, runtimeConfigLoaderMap, runtimeConfigLoaderYAML)
	}
}

// dskitSourceParameters are the trailing ";"-separated parameters parsed by
// dskit/runtimeconfig from LoadPath entries.
var dskitSourceParameters = []string{
	";optional-on-startup",
	";optional-keep-last-value-on-failure",
}

// applyLimitsFilter returns a copy of loadPath with limits=<names> appended to
// every http:// and https:// URL that does not already set a limits query
// parameter. If limitNames is empty or covers every field of
// validation.AllLimitFieldNames(), loadPath is returned unchanged.
func applyLimitsFilter(loadPath flagext.StringSliceCSV, limitNames []string) (flagext.StringSliceCSV, error) {
	out := slices.Clone(loadPath)
	names := normalizeLimitNames(limitNames)
	if len(names) == 0 || coversAllLimits(names, validation.AllLimitFieldNames()) {
		return out, nil
	}

	filterValue := strings.Join(names, ",")
	for i, entry := range out {
		filtered, err := addLimitsQueryParam(entry, filterValue)
		if err != nil {
			return nil, fmt.Errorf("runtime config source %d: %w", i, err)
		}
		out[i] = filtered
	}
	return out, nil
}

func normalizeLimitNames(limitNames []string) []string {
	if len(limitNames) == 0 {
		return nil
	}
	names := make([]string, 0, len(limitNames))
	for _, name := range limitNames {
		if name != "" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func coversAllLimits(sortedNames, allNames []string) bool {
	if len(sortedNames) < len(allNames) {
		return false
	}
	for _, name := range allNames {
		if _, found := slices.BinarySearch(sortedNames, name); !found {
			return false
		}
	}
	return true
}

func addLimitsQueryParam(entry, filterValue string) (string, error) {
	rawURL := entry
	var suffix string
	for {
		matched := false
		for _, param := range dskitSourceParameters {
			if strings.HasSuffix(rawURL, param) {
				rawURL = strings.TrimSuffix(rawURL, param)
				suffix = param + suffix
				matched = true
				break
			}
		}
		if !matched {
			break
		}
	}

	if !isHTTPURL(rawURL) {
		return entry, nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		// Do not include rawURL (or url.Error) because it may carry credentials.
		return "", errors.New("invalid runtime config HTTP URL")
	}
	q := u.Query()
	if q.Has("limits") {
		return entry, nil
	}
	q.Set("limits", filterValue)
	u.RawQuery = q.Encode()
	return u.String() + suffix, nil
}

func isHTTPURL(s string) bool {
	return (len(s) >= 7 && strings.EqualFold(s[:7], "http://")) ||
		(len(s) >= 8 && strings.EqualFold(s[:8], "https://"))
}

// runtimeConfigService defers creating the runtimeconfig.Manager until the
// service starts, so modules initialized after initRuntimeConfig can register
// the limit field names they require via requireLimits.
type runtimeConfigService struct {
	services.Service

	cfg       *Config
	name      string
	reg       prometheus.Registerer
	logger    log.Logger
	onCreated func(*runtimeconfig.Manager)

	limitNames map[string]struct{}
	mgr        atomic.Pointer[runtimeconfig.Manager]
}

func newRuntimeConfigService(cfg *Config, name string, reg prometheus.Registerer, logger log.Logger, onCreated func(*runtimeconfig.Manager)) *runtimeConfigService {
	s := &runtimeConfigService{
		cfg:        cfg,
		name:       name,
		reg:        reg,
		logger:     logger,
		onCreated:  onCreated,
		limitNames: make(map[string]struct{}),
	}
	s.Service = services.NewBasicService(s.starting, s.running, s.stopping)
	return s
}

func (s *runtimeConfigService) requireLimits(names []string) {
	for _, name := range names {
		s.limitNames[name] = struct{}{}
	}
}

func (s *runtimeConfigService) GetConfig() interface{} {
	if s == nil {
		return nil
	}
	if mgr := s.mgr.Load(); mgr != nil {
		return mgr.GetConfig()
	}
	return nil
}

func (s *runtimeConfigService) CreateListenerChannel(buffer int) <-chan interface{} {
	if mgr := s.mgr.Load(); mgr != nil {
		return mgr.CreateListenerChannel(buffer)
	}
	ch := make(chan interface{})
	close(ch)
	return ch
}

func (s *runtimeConfigService) starting(ctx context.Context) error {
	cfg := *s.cfg
	if len(s.limitNames) > 0 {
		names := make([]string, 0, len(s.limitNames))
		for name := range s.limitNames {
			names = append(names, name)
		}
		slices.Sort(names)
		cfg.RuntimeConfig.LimitsFilter = names
	}

	mgr, err := NewRuntimeManager(&cfg, s.name, s.reg, s.logger)
	if err != nil {
		return err
	}
	s.mgr.Store(mgr)
	if s.onCreated != nil {
		s.onCreated(mgr)
	}
	if err := mgr.StartAsync(context.Background()); err != nil {
		return err
	}
	if err := mgr.AwaitRunning(ctx); err != nil {
		_ = services.StopAndAwaitTerminated(context.Background(), mgr)
		return err
	}
	return nil
}

func (s *runtimeConfigService) running(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (s *runtimeConfigService) stopping(_ error) error {
	if mgr := s.mgr.Load(); mgr != nil {
		if mgr.State() == services.Running || mgr.State() == services.Starting {
			return services.StopAndAwaitTerminated(context.Background(), mgr)
		}
	}
	return nil
}

// NewRuntimeManager returns a runtimeconfig.Manager, a services.Service that must be explicitly started to perform any work.
// cfg is initialized as necessary, before being passed to runtimeconfig.New.
func NewRuntimeManager(cfg *Config, name string, reg prometheus.Registerer, logger log.Logger) (*runtimeconfig.Manager, error) {
	if err := validateRuntimeConfigLoader(cfg.RuntimeConfig.Loader); err != nil {
		return nil, err
	}
	loader := newRuntimeConfigLoader(cfg, reg)
	rcCfg := cfg.RuntimeConfig.Config
	switch cfg.RuntimeConfig.Loader {
	case runtimeConfigLoaderMap:
		rcCfg.MapLoader = loader.loadFromMap
	case runtimeConfigLoaderYAML, "":
		rcCfg.Loader = loader.load
	}

	if cfg.RuntimeConfig.LimitsFilterEnabled {
		filteredPath, err := applyLimitsFilter(rcCfg.LoadPath, cfg.RuntimeConfig.LimitsFilter)
		if err != nil {
			return nil, err
		}
		rcCfg.LoadPath = filteredPath
	}

	// Make sure to set default limits before we start loading configuration into memory.
	validation.SetDefaultLimitsForYAMLUnmarshalling(cfg.LimitsConfig)
	ingester.SetDefaultInstanceLimitsForYAMLUnmarshalling(cfg.Ingester.DefaultLimits)
	distributor.SetDefaultInstanceLimitsForYAMLUnmarshalling(cfg.Distributor.DefaultLimits)
	return runtimeconfig.New(rcCfg, name, reg, logger)
}
