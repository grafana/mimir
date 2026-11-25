// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/cortex/runtime_config_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package mimir

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/grafana/dskit/clusterutil"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/grafana/mimir/pkg/compartments"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestMain(m *testing.M) {
	validation.SetDefaultLimitsForYAMLUnmarshalling(getDefaultLimits())

	m.Run()
}

// Given limits are usually loaded via a config file, and that
// a configmap is limited to 1MB, we need to minimise the limits file.
// One way to do it is via YAML anchors.
func TestRuntimeConfigLoader_ShouldLoadAnchoredYAML(t *testing.T) {
	yamlFile := strings.NewReader(`
overrides:
  '1234': &id001
    ingestion_burst_size: 15000
    ingestion_rate: 1500
    max_global_series_per_metric: 7000
    max_global_series_per_user: 15000
    ruler_max_rule_groups_per_tenant: 20
    ruler_max_rules_per_rule_group: 20
  '1235': *id001
  '1236': *id001
`)

	loader := &runtimeConfigLoader{}
	runtimeCfg, err := loader.load(yamlFile)
	require.NoError(t, err)

	expected := getDefaultLimits()
	expected.IngestionRate = 1500
	expected.IngestionBurstSize = 15000
	expected.MaxGlobalSeriesPerUser = 15000
	expected.MaxGlobalSeriesPerMetric = 7000
	expected.RulerMaxRulesPerRuleGroup = 20
	expected.RulerMaxRuleGroupsPerTenant = 20
	expected.OTelMetricSuffixesEnabled = nil
	expected.NameValidationScheme = model.UnsetValidation

	loadedLimits := runtimeCfg.(*runtimeConfigValues).TenantLimits
	require.Equal(t, 3, len(loadedLimits))

	compareOptions := []cmp.Option{
		cmp.AllowUnexported(validation.Limits{}),
		cmpopts.IgnoreFields(validation.Limits{}, "activeSeriesMergedCustomTrackersConfig", "costAttributionMergedTrackers"),
	}

	require.Empty(t, cmp.Diff(expected, *loadedLimits["1234"], compareOptions...))
	require.Empty(t, cmp.Diff(expected, *loadedLimits["1235"], compareOptions...))
	require.Empty(t, cmp.Diff(expected, *loadedLimits["1236"], compareOptions...))
}

func TestRuntimeConfigLoader_LoadsMetadataTenantOverrides(t *testing.T) {
	tests := map[string]struct {
		input    string
		expected map[string]validation.Limits
	}{
		"omitted bool stays nil for metadata override": {
			input: `
overrides:
  'tenant-a:source=test-run':
    ingestion_rate: 200
`,
			expected: map[string]validation.Limits{
				"tenant-a:source=test-run": func() validation.Limits {
					limits := getDefaultLimits()
					limits.IngestionRate = 200
					limits.OTelMetricSuffixesEnabled = nil
					limits.NameValidationScheme = model.UnsetValidation
					return limits
				}(),
			},
		},
		"explicit bool values are preserved for tenant and global metadata overrides": {
			input: `
overrides:
  ':source=test-run':
    otel_metric_suffixes_enabled: false
  'tenant-a:source=load-test':
    otel_metric_suffixes_enabled: true
`,
			expected: map[string]validation.Limits{
				":source=test-run": func() validation.Limits {
					limits := getDefaultLimits()
					limits.OTelMetricSuffixesEnabled = boolPtr(false)
					limits.NameValidationScheme = model.UnsetValidation
					return limits
				}(),
				"tenant-a:source=load-test": func() validation.Limits {
					limits := getDefaultLimits()
					limits.OTelMetricSuffixesEnabled = boolPtr(true)
					limits.NameValidationScheme = model.UnsetValidation
					return limits
				}(),
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			loader := &runtimeConfigLoader{}
			runtimeCfg, err := loader.load(strings.NewReader(tc.input))
			require.NoError(t, err)

			loadedLimits := runtimeCfg.(*runtimeConfigValues).TenantLimits
			require.Len(t, loadedLimits, len(tc.expected))

			for userID, expected := range tc.expected {
				require.Contains(t, loadedLimits, userID)
				require.Empty(t, cmp.Diff(expected, *loadedLimits[userID], runtimeConfigCompareOptions()...))
			}
		})
	}
}

func TestRuntimeConfigLoader_ShouldLoadEmptyFile(t *testing.T) {
	yamlFile := strings.NewReader(`
# This is an empty YAML.
`)

	loader := &runtimeConfigLoader{}
	actual, err := loader.load(yamlFile)
	require.NoError(t, err)
	assert.Equal(t, &runtimeConfigValues{}, actual)
}

func TestRuntimeConfigLoader_MissingPointerFieldsAreNil(t *testing.T) {
	yamlFile := strings.NewReader(`
# This is an empty YAML.
`)
	loader := &runtimeConfigLoader{}
	actual, err := loader.load(yamlFile)
	require.NoError(t, err)

	actualCfg, ok := actual.(*runtimeConfigValues)
	require.Truef(t, ok, "expected to be able to cast %+v to runtimeConfigValues", actual)

	// Ensure that when settings are omitted, the pointers are nil. See #4228
	assert.Nil(t, actualCfg.IngesterLimits)
}

func TestRuntimeConfigLoader_ShouldReturnErrorOnMultipleDocumentsInTheConfig(t *testing.T) {
	cases := []string{
		`
---
---
`, `
---
overrides:
  '1234':
    ingestion_burst_size: 123
---
overrides:
  '1234':
    ingestion_burst_size: 123
`, `
---
# This is an empty YAML.
---
overrides:
  '1234':
    ingestion_burst_size: 123
`, `
---
overrides:
  '1234':
    ingestion_burst_size: 123
---
# This is an empty YAML.
`,
	}

	for _, tc := range cases {
		loader := &runtimeConfigLoader{}
		actual, err := loader.load(strings.NewReader(tc))
		assert.Equal(t, errMultipleDocuments, err)
		assert.Nil(t, actual)
	}
}

func TestRuntimeConfigLoader_RunsValidation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		validate func(limits *validation.Limits) error
		hasError bool
	}{
		{
			name: "successful validate doesn't return error",
			validate: func(*validation.Limits) error {
				return nil
			},
		},
		{
			name: "no validate function doesn't return error",
		},
		{
			name: "unsuccessful validate returns error",
			validate: func(*validation.Limits) error {
				return errors.New("validation failed")
			},
			hasError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loader := &runtimeConfigLoader{
				validate: tc.validate,
			}
			_, err := loader.load(strings.NewReader(`
overrides:
  '1234':
    ingestion_burst_size: 123
`))
			if tc.hasError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRuntimeConfigLoader_CompartmentEpochs(t *testing.T) {
	const epochsYAML = `
compartments_epochs:
  - type: static
    read_compartments: 1
  - start: 2026-12-01T04:00:00Z
    type: migration
    from_read_compartments: 1
    to_read_compartments: 10
    migrated_percent: %d
`
	start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	epochsWithMigratedPercent := func(migratedPercent int) compartments.Epochs {
		return compartments.Epochs{
			{Type: compartments.EpochTypeStatic, ReadCompartments: 1},
			{Start: start, Type: compartments.EpochTypeMigration, FromReadCompartments: 1, ToReadCompartments: 10, MigratedPercent: migratedPercent},
		}
	}

	newLoader := func(numReadCompartments int) (*runtimeConfigLoader, *prometheus.Registry) {
		cfg := Config{}
		flagext.DefaultValues(&cfg)
		cfg.Compartments = compartments.Config{Enabled: numReadCompartments > 0, Read: compartments.ReadConfig{NumCompartments: numReadCompartments}, Write: compartments.WriteConfig{NumCompartments: 1}}
		reg := prometheus.NewPedanticRegistry()
		return newRuntimeConfigLoader(&cfg, reg), reg
	}

	loadedEpochs := func(t *testing.T, runtimeCfg interface{}) compartments.Epochs {
		values, ok := runtimeCfg.(*runtimeConfigValues)
		require.True(t, ok)
		return values.CompartmentEpochs
	}

	requireEqualEpochs := func(t *testing.T, expected, actual compartments.Epochs) {
		require.Len(t, actual, len(expected))
		for i := range expected {
			assert.True(t, expected[i].Start.Equal(actual[i].Start), "compartment epoch %d start: expected %s, got %s", i, expected[i].Start, actual[i].Start)
			expectedEpoch, actualEpoch := expected[i], actual[i]
			expectedEpoch.Start, actualEpoch.Start = time.Time{}, time.Time{}
			assert.Equal(t, expectedEpoch, actualEpoch)
		}
	}

	hashes := func(t *testing.T, reg *prometheus.Registry) []string {
		families, err := reg.Gather()
		require.NoError(t, err)
		var values []string
		for _, family := range families {
			if family.GetName() != "compartments_epochs_hash" {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					values = append(values, label.GetValue())
				}
			}
		}
		return values
	}

	t.Run("YAML and map loaders decode the compartment epochs", func(t *testing.T) {
		input := fmt.Sprintf(epochsYAML, 25)

		loader, _ := newLoader(10)
		runtimeCfg, err := loader.load(strings.NewReader(input))
		require.NoError(t, err)
		requireEqualEpochs(t, epochsWithMigratedPercent(25), loadedEpochs(t, runtimeCfg))

		var configMap map[string]any
		require.NoError(t, yaml.Unmarshal([]byte(input), &configMap))
		loader, _ = newLoader(10)
		runtimeCfg, err = loader.loadFromMap(configMap)
		require.NoError(t, err)
		requireEqualEpochs(t, epochsWithMigratedPercent(25), loadedEpochs(t, runtimeCfg))
	})

	t.Run("compartment epochs load when compartments are disabled", func(t *testing.T) {
		loader, _ := newLoader(0)
		runtimeCfg, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 0)))
		require.NoError(t, err)
		requireEqualEpochs(t, epochsWithMigratedPercent(0), loadedEpochs(t, runtimeCfg))
	})

	t.Run("compartment epochs are checked against the maximum read compartments when compartments are disabled", func(t *testing.T) {
		loader, _ := newLoader(0)
		_, err := loader.load(strings.NewReader(fmt.Sprintf(`
compartments_epochs:
  - type: static
    read_compartments: %d
`, compartments.MaxReadCompartments+1)))
		require.ErrorIs(t, err, compartments.ErrEpochTooManyReadCompartments)
	})

	t.Run("invalid compartment epochs are rejected", func(t *testing.T) {
		loader, _ := newLoader(4)
		_, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 0)))
		require.ErrorIs(t, err, compartments.ErrEpochTooManyReadCompartments)
	})

	t.Run("the hash metric changes with each successful load", func(t *testing.T) {
		loader, reg := newLoader(10)
		assert.Empty(t, hashes(t, reg))

		_, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 0)))
		require.NoError(t, err)
		firstHashes := hashes(t, reg)
		require.Len(t, firstHashes, 1)

		_, err = loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 101)))
		require.ErrorIs(t, err, compartments.ErrEpochInvalidMigratedPercent)
		assert.Equal(t, firstHashes, hashes(t, reg))

		_, err = loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 50)))
		require.NoError(t, err)
		secondHashes := hashes(t, reg)
		require.Len(t, secondHashes, 1)
		assert.NotEqual(t, firstHashes, secondHashes)
	})

	t.Run("the hash metric has a series without compartment epochs", func(t *testing.T) {
		loader, reg := newLoader(1)
		_, err := loader.load(strings.NewReader(`overrides: {}`))
		require.NoError(t, err)
		hashesWithoutEpochs := hashes(t, reg)
		require.Len(t, hashesWithoutEpochs, 1)

		_, err = loader.load(strings.NewReader(`
compartments_epochs:
  - type: static
    read_compartments: 1
`))
		require.NoError(t, err)
		hashesWithEpochs := hashes(t, reg)
		require.Len(t, hashesWithEpochs, 1)
		assert.NotEqual(t, hashesWithoutEpochs, hashesWithEpochs)

		otherLoader, otherReg := newLoader(1)
		_, err = otherLoader.load(strings.NewReader(``))
		require.NoError(t, err)
		assert.Equal(t, hashesWithoutEpochs, hashes(t, otherReg))
	})

	loadedRouters := func(t *testing.T, runtimeCfg interface{}) *compartments.EpochRouters {
		values, ok := runtimeCfg.(*runtimeConfigValues)
		require.True(t, ok)
		return values.compartmentEpochRouters
	}

	t.Run("the loader sets the routers of the compartment epochs", func(t *testing.T) {
		loader, _ := newLoader(10)
		runtimeCfg, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 50)))
		require.NoError(t, err)

		routers := loadedRouters(t, runtimeCfg)
		require.NotNil(t, routers)
		beforeStart, afterStart := start.Add(-time.Minute).UnixMilli(), start.Add(time.Minute).UnixMilli()
		assert.Equal(t, []int{0}, routers.CompartmentsForMatchers("user-1", beforeStart, beforeStart, nil))
		assert.Equal(t, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, routers.CompartmentsForMatchers("user-1", afterStart, afterStart, nil))
	})

	t.Run("the loader reuses the routers while the compartment epochs don't change", func(t *testing.T) {
		loader, _ := newLoader(10)
		first, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 50)))
		require.NoError(t, err)
		second, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 50) + "overrides: {}\n"))
		require.NoError(t, err)
		assert.Same(t, loadedRouters(t, first), loadedRouters(t, second))

		third, err := loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 75)))
		require.NoError(t, err)
		assert.NotSame(t, loadedRouters(t, first), loadedRouters(t, third))
	})

	t.Run("the loader sets no routers without compartment epochs or when compartments are disabled", func(t *testing.T) {
		loader, _ := newLoader(10)
		runtimeCfg, err := loader.load(strings.NewReader(`overrides: {}`))
		require.NoError(t, err)
		assert.Nil(t, loadedRouters(t, runtimeCfg))

		loader, _ = newLoader(0)
		runtimeCfg, err = loader.load(strings.NewReader(fmt.Sprintf(epochsYAML, 50)))
		require.NoError(t, err)
		assert.Nil(t, loadedRouters(t, runtimeCfg))
	})
}

// loadTenantLimitsFromMap loads config with loader.loadFromMap, and returns the error and the tenant limits.
// The config is unmarshaled on every call, like on every reload by the runtimeconfig.Manager, so the
// overrides of a tenant that don't change are equal between calls, but not the same map.
func loadTenantLimitsFromMap(t *testing.T, loader *runtimeConfigLoader, config string) (map[string]*validation.Limits, error) {
	t.Helper()
	m := map[string]any{}
	require.NoError(t, yaml.Unmarshal([]byte(config), &m))
	cfg, err := loader.loadFromMap(m)
	if err != nil {
		return nil, err
	}
	return cfg.(*runtimeConfigValues).TenantLimits, nil
}

// TestRuntimeConfigLoader_LoadFromMap_ReusesLimitsOfUnchangedTenants checks that a reload keeps the decoded
// limits of a tenant whose overrides didn't change, which is what makes it cheap, and decodes the limits of a
// tenant whose overrides changed again. That the reloaded limits are right is checked by
// TestRuntimeConfigLoader_LoadFromMap_ReloadsMatchFreshLoads.
func TestRuntimeConfigLoader_LoadFromMap_ReusesLimitsOfUnchangedTenants(t *testing.T) {
	loader := &runtimeConfigLoader{}
	first, err := loadTenantLimitsFromMap(t, loader, `
overrides:
  unchanged:
    ingestion_rate: 100
  changed:
    ingestion_rate: 200
`)
	require.NoError(t, err)
	second, err := loadTenantLimitsFromMap(t, loader, `
overrides:
  unchanged:
    ingestion_rate: 100
  changed:
    ingestion_rate: 201
`)
	require.NoError(t, err)

	require.Same(t, first["unchanged"], second["unchanged"])
	require.NotSame(t, first["changed"], second["changed"])
	require.Equal(t, 201.0, second["changed"].IngestionRate)
}

// TestRuntimeConfigLoader_LoadFromMap_FailedLoadIsNotReused checks that a load that fails doesn't become the base
// of the next load: the runtimeconfig.Manager keeps the config of the last successful load then. Validation is
// the last step that can fail, after decoding the changed tenants.
func TestRuntimeConfigLoader_LoadFromMap_FailedLoadIsNotReused(t *testing.T) {
	const config = `
overrides:
  tenant:
    ingestion_rate: 100
`
	loader := &runtimeConfigLoader{validate: func(limits *validation.Limits) error {
		if limits.IngestionRate == 666 {
			return errors.New("invalid ingestion rate")
		}
		return nil
	}}
	first, err := loadTenantLimitsFromMap(t, loader, config)
	require.NoError(t, err)
	_, err = loadTenantLimitsFromMap(t, loader, `
overrides:
  tenant:
    ingestion_rate: 666
`)
	require.ErrorContains(t, err, "invalid ingestion rate")

	// Had the failed load become the base, the tenant's overrides would have changed, and been decoded again.
	third, err := loadTenantLimitsFromMap(t, loader, config)
	require.NoError(t, err)
	require.Same(t, first["tenant"], third["tenant"])
}

func TestRuntimeConfigLoader_ActiveSeriesCustomTrackersMergingShouldNotInterfereBetweenTenants(t *testing.T) {
	// Write the runtime config to a temporary file.
	runtimeConfigFile := filepath.Join(t.TempDir(), "runtime-config")
	require.NoError(t, os.WriteFile(runtimeConfigFile, []byte(`
overrides:
  'user-1': &user1
    active_series_custom_trackers:
      base:   '{foo="user_1_base"}'
      common: '{foo="user_1_base"}'

    active_series_additional_custom_trackers:
      additional: '{foo="user_1_additional"}'
      common:     '{foo="user_1_additional"}'

  # An user inheriting from another one.
  'user-2': *user1

  # An user with only base trackers configured.
  'user-3':
    active_series_custom_trackers:
      base:   '{foo="user_1_base"}'
      common: '{foo="user_1_base"}'

  # An user with only additional trackers configured.
  'user-4':
    active_series_additional_custom_trackers:
      additional: '{foo="user_1_additional"}'
      common:     '{foo="user_1_additional"}'

  # An user disabling default base trackers.
  'user-5':
    active_series_custom_trackers: {}

  # An user disabling default base trackers and adding additional trackers.
  'user-6':
    active_series_custom_trackers: {}

    active_series_additional_custom_trackers:
      additional: '{foo="user_1_additional"}'
      common:     '{foo="user_1_additional"}'
`), os.ModePerm))

	// Start the runtime config manager.
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	defaultTrackers, err := asmodel.NewCustomTrackersConfig(map[string]string{"default": `{foo="default"}`})
	require.NoError(t, err)
	cfg.LimitsConfig.ActiveSeriesBaseCustomTrackersConfig = defaultTrackers

	require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(runtimeConfigFile))
	validation.SetDefaultLimitsForYAMLUnmarshalling(cfg.LimitsConfig)

	manager, err := NewRuntimeManager(&cfg, "test", nil, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), manager))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), manager))
	})

	overrides := validation.NewOverrides(cfg.LimitsConfig, newTenantLimits(manager))

	require.Equal(t, `additional:{foo="user_1_additional"};base:{foo="user_1_base"};common:{foo="user_1_additional"}`, overrides.ActiveSeriesCustomTrackersConfig("user-1").String())
	require.Equal(t, `additional:{foo="user_1_additional"};base:{foo="user_1_base"};common:{foo="user_1_additional"}`, overrides.ActiveSeriesCustomTrackersConfig("user-2").String())
	require.Equal(t, `base:{foo="user_1_base"};common:{foo="user_1_base"}`, overrides.ActiveSeriesCustomTrackersConfig("user-3").String())
	require.Equal(t, `additional:{foo="user_1_additional"};common:{foo="user_1_additional"};default:{foo="default"}`, overrides.ActiveSeriesCustomTrackersConfig("user-4").String())
	require.Equal(t, ``, overrides.ActiveSeriesCustomTrackersConfig("user-5").String())
	require.Equal(t, `additional:{foo="user_1_additional"};common:{foo="user_1_additional"}`, overrides.ActiveSeriesCustomTrackersConfig("user-6").String())
	require.Equal(t, `default:{foo="default"}`, overrides.ActiveSeriesCustomTrackersConfig("user-without-overrides").String())
}

func TestRuntimeConfigHTTPClientClusterValidation(t *testing.T) {
	const minimalConfig = "overrides: {}\n"

	t.Run("with cluster validation label", func(t *testing.T) {
		var gotHeader string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotHeader = r.Header.Get(clusterutil.ClusterValidationLabelHeader)
			_, _ = w.Write([]byte(minimalConfig))
		}))
		t.Cleanup(srv.Close)

		cfg := Config{}
		flagext.DefaultValues(&cfg)
		cfg.RuntimeConfig.HTTPClientClusterValidation.Label = "test-cluster"
		require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(srv.URL))

		manager, err := NewRuntimeManager(&cfg, "test", nil, log.NewNopLogger())
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), manager))
		t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), manager)) })

		require.Equal(t, "test-cluster", gotHeader)
	})

	t.Run("without cluster validation label", func(t *testing.T) {
		var headerPresent bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, headerPresent = r.Header[clusterutil.ClusterValidationLabelHeader]
			_, _ = w.Write([]byte(minimalConfig))
		}))
		t.Cleanup(srv.Close)

		cfg := Config{}
		flagext.DefaultValues(&cfg)
		require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(srv.URL))

		manager, err := NewRuntimeManager(&cfg, "test", nil, log.NewNopLogger())
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), manager))
		t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), manager)) })

		require.False(t, headerPresent)
	})
}

func getDefaultLimits() validation.Limits {
	limits := validation.Limits{}
	flagext.DefaultValues(&limits)
	return limits
}

func runtimeConfigCompareOptions() []cmp.Option {
	return []cmp.Option{
		cmp.AllowUnexported(validation.Limits{}),
		cmpopts.IgnoreFields(validation.Limits{}, "activeSeriesMergedCustomTrackersConfig", "costAttributionMergedTrackers"),
	}
}

func boolPtr(v bool) *bool {
	return &v
}

func BenchmarkRuntimeConfigLoader_Load(b *testing.B) {
	for _, tenants := range []int{100, 1000, 5000, 20000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			overrides := make(map[string]map[string]int, tenants)
			for i := 0; i < tenants; i++ {
				overrides[fmt.Sprintf("tenant-%d", i)] = map[string]int{"ingestion_rate": 1000 + i, "max_global_series_per_user": 150000 + i}
			}
			data, err := yaml.Marshal(map[string]any{"overrides": overrides})
			require.NoError(b, err)
			loader := &runtimeConfigLoader{}

			b.ReportAllocs()
			for b.Loop() {
				if _, err := loader.load(bytes.NewReader(data)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkRuntimeConfigLoader_LoadFromMap reloads a runtime config in which one tenant's overrides change on
// every load, as when an automated process updates the limits of a few tenants at a time. A reload without any
// change isn't measured, because the runtimeconfig.Manager doesn't call the loader then.
func BenchmarkRuntimeConfigLoader_LoadFromMap(b *testing.B) {
	for _, tenants := range []int{100, 1000, 5000, 20000} {
		b.Run(fmt.Sprintf("tenants=%d", tenants), func(b *testing.B) {
			// The two configs only differ in the overrides of tenant-0, so loading them in turn changes one tenant
			// on every load. Each is unmarshaled on its own, like on every reload by the Manager, so the two don't
			// share the maps of the tenants that don't change.
			var configs [2]map[string]any
			for c := range configs {
				overrides := make(map[string]map[string]int, tenants)
				for i := 0; i < tenants; i++ {
					overrides[fmt.Sprintf("tenant-%d", i)] = map[string]int{"ingestion_rate": 1000 + i, "max_global_series_per_user": 150000 + i}
				}
				overrides["tenant-0"]["ingestion_rate"] += c
				data, err := yaml.Marshal(map[string]any{"overrides": overrides})
				require.NoError(b, err)
				require.NoError(b, yaml.Unmarshal(data, &configs[c]))
			}
			loader := &runtimeConfigLoader{}
			// Load the second config first, so that every measured load is a reload.
			_, err := loader.loadFromMap(configs[1])
			require.NoError(b, err)

			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if _, err := loader.loadFromMap(configs[i%2]); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}
