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
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

// tenantOverridesForBenchmark returns the raw (not yet decoded) overrides of a tenant, with the same shape
// the runtime config manager passes to the loader: scalars, duration strings, lists and maps.
func tenantOverridesForBenchmark(i, version int) map[string]any {
	o := map[string]any{
		"ingestion_rate":                    float64(1000 + i + version),
		"ingestion_burst_size":              200000 + i,
		"max_global_series_per_user":        150000 + i,
		"max_global_series_per_metric":      20000,
		"max_label_names_per_series":        60,
		"out_of_order_time_window":          "10m",
		"compactor_blocks_retention_period": "30d",
		"query_sharding_total_shards":       16,
		"ruler_max_rule_groups_per_tenant":  70,
		"max_fetched_chunks_per_query":      2000000,
		"drop_labels":                       []any{"__replica__", "cluster_replica"},
	}
	if i%5 == 0 {
		o["ruler_max_rule_groups_per_tenant_by_namespace"] = map[string]any{"ns-a": 5, "ns-b": 10}
	}
	return o
}

// runtimeConfigMapsForBenchmark returns versions of the raw runtime config in which every version differs
// from the previous one (and the last from the first) in the overrides of exactly changedPerVersion tenants.
func runtimeConfigMapsForBenchmark(tenants, versions, changedPerVersion int) []map[string]any {
	maps := make([]map[string]any, 0, versions)
	for v := 0; v < versions; v++ {
		overrides := make(map[string]any, tenants)
		for i := 0; i < tenants; i++ {
			bump := 0
			if i < changedPerVersion {
				bump = v + 1 // Different in every version, so these tenants change in every transition.
			}
			overrides[fmt.Sprintf("tenant-%d", i)] = tenantOverridesForBenchmark(i, bump)
		}
		maps = append(maps, map[string]any{
			"overrides":          overrides,
			"ingester_limits":    map[string]any{"max_ingestion_rate": 100000},
			"distributor_limits": map[string]any{"max_inflight_push_requests": 2000},
		})
	}
	return maps
}

func BenchmarkRuntimeConfigLoader_LoadFromMap(b *testing.B) {
	for _, tenants := range []int{1000, 5000, 20000} {
		for _, changed := range []struct {
			name  string
			count int
		}{
			{"changed=2", 2},
			{"changed=1%", tenants / 100},
			{"changed=10%", tenants / 10},
		} {
			b.Run(fmt.Sprintf("tenants=%d/%s", tenants, changed.name), func(b *testing.B) {
				versions := runtimeConfigMapsForBenchmark(tenants, 4, changed.count)
				loader := &runtimeConfigLoader{}

				// Load the first version, like a process does at start-up.
				_, err := loader.loadFromMap(versions[0])
				require.NoError(b, err)

				b.ReportAllocs()
				i := 0
				for b.Loop() {
					i++
					if _, err := loader.loadFromMap(versions[i%len(versions)]); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// referenceLoadFromMap is loadFromMap as it was before incremental decoding: it decodes the whole config at
// once with validation.DecodeLimitsMap, validates every tenant and keeps no state between loads.
func referenceLoadFromMap(l *runtimeConfigLoader, m map[string]any) (any, error) {
	overrides := &runtimeConfigValues{}
	if err := validation.DecodeLimitsMap(m, overrides); err != nil {
		return nil, err
	}
	if err := l.validateAll(overrides, nil); err != nil {
		return nil, err
	}
	l.loadCompartmentEpochs(overrides)
	return overrides, nil
}

func runtimeConfigValuesCompareOptions() []cmp.Option {
	return append(runtimeConfigCompareOptions(),
		cmp.AllowUnexported(runtimeConfigValues{}),
		cmpopts.IgnoreFields(runtimeConfigValues{}, "compartmentEpochRouters"),
	)
}

func deepCopyRawConfig(t testing.TB, m map[string]any) map[string]any {
	t.Helper()
	b, err := yaml.Marshal(m)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, yaml.Unmarshal(b, &out))
	return out
}

func tenantLimitsOf(t testing.TB, cfg any) map[string]*validation.Limits {
	t.Helper()
	require.IsType(t, &runtimeConfigValues{}, cfg)
	return cfg.(*runtimeConfigValues).TenantLimits
}

// TestRuntimeConfigLoader_LoadFromMap_IncrementalMatchesFullDecode checks that a loader that reuses the Limits
// of unchanged tenants returns the same config, or the same error, as one that decodes everything every time.
func TestRuntimeConfigLoader_LoadFromMap_IncrementalMatchesFullDecode(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	incremental := &runtimeConfigLoader{}

	current := map[string]any{}
	for i := 0; i < 12; i++ {
		current[fmt.Sprintf("tenant-%d", i)] = tenantOverridesForBenchmark(i, 0)
	}

	for step := 0; step < 400; step++ {
		next := map[string]any{}
		for id, o := range current {
			if rnd.Intn(15) == 0 {
				continue // Tenant removed.
			}
			if rnd.Intn(6) == 0 {
				o = map[string]any{"ingestion_rate": float64(rnd.Intn(1000)), "out_of_order_time_window": "5m"}
			}
			next[id] = o
		}
		if rnd.Intn(4) == 0 {
			next[fmt.Sprintf("tenant-new-%d", rnd.Intn(30))] = tenantOverridesForBenchmark(rnd.Intn(100), step)
		}
		switch rnd.Intn(25) {
		case 0:
			next["tenant-invalid"] = map[string]any{"no_such_limit": 1}
		case 1:
			next["tenant-invalid"] = map[string]any{"ingestion_rate": "not a number"}
		case 2:
			next["tenant-null"] = nil
		}
		current = next

		raw := map[string]any{"overrides": current, "ingester_limits": map[string]any{"max_ingestion_rate": float64(step)}}
		if rnd.Intn(30) == 0 {
			raw["unknown_top_level_key"] = 1
		}
		if rnd.Intn(30) == 0 {
			raw["overrides"] = map[string]any{}
		}
		input := deepCopyRawConfig(t, raw)

		want, wantErr := referenceLoadFromMap(&runtimeConfigLoader{}, deepCopyRawConfig(t, raw))
		got, gotErr := incremental.loadFromMap(input)

		if wantErr != nil {
			require.EqualError(t, gotErr, wantErr.Error(), "step %d", step)
			continue
		}
		require.NoError(t, gotErr, "step %d", step)
		require.Empty(t, cmp.Diff(want, got, runtimeConfigValuesCompareOptions()...), "step %d", step)
		require.Equal(t, deepCopyRawConfig(t, raw), input, "step %d: the input was modified", step)

		// The invalid config must not make later loads use stale or partial state.
		_ = tenantLimitsOf(t, got)
	}
}

func TestRuntimeConfigLoader_LoadFromMap_ReusesLimitsOfUnchangedTenants(t *testing.T) {
	loader := &runtimeConfigLoader{}
	raw := func(rateOfB float64) map[string]any {
		return map[string]any{"overrides": map[string]any{
			"a": map[string]any{"ingestion_rate": 1.0},
			"b": map[string]any{"ingestion_rate": rateOfB},
			"c": map[string]any{"ingestion_rate": 3.0},
		}}
	}

	first, err := loader.loadFromMap(raw(2))
	require.NoError(t, err)
	second, err := loader.loadFromMap(raw(20))
	require.NoError(t, err)

	l1, l2 := tenantLimitsOf(t, first), tenantLimitsOf(t, second)
	assert.Same(t, l1["a"], l2["a"], "unchanged tenant should reuse its Limits")
	assert.Same(t, l1["c"], l2["c"], "unchanged tenant should reuse its Limits")
	assert.NotSame(t, l1["b"], l2["b"], "changed tenant should be decoded again")
	assert.Equal(t, 2.0, l1["b"].IngestionRate, "the Limits of the previous config must not change")
	assert.Equal(t, 20.0, l2["b"].IngestionRate)
}

func TestRuntimeConfigLoader_LoadFromMap_FailedLoadsDontAffectLaterOnes(t *testing.T) {
	failOnRate := 99.0
	loader := &runtimeConfigLoader{validate: func(l *validation.Limits) error {
		if l.IngestionRate == failOnRate {
			return errors.New("rate not allowed")
		}
		return nil
	}}
	raw := func(rateOfB float64) map[string]any {
		return map[string]any{"overrides": map[string]any{
			"a": map[string]any{"ingestion_rate": 1.0},
			"b": map[string]any{"ingestion_rate": rateOfB},
		}}
	}

	first, err := loader.loadFromMap(raw(2))
	require.NoError(t, err)

	// A config rejected by the validation of a tenant.
	_, err = loader.loadFromMap(raw(failOnRate))
	require.ErrorContains(t, err, `tenant "b": rate not allowed`)

	// A config that doesn't decode.
	_, err = loader.loadFromMap(map[string]any{"overrides": map[string]any{"a": map[string]any{"ingestion_rate": 1.0}, "b": map[string]any{"bogus": 1}}})
	require.ErrorContains(t, err, "bogus")

	// Loading the original config again still reuses what was decoded before the failures.
	again, err := loader.loadFromMap(raw(2))
	require.NoError(t, err)
	assert.Same(t, tenantLimitsOf(t, first)["a"], tenantLimitsOf(t, again)["a"])
	assert.Same(t, tenantLimitsOf(t, first)["b"], tenantLimitsOf(t, again)["b"])
}

func TestRuntimeConfigLoader_LoadFromMap_ChangingDefaultsInvalidatesReusedLimits(t *testing.T) {
	t.Cleanup(func() { validation.SetDefaultLimitsForYAMLUnmarshalling(getDefaultLimits()) })

	loader := &runtimeConfigLoader{}
	raw := map[string]any{"overrides": map[string]any{"a": map[string]any{"ingestion_rate": 1.0}}}

	first, err := loader.loadFromMap(raw)
	require.NoError(t, err)

	defaults := getDefaultLimits()
	defaults.MaxLabelNamesPerSeries = 12345
	validation.SetDefaultLimitsForYAMLUnmarshalling(defaults)

	second, err := loader.loadFromMap(raw)
	require.NoError(t, err)

	assert.NotSame(t, tenantLimitsOf(t, first)["a"], tenantLimitsOf(t, second)["a"])
	assert.Equal(t, 12345, tenantLimitsOf(t, second)["a"].MaxLabelNamesPerSeries)
	assert.NotEqual(t, 12345, tenantLimitsOf(t, first)["a"].MaxLabelNamesPerSeries)
}

func TestRuntimeConfigFingerprinter(t *testing.T) {
	fp := newFingerprinter()
	sum := func(v any) ([32]byte, bool) { return fp.fingerprint(v) }

	same := func(a, b any) {
		t.Helper()
		sa, oka := sum(a)
		sb, okb := sum(b)
		require.True(t, oka)
		require.True(t, okb)
		require.Equal(t, sa, sb)
	}
	different := func(a, b any) {
		t.Helper()
		sa, oka := sum(a)
		sb, okb := sum(b)
		require.True(t, oka)
		require.True(t, okb)
		require.NotEqual(t, sa, sb)
	}

	// Map key order doesn't matter; everything else does.
	same(map[string]any{"a": 1, "b": "x"}, map[string]any{"b": "x", "a": 1})
	different(map[string]any{"a": 1}, map[string]any{"a": 2})
	different(map[string]any{"a": 1}, map[string]any{"b": 1})
	different(map[string]any{"a": 1}, map[string]any{"a": int64(1)})
	different(map[string]any{"a": 1}, map[string]any{"a": 1.0})
	different(map[string]any{"a": "1"}, map[string]any{"a": 1})
	different(map[string]any{"a": nil}, map[string]any{"a": ""})
	different(map[string]any{"a": true}, map[string]any{"a": false})
	different(map[string]any{"a": []any{"x", "y"}}, map[string]any{"a": []any{"y", "x"}})

	// Values that could blur together if lengths weren't encoded.
	different(map[string]any{"ab": "c"}, map[string]any{"a": "bc"})
	different([]any{"a", "bc"}, []any{"ab", "c"})
	different(map[string]any{"a": []any{}}, map[string]any{"a": map[string]any{}})
	different(map[string]any{"a": map[string]any{"b": "c"}}, map[string]any{"a": map[string]any{}, "b": "c"})

	// Types that the parsers don't produce have no fingerprint, anywhere in the value.
	_, ok := sum(struct{ A int }{1})
	require.False(t, ok)
	_, ok = sum(map[string]any{"a": []any{map[string]any{"b": time.Second}}})
	require.False(t, ok)
}

func TestRuntimeConfigLoader_LoadFromMap_DoesNotValidateReusedLimitsAgain(t *testing.T) {
	validated := map[*validation.Limits]int{}
	loader := &runtimeConfigLoader{validate: func(l *validation.Limits) error {
		validated[l]++
		return nil
	}}
	raw := func(rateOfB float64) map[string]any {
		return map[string]any{"overrides": map[string]any{
			"a": map[string]any{"ingestion_rate": 1.0},
			"b": map[string]any{"ingestion_rate": rateOfB},
		}}
	}

	first, err := loader.loadFromMap(raw(2))
	require.NoError(t, err)
	second, err := loader.loadFromMap(raw(20))
	require.NoError(t, err)

	l1, l2 := tenantLimitsOf(t, first), tenantLimitsOf(t, second)
	require.Same(t, l1["a"], l2["a"])
	assert.Equal(t, 1, validated[l2["a"]], "the reused Limits are already used by readers and must not be validated, and so modified, again")
	assert.Equal(t, 1, validated[l1["b"]])
	assert.Equal(t, 1, validated[l2["b"]], "decoded Limits are validated once")
}

// Readers use the Limits of the published config while the next one is loaded. Loading must not write to
// Limits that it reuses, for example by validating them again. Run with -race.
func TestRuntimeConfigLoader_LoadFromMap_DoesNotWriteToLimitsUsedByReaders(t *testing.T) {
	loader := &runtimeConfigLoader{validate: func(l *validation.Limits) error { return l.Validate() }}
	raw := func(rateOfB float64) map[string]any {
		return map[string]any{"overrides": map[string]any{
			"a": map[string]any{"metric_relabel_configs": []any{map[string]any{
				"action": "drop", "source_labels": []any{"le"}, "regex": ".+",
			}}},
			"b": map[string]any{"ingestion_rate": rateOfB},
		}}
	}

	first, err := loader.loadFromMap(raw(1))
	require.NoError(t, err)
	var published atomic.Pointer[runtimeConfigValues]
	published.Store(first.(*runtimeConfigValues))

	var stop atomic.Bool
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !stop.Load() {
				cfgs := published.Load().TenantLimits["a"].MetricRelabelConfigs
				for _, c := range cfgs {
					_ = c.NameValidationScheme
				}
			}
		}()
	}

	for i := 2; i < 300; i++ {
		next, err := loader.loadFromMap(raw(float64(i)))
		require.NoError(t, err)
		published.Store(next.(*runtimeConfigValues))
	}
	stop.Store(true)
	readers.Wait()
}

func TestRuntimeConfigLoader_LoadFromMap_ChangingExtensionDefaultsInvalidatesReusedLimits(t *testing.T) {
	fingerprint := [32]byte{1}
	fingerprintOK := true
	loader := &runtimeConfigLoader{extensionDefaults: func() ([32]byte, bool) { return fingerprint, fingerprintOK }}
	raw := func(rateOfB float64) map[string]any {
		return map[string]any{"overrides": map[string]any{
			"a": map[string]any{"ingestion_rate": 1.0},
			"b": map[string]any{"ingestion_rate": rateOfB},
		}}
	}
	load := func(rateOfB float64) map[string]*validation.Limits {
		t.Helper()
		cfg, err := loader.loadFromMap(raw(rateOfB))
		require.NoError(t, err)
		return tenantLimitsOf(t, cfg)
	}

	l1 := load(1)

	l2 := load(2)
	assert.Same(t, l1["a"], l2["a"], "same extension defaults: reuse")

	fingerprint = [32]byte{2}
	l3 := load(3)
	assert.NotSame(t, l2["a"], l3["a"], "the extension defaults changed: decode again")

	l4 := load(4)
	assert.Same(t, l3["a"], l4["a"], "same extension defaults again: reuse")

	fingerprintOK = false
	l5 := load(5)
	assert.NotSame(t, l4["a"], l5["a"], "untrackable extension defaults: decode again")
	l6 := load(6)
	assert.NotSame(t, l5["a"], l6["a"], "untrackable extension defaults: never reuse")
}
