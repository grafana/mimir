// SPDX-License-Identifier: AGPL-3.0-only

package mimir

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/runtimeconfig"
	"github.com/grafana/dskit/services"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/validation"
)

func TestApplyLimitsFilter(t *testing.T) {
	subset := []string{"max_active_series_per_user", "ingestion_rate", "ingestion_rate"}
	encodedSubset := url.Values{"limits": {"ingestion_rate,max_active_series_per_user"}}.Encode()

	t.Run("rewrites http and https URLs without mutating input", func(t *testing.T) {
		in := flagext.StringSliceCSV{
			"/etc/mimir/runtime.yaml",
			"http://limits-operator/configmap/overrides",
			"https://limits-operator/configmap/overrides?foo=bar",
			"http://limits-operator/configmap/overrides?limits=custom",
			"http://limits-operator/configmap/overrides;optional-on-startup",
			"https://limits-operator/configmap/overrides;optional-keep-last-value-on-failure",
			"http://limits-operator/configmap/overrides;v2;optional-keep-last-value-on-failure",
		}
		origCopy := append(flagext.StringSliceCSV(nil), in...)

		got, err := applyLimitsFilter(in, subset)
		require.NoError(t, err)
		assert.Equal(t, origCopy, in, "input LoadPath must not be mutated")
		assert.Equal(t, flagext.StringSliceCSV{
			"/etc/mimir/runtime.yaml",
			"http://limits-operator/configmap/overrides?" + encodedSubset,
			"https://limits-operator/configmap/overrides?foo=bar&" + encodedSubset,
			"http://limits-operator/configmap/overrides?limits=custom",
			"http://limits-operator/configmap/overrides?" + encodedSubset + ";optional-on-startup",
			"https://limits-operator/configmap/overrides?" + encodedSubset + ";optional-keep-last-value-on-failure",
			"http://limits-operator/configmap/overrides;v2?" + encodedSubset + ";optional-keep-last-value-on-failure",
		}, got)
	})

	t.Run("skips when limitNames is empty", func(t *testing.T) {
		in := flagext.StringSliceCSV{"http://limits-operator/configmap/overrides"}
		got, err := applyLimitsFilter(in, nil)
		require.NoError(t, err)
		assert.Equal(t, in, got)
	})

	t.Run("skips when limitNames covers all limits", func(t *testing.T) {
		in := flagext.StringSliceCSV{"http://limits-operator/configmap/overrides"}
		got, err := applyLimitsFilter(in, validation.AllLimitFieldNames())
		require.NoError(t, err)
		assert.Equal(t, in, got)
	})

	t.Run("does not leak URL or credentials on parse error", func(t *testing.T) {
		in := flagext.StringSliceCSV{"http://alice:supersecret@bad\x7fhost/overrides"}
		_, err := applyLimitsFilter(in, subset)
		require.EqualError(t, err, "runtime config source 0: invalid runtime config HTTP URL")
		assert.NotContains(t, err.Error(), "alice")
		assert.NotContains(t, err.Error(), "supersecret")
	})
}

func TestNewRuntimeManager_LimitsFilter(t *testing.T) {
	newServer := func(t *testing.T) (*httptest.Server, *atomic.Pointer[url.Values]) {
		t.Helper()
		var gotQuery atomic.Pointer[url.Values]
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			gotQuery.Store(&q)
			w.Header().Set("Content-Type", "application/yaml")
			_, _ = w.Write([]byte("overrides:\n  tenant-1:\n    ingestion_rate: 42\n"))
		}))
		t.Cleanup(srv.Close)
		return srv, &gotQuery
	}

	t.Run("sends limits param for strict subset and preserves dskit suffix", func(t *testing.T) {
		srv, gotQuery := newServer(t)

		var cfg Config
		flagext.DefaultValues(&cfg)
		cfg.RuntimeConfig.ReloadPeriod = time.Hour
		cfg.RuntimeConfig.LimitsFilterEnabled = true
		cfg.RuntimeConfig.LimitsFilter = []string{"max_active_series_per_user", "ingestion_rate"}
		origPath := srv.URL + "/configmap/overrides;optional-keep-last-value-on-failure"
		require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(origPath))

		mgr, err := NewRuntimeManager(&cfg, "test-filter-subset", nil, log.NewNopLogger())
		require.NoError(t, err)
		assert.Equal(t, flagext.StringSliceCSV{origPath}, cfg.RuntimeConfig.LoadPath, "LoadPath must not be mutated")

		ctx := t.Context()
		require.NoError(t, services.StartAndAwaitRunning(ctx, mgr))
		t.Cleanup(func() {
			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), mgr))
		})

		q := gotQuery.Load()
		require.NotNil(t, q)
		assert.Equal(t, "ingestion_rate,max_active_series_per_user", q.Get("limits"))

		ov := validation.NewLimitsOverrides(cfg.LimitsConfig, newTenantLimits(mgr))
		assert.Equal(t, float64(42), ov.ForUser("tenant-1").IngestionRate)
	})

	t.Run("sends no limits param in phase 1 when full validation.Limits is requested", func(t *testing.T) {
		srv, gotQuery := newServer(t)

		var cfg Config
		flagext.DefaultValues(&cfg)
		cfg.RuntimeConfig.ReloadPeriod = time.Hour
		cfg.RuntimeConfig.LimitsFilterEnabled = true
		cfg.RuntimeConfig.LimitsFilter = validation.LimitFieldNames[validation.Limits]()
		require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(srv.URL+"/configmap/overrides"))

		mgr, err := NewRuntimeManager(&cfg, "test-filter-full", nil, log.NewNopLogger())
		require.NoError(t, err)

		ctx := t.Context()
		require.NoError(t, services.StartAndAwaitRunning(ctx, mgr))
		t.Cleanup(func() {
			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), mgr))
		})

		q := gotQuery.Load()
		require.NotNil(t, q)
		assert.False(t, q.Has("limits"))
	})

	t.Run("sends no limits param when flag is disabled", func(t *testing.T) {
		srv, gotQuery := newServer(t)

		var cfg Config
		flagext.DefaultValues(&cfg)
		cfg.RuntimeConfig.ReloadPeriod = time.Hour
		cfg.RuntimeConfig.LimitsFilterEnabled = false
		cfg.RuntimeConfig.LimitsFilter = []string{"ingestion_rate"}
		require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(srv.URL+"/configmap/overrides"))

		mgr, err := NewRuntimeManager(&cfg, "test-filter-disabled", nil, log.NewNopLogger())
		require.NoError(t, err)

		ctx := t.Context()
		require.NoError(t, services.StartAndAwaitRunning(ctx, mgr))
		t.Cleanup(func() {
			require.NoError(t, services.StopAndAwaitTerminated(context.Background(), mgr))
		})

		q := gotQuery.Load()
		require.NotNil(t, q)
		assert.False(t, q.Has("limits"))
	})
}

func TestRuntimeConfigService_LimitsFilterUnion(t *testing.T) {
	testCases := []struct {
		name           string
		registrations  [][]string
		expectedLimits string // empty means no limits param expected
	}{
		{
			name:           "empty union sends no parameter",
			registrations:  nil,
			expectedLimits: "",
		},
		{
			name: "union of subsets sends sorted deduplicated names",
			registrations: [][]string{
				{"max_active_series_per_user", "max_global_series_per_user"},
				{"ingestion_rate", "max_global_series_per_user"},
			},
			expectedLimits: "ingestion_rate,max_active_series_per_user,max_global_series_per_user",
		},
		{
			name: "union covering all limits sends no parameter",
			registrations: [][]string{
				{"max_active_series_per_user"},
				validation.LimitFieldNames[validation.Limits](),
			},
			expectedLimits: "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery atomic.Pointer[url.Values]
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				gotQuery.Store(&q)
				w.Header().Set("Content-Type", "application/yaml")
				_, _ = w.Write([]byte("overrides:\n  tenant-1:\n    ingestion_rate: 99\n"))
			}))
			t.Cleanup(srv.Close)

			var cfg Config
			flagext.DefaultValues(&cfg)
			cfg.RuntimeConfig.ReloadPeriod = time.Hour
			cfg.RuntimeConfig.LimitsFilterEnabled = true
			require.NoError(t, cfg.RuntimeConfig.LoadPath.Set(srv.URL+"/configmap/overrides"))

			var createdMgr *runtimeconfig.Manager
			svc := newRuntimeConfigService(&cfg, "test-svc", nil, log.NewNopLogger(), func(mgr *runtimeconfig.Manager) {
				createdMgr = mgr
			})
			tenantLimits := newTenantLimits(svc)
			for _, names := range tc.registrations {
				svc.requireLimits(names)
			}

			ctx := t.Context()
			require.NoError(t, services.StartAndAwaitRunning(ctx, svc))
			t.Cleanup(func() {
				require.NoError(t, services.StopAndAwaitTerminated(context.Background(), svc))
			})

			require.NotNil(t, createdMgr)
			q := gotQuery.Load()
			require.NotNil(t, q)
			if tc.expectedLimits == "" {
				assert.False(t, q.Has("limits"))
			} else {
				assert.Equal(t, tc.expectedLimits, q.Get("limits"))
			}

			ov := validation.NewLimitsOverrides(cfg.LimitsConfig, tenantLimits)
			assert.Equal(t, float64(99), ov.ForUser("tenant-1").IngestionRate)
		})
	}
}
