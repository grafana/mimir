// SPDX-License-Identifier: AGPL-3.0-only

package ruler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/notifier"
	promRules "github.com/prometheus/prometheus/rules"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/ruler/rulespb"
	"github.com/grafana/mimir/pkg/ruler/rulestore"
	"github.com/grafana/mimir/pkg/ruler/rulestore/bucketclient"
	"github.com/grafana/mimir/pkg/ruler/rulestore/local"
	testutil "github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/validation"
)

func setupRulerForReloadMetricTest(t *testing.T, store rulestore.RuleStore, factory ManagerFactory) (*Ruler, *DefaultMultiTenantManager, *prometheus.Registry) {
	t.Helper()

	cfg := defaultRulerConfig(t)
	cfg.RulePath = t.TempDir()
	limits := validation.MockOverrides(nil)
	logger := testutil.NewTestingLogger(t)
	reg := prometheus.NewRegistry()

	if factory == nil {
		factory = managerMockFactory
	}

	manager, err := NewDefaultMultiTenantManager(cfg, factory, reg, logger, nil, limits, afero.NewMemMapFs())
	require.NoError(t, err)
	t.Cleanup(manager.Stop)

	r, err := newRuler(cfg, manager, reg, logger, store, limits, newMockClientsPool(cfg, logger, reg, nil))
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, cfg.Ring.Common.KVStore.Mock.CAS(ctx, RulerRingKey, func(in any) (any, bool, error) {
		d, _ := in.(*ring.Desc)
		if d == nil {
			d = ring.NewDesc()
		}
		d.AddIngester(r.lifecycler.GetInstanceID(), r.lifecycler.GetInstanceAddr(), "", ring.Tokens{1}, ring.ACTIVE, time.Now(), false, time.Time{}, nil)
		return d, true, nil
	}))
	require.NoError(t, services.StartAndAwaitRunning(ctx, r.ring))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), r.ring))
	})

	return r, manager, reg
}

func TestRuler_LastReloadSuccessful_LocalYAMLParseError(t *testing.T) {
	const (
		badUser     = "anonymous"
		healthyUser = "healthy"
		validYAML   = `groups:
  - name: mimir
    rules:
      - alert: alertmanager_notifications_failing
        expr: rate(cortex_alertmanager_notifications_failed_total[1m]) > 0
`
		invalidYAML = `groups:
  - name: mimir
    rules:
      - alert: alertmanager_notifications_failing
        expr: rate(cortex_alertmanager_notifications_failed_total[1mm]) > 0
`
	)

	rulesDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(rulesDir, badUser), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(rulesDir, healthyUser), 0o755))
	badFile := filepath.Join(rulesDir, badUser, "alert_rules.yml")
	healthyFile := filepath.Join(rulesDir, healthyUser, "alert_rules.yml")
	require.NoError(t, os.WriteFile(badFile, []byte(validYAML), 0o644))
	require.NoError(t, os.WriteFile(healthyFile, []byte(validYAML), 0o644))

	store, err := local.NewLocalRulesClient(rulestore.LocalStoreConfig{Directory: rulesDir})
	require.NoError(t, err)

	r, manager, _ := setupRulerForReloadMetricTest(t, store, nil)
	ctx := context.Background()

	// Initial valid sync: both tenants succeed.
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(badUser)))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(healthyUser)))
	initialTimestamp := promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(badUser))
	require.Greater(t, initialTimestamp, 0.0)

	// Introduce invalid PromQL duration syntax in badUser's YAML file.
	require.NoError(t, os.WriteFile(badFile, []byte(invalidYAML), 0o644))

	err = r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true)
	require.ErrorContains(t, err, "list rules to sync")
	require.ErrorContains(t, err, badUser)
	require.Equal(t, 0.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(badUser)))
	require.Equal(t, initialTimestamp, promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(badUser)))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(healthyUser)))

	// Revert to the exact previously valid YAML: even though disk files do not change,
	// lastReloadSuccessful must recover from 0 back to 1.
	require.NoError(t, os.WriteFile(badFile, []byte(validYAML), 0o644))
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(badUser)))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(healthyUser)))
}

func TestRuler_LastReloadSuccessful_InitialFailureAndDeletionCleanup(t *testing.T) {
	const (
		badUser = "bad-tenant"
		invalid = `groups: [invalid`
	)

	rulesDir := t.TempDir()
	badDir := filepath.Join(rulesDir, badUser)
	require.NoError(t, os.MkdirAll(badDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(badDir, "alert_rules.yml"), []byte(invalid), 0o644))

	store, err := local.NewLocalRulesClient(rulestore.LocalStoreConfig{Directory: rulesDir})
	require.NoError(t, err)

	r, _, reg := setupRulerForReloadMetricTest(t, store, nil)
	ctx := context.Background()

	err = r.syncRules(ctx, nil, rulerSyncReasonInitial, true)
	require.ErrorContains(t, err, "list rules to sync")
	require.Equal(t, 1, countMetricSeries(t, reg, "cortex_ruler_config_last_reload_successful"))
	require.Equal(t, 0.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", badUser))

	// Deleting the tenant cleans up the failure metric even though no manager was created.
	require.NoError(t, os.RemoveAll(badDir))
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))
	require.Equal(t, 0, countMetricSeries(t, reg, "cortex_ruler_config_last_reload_successful"))
}

type failingLoadRuleStore struct {
	rulestore.RuleStore
	loadErr error
}

func (s *failingLoadRuleStore) LoadRuleGroups(_ context.Context, _ map[string]rulespb.RuleGroupList) (rulespb.RuleGroupList, error) {
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	return nil, nil
}

func TestRuler_LastReloadSuccessful_LoadRuleGroupsErrors(t *testing.T) {
	const (
		userA = "user-a"
		userB = "user-b"
	)

	testCases := map[string]struct {
		syncUsers   []string
		loadErr     error
		cancelCtx   bool
		expectedA   float64
		expectedB   float64
		expectError bool
	}{
		"attributed load error on full sync marks only failing user": {
			loadErr:     &rulestore.UserError{UserID: userA, Err: errors.New("corrupt rule group")},
			expectedA:   0,
			expectedB:   1,
			expectError: true,
		},
		"attributed load error on partial sync marks only failing user": {
			syncUsers:   []string{userA, userB},
			loadErr:     &rulestore.UserError{UserID: userA, Err: errors.New("corrupt rule group")},
			expectedA:   0,
			expectedB:   1,
			expectError: true,
		},
		"unattributed load error on full sync marks all listed users": {
			loadErr:     errors.New("store unavailable"),
			expectedA:   0,
			expectedB:   0,
			expectError: true,
		},
		"unattributed load error on partial sync marks only synced users": {
			syncUsers:   []string{userA},
			loadErr:     errors.New("store unavailable"),
			expectedA:   0,
			expectedB:   1,
			expectError: true,
		},
		"canceled context does not mark users failed": {
			loadErr:     context.Canceled,
			cancelCtx:   true,
			expectedA:   1,
			expectedB:   1,
			expectError: true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			baseStore := newMockRuleStore(map[string]rulespb.RuleGroupList{
				userA: {createRuleGroup("g-a", userA, createRecordingRule("rec_a", "up"))},
				userB: {createRuleGroup("g-b", userB, createRecordingRule("rec_b", "up"))},
			})
			store := &failingLoadRuleStore{RuleStore: baseStore}
			r, manager, _ := setupRulerForReloadMetricTest(t, store, nil)

			ctx := context.Background()
			require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))
			initialTimestampA := promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(userA))
			require.Greater(t, initialTimestampA, 0.0)

			store.loadErr = tc.loadErr
			syncCtx := ctx
			if tc.cancelCtx {
				var cancel context.CancelFunc
				syncCtx, cancel = context.WithCancel(ctx)
				cancel()
			}

			err := r.syncRules(syncCtx, tc.syncUsers, rulerSyncReasonPeriodic, true)
			if tc.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.expectedA, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userA)))
			require.Equal(t, tc.expectedB, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userB)))
			if tc.expectedA == 0 {
				require.Equal(t, initialTimestampA, promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(userA)))
			}

			// Recovery with unchanged rules restores lastReloadSuccessful to 1.
			store.loadErr = nil
			require.NoError(t, r.syncRules(ctx, tc.syncUsers, rulerSyncReasonPeriodic, true))
			require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userA)))
			require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userB)))
		})
	}
}

type failingUpdateManager struct {
	managerMock
	updateErr func() error
}

func (m *failingUpdateManager) Update(time.Duration, []string, labels.Labels, string, promRules.GroupEvalIterationFunc) error {
	if m.updateErr != nil {
		return m.updateErr()
	}
	return nil
}

func TestDefaultMultiTenantManager_UpdateFailureStaysFailedWhenUnchanged(t *testing.T) {
	const userID = "user-1"

	var failUpdate bool
	factory := func(_ context.Context, _ string, n *notifier.Manager, _ log.Logger, _ prometheus.Registerer) RulesManager {
		return &failingUpdateManager{
			managerMock: managerMock{done: make(chan struct{}), notifier: n},
			updateErr: func() error {
				if failUpdate {
					return errors.New("update failed")
				}
				return nil
			},
		}
	}

	m, err := NewDefaultMultiTenantManager(Config{RulePath: t.TempDir()}, factory, nil, testutil.NewTestingLogger(t), nil, validation.MockOverrides(nil), afero.NewMemMapFs())
	require.NoError(t, err)
	defer m.Stop()

	ctx := context.Background()
	initial := map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_1", "up"))},
	}
	m.SyncFullRuleGroups(ctx, initial)
	require.Equal(t, 1.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))

	// Mark failed by a list/load error, then fail Update on a new config.
	m.SyncRuleGroupsFailed([]string{userID})
	failUpdate = true
	updated := map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_2", "up"))},
	}
	m.SyncFullRuleGroups(ctx, updated)
	require.Equal(t, 0.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))

	// Repeating the same config skips Update, so it must stay failed rather than recovering.
	failUpdate = false
	m.SyncFullRuleGroups(ctx, updated)
	require.Equal(t, 0.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))
}

func TestDefaultMultiTenantManager_UpdateFailureThenSyncFailureStaysFailed(t *testing.T) {
	const userID = "user-1"

	var failUpdate bool
	factory := func(_ context.Context, _ string, n *notifier.Manager, _ log.Logger, _ prometheus.Registerer) RulesManager {
		return &failingUpdateManager{
			managerMock: managerMock{done: make(chan struct{}), notifier: n},
			updateErr: func() error {
				if failUpdate {
					return errors.New("update failed")
				}
				return nil
			},
		}
	}

	m, err := NewDefaultMultiTenantManager(Config{RulePath: t.TempDir()}, factory, nil, testutil.NewTestingLogger(t), nil, validation.MockOverrides(nil), afero.NewMemMapFs())
	require.NoError(t, err)
	defer m.Stop()

	ctx := context.Background()
	v1 := map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_1", "up"))},
	}
	v2 := map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_2", "up"))},
	}

	m.SyncFullRuleGroups(ctx, v1)
	require.Equal(t, 1.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))
	ts1 := promtest.ToFloat64(m.lastReloadSuccessfulTimestamp.WithLabelValues(userID))
	require.Greater(t, ts1, 0.0)

	// Fail Update on v2 (which mapper already wrote to disk), then experience a transient
	// list/load failure. Unchanged v2 skips Update, so it must stay at 0 with ts1 intact.
	failUpdate = true
	m.SyncFullRuleGroups(ctx, v2)
	require.Equal(t, 0.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))

	time.Sleep(5 * time.Millisecond)
	m.SyncRuleGroupsFailed([]string{userID})
	m.SyncFullRuleGroups(ctx, v2)
	require.Equal(t, 0.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))
	require.Equal(t, ts1, promtest.ToFloat64(m.lastReloadSuccessfulTimestamp.WithLabelValues(userID)))

	// Reverting to v1 changes disk contents, retries Update, and recovers to 1 with a new timestamp.
	failUpdate = false
	m.SyncFullRuleGroups(ctx, v1)
	require.Equal(t, 1.0, promtest.ToFloat64(m.lastReloadSuccessful.WithLabelValues(userID)))
	require.Greater(t, promtest.ToFloat64(m.lastReloadSuccessfulTimestamp.WithLabelValues(userID)), ts1)
	require.Empty(t, m.reloadFailures)
}

func TestDefaultMultiTenantManager_UpdateFailureWithoutManagerCleanup(t *testing.T) {
	const userID = "user-no-manager"

	factory := func(_ context.Context, _ string, _ *notifier.Manager, _ log.Logger, _ prometheus.Registerer) RulesManager {
		t.Fatal("manager factory should not be called when MapRules fails")
		return nil
	}

	reg := prometheus.NewRegistry()
	m, err := NewDefaultMultiTenantManager(Config{RulePath: t.TempDir()}, factory, reg, testutil.NewTestingLogger(t), nil, validation.MockOverrides(nil), afero.NewReadOnlyFs(afero.NewMemMapFs()))
	require.NoError(t, err)
	defer m.Stop()

	ctx := context.Background()
	m.SyncFullRuleGroups(ctx, map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_1", "up"))},
	})
	require.Equal(t, 1, countMetricSeries(t, reg, "cortex_ruler_config_last_reload_successful"))
	require.Equal(t, 0.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", userID))
	require.Equal(t, reloadFailureUpdate, m.reloadFailures[userID])

	// Subsequent transient sync failure keeps the failure state as update failure.
	m.SyncRuleGroupsFailed([]string{userID})
	require.Equal(t, reloadFailureUpdate, m.reloadFailures[userID])

	// Removing the tenant clears reloadFailures and deletes its reload metrics.
	m.SyncFullRuleGroups(ctx, map[string]rulespb.RuleGroupList{})
	require.Empty(t, m.reloadFailures)
	require.Equal(t, 0, countMetricSeries(t, reg, "cortex_ruler_config_last_reload_successful"))
}

type delegatingLoadRuleStore struct {
	rulestore.RuleStore
	loadErr error
}

func (s *delegatingLoadRuleStore) LoadRuleGroups(ctx context.Context, configs map[string]rulespb.RuleGroupList) (rulespb.RuleGroupList, error) {
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	return s.RuleStore.LoadRuleGroups(ctx, configs)
}

func TestRuler_LastReloadSuccessful_UpdateFailureThenTransientLoadFailure(t *testing.T) {
	const userID = "user-1"

	var failUpdate bool
	factory := func(_ context.Context, _ string, n *notifier.Manager, _ log.Logger, _ prometheus.Registerer) RulesManager {
		return &failingUpdateManager{
			managerMock: managerMock{done: make(chan struct{}), notifier: n},
			updateErr: func() error {
				if failUpdate {
					return errors.New("update failed")
				}
				return nil
			},
		}
	}

	v1 := map[string]rulespb.RuleGroupList{userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_1", "up"))}}
	v2 := map[string]rulespb.RuleGroupList{userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_2", "up"))}}
	store := &delegatingLoadRuleStore{RuleStore: newMockRuleStore(v1)}
	r, manager, _ := setupRulerForReloadMetricTest(t, store, factory)
	ctx := context.Background()

	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))
	ts1 := promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(userID))
	require.Greater(t, ts1, 0.0)

	failUpdate = true
	store.RuleStore = newMockRuleStore(v2)
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))
	require.Equal(t, 0.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userID)))

	time.Sleep(5 * time.Millisecond)
	store.loadErr = &rulestore.UserError{UserID: userID, Err: errors.New("transient 503")}
	require.Error(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))

	store.loadErr = nil
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))
	require.Equal(t, 0.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userID)))
	require.Equal(t, ts1, promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(userID)))

	failUpdate = false
	store.RuleStore = newMockRuleStore(v1)
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues(userID)))
	require.Greater(t, promtest.ToFloat64(manager.lastReloadSuccessfulTimestamp.WithLabelValues(userID)), ts1)
}

func TestRuler_LastReloadSuccessful_PartialSyncUnattributedLoadErrorExcludesSkippedTenants(t *testing.T) {
	cfg := defaultRulerConfig(t)
	cfg.RulePath = t.TempDir()
	cfg.DisabledTenants = []string{"disabled-user"}
	limits := validation.MockOverrides(nil)
	logger := testutil.NewTestingLogger(t)
	reg := prometheus.NewRegistry()

	store := &failingLoadRuleStore{
		RuleStore: newMockRuleStore(map[string]rulespb.RuleGroupList{
			"owned-user":    {createRuleGroup("g-1", "owned-user", createRecordingRule("rec_1", "up"))},
			"disabled-user": {createRuleGroup("g-d", "disabled-user", createRecordingRule("rec_d", "up"))},
		}),
	}
	manager, err := NewDefaultMultiTenantManager(cfg, managerMockFactory, reg, logger, nil, limits, afero.NewMemMapFs())
	require.NoError(t, err)
	t.Cleanup(manager.Stop)

	r, err := newRuler(cfg, manager, reg, logger, store, limits, newMockClientsPool(cfg, logger, reg, nil))
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, cfg.Ring.Common.KVStore.Mock.CAS(ctx, RulerRingKey, func(in any) (any, bool, error) {
		d, _ := in.(*ring.Desc)
		if d == nil {
			d = ring.NewDesc()
		}
		d.AddIngester(r.lifecycler.GetInstanceID(), r.lifecycler.GetInstanceAddr(), "", ring.Tokens{1}, ring.ACTIVE, time.Now(), false, time.Time{}, nil)
		return d, true, nil
	}))
	require.NoError(t, services.StartAndAwaitRunning(ctx, r.ring))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), r.ring))
	})

	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))

	store.loadErr = errors.New("unattributed store unavailable")
	err = r.syncRules(ctx, []string{"owned-user", "disabled-user", "no-groups-user"}, rulerSyncReasonAPIChange, false)
	require.Error(t, err)

	require.Equal(t, 1, countMetricSeries(t, reg, "cortex_ruler_config_last_reload_successful"))
	require.Equal(t, 0.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", "owned-user"))
}

func TestRuler_LastReloadSuccessful_MultipleSimultaneousLocalFailures(t *testing.T) {
	const (
		validYAML = `groups:
  - name: mimir
    rules:
      - alert: good
        expr: rate(x[1m]) > 0
`
		invalidYAML = `groups:
  - name: mimir
    rules:
      - alert: bad
        expr: rate(x[1mm]) > 0
`
	)

	rulesDir := t.TempDir()
	for _, userID := range []string{"tenant-a", "tenant-b", "tenant-c"} {
		require.NoError(t, os.MkdirAll(filepath.Join(rulesDir, userID), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(rulesDir, userID, "alert_rules.yml"), []byte(validYAML), 0o644))
	}

	store, err := local.NewLocalRulesClient(rulestore.LocalStoreConfig{Directory: rulesDir})
	require.NoError(t, err)

	r, manager, _ := setupRulerForReloadMetricTest(t, store, nil)
	ctx := context.Background()
	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))

	require.NoError(t, os.WriteFile(filepath.Join(rulesDir, "tenant-a", "alert_rules.yml"), []byte(invalidYAML), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(rulesDir, "tenant-b", "alert_rules.yml"), []byte(invalidYAML), 0o644))

	err = r.syncRules(ctx, nil, rulerSyncReasonPeriodic, true)
	require.ErrorContains(t, err, "tenant-a")
	require.ErrorContains(t, err, "tenant-b")
	require.Equal(t, 0.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues("tenant-a")))
	require.Equal(t, 0.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues("tenant-b")))
	require.Equal(t, 1.0, promtest.ToFloat64(manager.lastReloadSuccessful.WithLabelValues("tenant-c")))
}

type twoTenantBarrierBucket struct {
	objstore.Bucket
	mu      sync.Mutex
	arrived int
	ready   chan struct{}
}

func (b *twoTenantBarrierBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if strings.Contains(name, "user-a") || strings.Contains(name, "user-b") {
		b.mu.Lock()
		b.arrived++
		if b.arrived == 2 {
			close(b.ready)
		}
		b.mu.Unlock()
		select {
		case <-b.ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.Bucket.Get(ctx, name)
}

func TestRuler_LastReloadSuccessful_MultipleSimultaneousBucketCorruptProtos(t *testing.T) {
	raw := objstore.NewInMemBucket()
	rs := bucketclient.NewBucketRuleStore(raw, nil, log.NewNopLogger())
	ctx := context.Background()

	require.NoError(t, rs.SetRuleGroup(ctx, "user-a", "test", createRuleGroup("g-a", "user-a", createRecordingRule("rec_a", "up"))))
	require.NoError(t, rs.SetRuleGroup(ctx, "user-b", "test", createRuleGroup("g-b", "user-b", createRecordingRule("rec_b", "up"))))
	require.NoError(t, rs.SetRuleGroup(ctx, "user-c", "test", createRuleGroup("g-c", "user-c", createRecordingRule("rec_c", "up"))))

	barrier := &twoTenantBarrierBucket{Bucket: raw, ready: make(chan struct{})}
	bs := bucketclient.NewBucketRuleStore(barrier, nil, log.NewNopLogger())
	r, _, reg := setupRulerForReloadMetricTest(t, bs, nil)

	require.NoError(t, r.syncRules(ctx, nil, rulerSyncReasonInitial, true))

	require.NoError(t, raw.Upload(ctx, "rules/user-a/dGVzdA==/Zy1h", strings.NewReader("not-a-proto")))
	require.NoError(t, raw.Upload(ctx, "rules/user-b/dGVzdA==/Zy1i", strings.NewReader("not-a-proto")))
	barrier.arrived = 0
	barrier.ready = make(chan struct{})

	err := r.syncRules(ctx, []string{"user-a", "user-b", "user-c"}, rulerSyncReasonPeriodic, true)
	require.ErrorContains(t, err, "user-a")
	require.ErrorContains(t, err, "user-b")
	require.Equal(t, 0.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", "user-a"))
	require.Equal(t, 0.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", "user-b"))
	require.Equal(t, 1.0, metricValueForUser(t, reg, "cortex_ruler_config_last_reload_successful", "user-c"))
}

type failingListRuleStore struct {
	rulestore.RuleStore
	calls atomic.Int32
}

func (s *failingListRuleStore) ListRuleGroupsForUserAndNamespace(ctx context.Context, _ string, _ string, _ ...rulestore.Option) (rulespb.RuleGroupList, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s.calls.Add(1)
	time.Sleep(10 * time.Millisecond)
	return nil, errors.New("backend 503")
}

func TestRuler_ListRuleGroupsToSyncForUsers_UnattributedErrorFailsFast(t *testing.T) {
	const totalUsers = 100
	users := make([]string, totalUsers)
	rules := make(map[string]rulespb.RuleGroupList, totalUsers)
	for i := range totalUsers {
		u := fmt.Sprintf("user-%03d", i)
		users[i] = u
		rules[u] = rulespb.RuleGroupList{createRuleGroup("g", u, createRecordingRule("rec", "up"))}
	}

	store := &failingListRuleStore{RuleStore: newMockRuleStore(rules)}
	r, _, _ := setupRulerForReloadMetricTest(t, store, nil)

	_, err := r.listRuleGroupsToSyncForUsers(context.Background(), users, rulerSyncReasonPeriodic, true)
	require.Error(t, err)
	require.Less(t, int(store.calls.Load()), totalUsers)
}

type emptyMultiErr struct{}

func (emptyMultiErr) Error() string   { return "empty multi error" }
func (emptyMultiErr) Unwrap() []error { return nil }

func TestExtractUserErrorIDs(t *testing.T) {
	userA := &rulestore.UserError{UserID: "user-a", Err: errors.New("bad a")}
	userADup := &rulestore.UserError{UserID: "user-a", Err: errors.New("bad a2")}
	userB := &rulestore.UserError{UserID: "user-b", Err: errors.New("bad b")}
	userEmpty := &rulestore.UserError{UserID: "", Err: errors.New("no user")}
	plain := errors.New("plain error")

	testCases := map[string]struct {
		err           error
		expectedUsers []string
		expectedAll   bool
	}{
		"nil": {
			err:         nil,
			expectedAll: false,
		},
		"single attributed": {
			err:           userA,
			expectedUsers: []string{"user-a"},
			expectedAll:   true,
		},
		"wrapped attributed": {
			err:           fmt.Errorf("outer: %w", userA),
			expectedUsers: []string{"user-a"},
			expectedAll:   true,
		},
		"empty user id": {
			err:         userEmpty,
			expectedAll: false,
		},
		"joined attributed with dedup": {
			err:           errors.Join(userA, userADup, userB),
			expectedUsers: []string{"user-a", "user-b"},
			expectedAll:   true,
		},
		"wrapped joined attributed": {
			err:           fmt.Errorf("load: %w", errors.Join(userA, userB)),
			expectedUsers: []string{"user-a", "user-b"},
			expectedAll:   true,
		},
		"mixed attributed and unattributed": {
			err:           errors.Join(userA, plain),
			expectedUsers: []string{"user-a"},
			expectedAll:   false,
		},
		"plain error": {
			err:         plain,
			expectedAll: false,
		},
		"empty multi error": {
			err:         emptyMultiErr{},
			expectedAll: false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			users, allAttributed := extractUserErrorIDs(tc.err)
			require.Equal(t, tc.expectedUsers, users)
			require.Equal(t, tc.expectedAll, allAttributed)
		})
	}
}

func TestDefaultMultiTenantManager_ConcurrentSyncAndFailure(t *testing.T) {
	const userID = "user-1"

	m, err := NewDefaultMultiTenantManager(Config{RulePath: t.TempDir()}, managerMockFactory, nil, testutil.NewTestingLogger(t), nil, validation.MockOverrides(nil), afero.NewMemMapFs())
	require.NoError(t, err)
	defer m.Stop()

	ctx := context.Background()
	groups := map[string]rulespb.RuleGroupList{
		userID: {createRuleGroup("g-1", userID, createRecordingRule("rec_1", "up"))},
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 50 {
			m.SyncFullRuleGroups(ctx, groups)
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			m.SyncRuleGroupsFailed([]string{userID})
		}
	}()
	wg.Wait()
}

func countMetricSeries(t *testing.T, reg *prometheus.Registry, metricName string) int {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() == metricName {
			return len(mf.GetMetric())
		}
	}
	return 0
}

func metricValueForUser(t *testing.T, reg *prometheus.Registry, metricName, userID string) float64 {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() != metricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "user" && lp.GetValue() == userID {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	t.Fatalf("metric %s for user %q not found", metricName, userID)
	return 0
}
