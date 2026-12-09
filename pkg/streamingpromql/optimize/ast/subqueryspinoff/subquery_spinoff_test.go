// SPDX-License-Identifier: AGPL-3.0-only

package subqueryspinoff

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	frontendspinoff "github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
)

// TestSubquerySpinOff_Correctness confirms that spinning off subqueries from instant queries inside the
// Mimir query engine produces the same results as evaluating the original query. The test cases are
// based on those for the query-frontend subquery spin-off middleware.
func TestSubquerySpinOff_Correctness(t *testing.T) {
	data := `
		load 1m
			metric_a{env="prod", instance="a"} 0+5x300
			metric_a{env="prod", instance="b"} 0+7x300
			metric_a{env="dev", instance="a"}  0+11x300
			metric_b{env="prod", instance="a"}   0+3x300
			metric_b{env="prod", instance="b"}   0+2x300
			metric_b{env="dev", instance="a"}    0+4x300
			nonmonotonic_bucket{le="1"}   0+2x300
			nonmonotonic_bucket{le="+Inf"} 0+1x300
	`

	storage := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	evalTime := time.Unix(0, 0).Add(250 * time.Minute)

	queries := []struct {
		expr                 string
		expectSpinOffSuccess bool
		expectedInfos        []string
	}{
		// Eligible for spin-off.
		{expr: `max_over_time(rate(metric_a[1m])[2h:1m])`, expectSpinOffSuccess: true},
		{expr: `sum_over_time(rate(metric_a[5m])[2h:1m])`, expectSpinOffSuccess: true},
		{expr: `quantile_over_time(0.9, rate(metric_a[1m])[90m:30s])`, expectSpinOffSuccess: true},
		{expr: `max_over_time(sum(rate(metric_a[1m]))[2h:1m])`, expectSpinOffSuccess: true},
		{expr: `min_over_time((metric_b + metric_b)[2h:1m])`, expectSpinOffSuccess: true},
		// A spun-off subquery alongside a downstream query.
		{expr: `max_over_time(rate(metric_a[1m])[2h:1m]) + on (env, instance) avg_over_time(metric_b[1h])`, expectSpinOffSuccess: true},
		// The annotation of the spun-off subquery has the same details, such as sample counts, as without spin-off.
		{
			expr:                 `max_over_time(histogram_quantile(0.5, rate(nonmonotonic_bucket[5m]))[2h:1m])`,
			expectSpinOffSuccess: true,
			expectedInfos: []string{
				`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets +Inf to +Inf, with a max diff of 0.017, over 120 samples from 1970-01-01T02:11:00Z to 1970-01-01T04:10:00Z (1:39)`,
			},
		},

		// Not eligible for spin-off; results must still match.
		{expr: `min_over_time((metric_b * 2)[2h:1m])`, expectSpinOffSuccess: false}, // Subquery has a single selector, so it's too simple to spin off.
		{expr: `max_over_time(metric_b[2h:1m])`, expectSpinOffSuccess: false},       // Subquery is too simple to spin off.
		{expr: `sum(metric_b)`, expectSpinOffSuccess: false},
		{expr: `metric_b`, expectSpinOffSuccess: false},
		{expr: `"foo"`, expectSpinOffSuccess: false},
		{expr: `metric[5m]`, expectSpinOffSuccess: false},
	}

	baselineEngine, _ := newSubquerySpinOffTestEngine(t, false, false)

	for _, q := range queries {
		t.Run(q.expr, func(t *testing.T) {
			spinOffEngine, reg := newSubquerySpinOffTestEngine(t, true, false)

			ctx := user.InjectOrgID(context.Background(), "tenant-1")

			expected, expectedWarnings, expectedInfos := execInstantQueryWithAnnotations(t, ctx, baselineEngine, storage, q.expr, evalTime)
			actual, actualWarnings, actualInfos := execInstantQueryWithAnnotations(t, ctx, spinOffEngine, storage, q.expr, evalTime)
			require.Equal(t, expected, actual)
			require.Equal(t, expectedWarnings, actualWarnings)
			require.Equal(t, expectedInfos, actualInfos)
			if q.expectedInfos != nil {
				require.Equal(t, q.expectedInfos, actualInfos)
			}

			successCount := 0
			noSubqueriesCount := 1
			if q.expectSpinOffSuccess {
				successCount = 1
				noSubqueriesCount = 0
			}

			// We only bother checking some of the metrics here, most are covered by the tests for the Map function in pkg/frontend/querymiddleware/subqueryspinoff.
			expectedMetrics := fmt.Sprintf(`
				# HELP cortex_frontend_subquery_spinoff_attempts_total Total number of queries the query-frontend attempted to spin-off subqueries from.
				# TYPE cortex_frontend_subquery_spinoff_attempts_total counter
				cortex_frontend_subquery_spinoff_attempts_total 1
				# HELP cortex_frontend_subquery_spinoff_successes_total Total number of queries the query-frontend successfully spun off subqueries from.
				# TYPE cortex_frontend_subquery_spinoff_successes_total counter
				cortex_frontend_subquery_spinoff_successes_total %d
				# HELP cortex_frontend_subquery_spinoff_skipped_total Total number of queries the query-frontend skipped or failed to spin-off subqueries from.
				# TYPE cortex_frontend_subquery_spinoff_skipped_total counter
				cortex_frontend_subquery_spinoff_skipped_total{reason="parsing-failed"} 0
				cortex_frontend_subquery_spinoff_skipped_total{reason="mapping-failed"} 0
				cortex_frontend_subquery_spinoff_skipped_total{reason="no-subqueries"} %d
				cortex_frontend_subquery_spinoff_skipped_total{reason="too-many-downstream-queries"} 0
				`,
				successCount,
				noSubqueriesCount,
			)

			require.NoError(
				t,
				testutil.CollectAndCompare(reg, strings.NewReader(expectedMetrics),
					"cortex_frontend_subquery_spinoff_attempts_total",
					"cortex_frontend_subquery_spinoff_successes_total",
					"cortex_frontend_subquery_spinoff_skipped_total",
				),
			)
		})
	}
}

// TestSubquerySpinOff_ScalarDownstreamPreservesType is a regression test for a correctness bug:
// we must differentiate between evaluation roots containing instant vectors and scalars.
// This ensures that when the spin-off mapper wraps a scalar downstream
// expression - e.g. the "scalar(...)" operand of a vector/scalar binary operation - the
// resulting __scalar_evaluation_root__(scalar(...)) reports a scalar type at the AST level.
func TestSubquerySpinOff_ScalarDownstreamPreservesType(t *testing.T) {
	// metric_a and metric_b are identical except for __name__.
	data := `
		load 1m
			metric_a{instance="x"} 0+5x300
			metric_b{instance="x"} 0+7x300
			metric_c               0+1x300
	`

	storage := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	evalTime := time.Unix(0, 0).Add(250 * time.Minute)

	// A spinnable subquery (range >= 1h, >= 10 steps, >1 selector) so spin-off fires, whose
	// result holds two series differing only by __name__ (the empty `unless metric_missing`
	// keeps both), combined with a scalar downstream query via a __name__-dropping operator.
	expr := `last_over_time(({__name__=~"metric_a|metric_b", instance="x"} unless metric_missing)[2h:1m]) + scalar(metric_c)`

	ctx := user.InjectOrgID(context.Background(), "tenant-1")

	baselineEngine, _ := newSubquerySpinOffTestEngine(t, false, false)
	spinOffEngine, _ := newSubquerySpinOffTestEngine(t, true, false)

	baselineQuery, err := baselineEngine.NewInstantQuery(ctx, storage, nil, expr, evalTime)
	require.NoError(t, err)
	t.Cleanup(baselineQuery.Close)
	baselineRes := baselineQuery.Exec(ctx)

	spinOffQuery, err := spinOffEngine.NewInstantQuery(ctx, storage, nil, expr, evalTime)
	require.NoError(t, err)
	t.Cleanup(spinOffQuery.Close)
	spinOffRes := spinOffQuery.Exec(ctx)

	require.EqualError(t, baselineRes.Err, "vector cannot contain metrics with the same labelset")
	require.EqualErrorf(t, spinOffRes.Err, baselineRes.Err.Error(),
		"spin-off changed the query outcome: baseline errored with %s but spin-off returned %s", baselineRes.Err.Error(), spinOffRes.String())
}

// TestSubquerySpinOff_SeriesFromNameDroppingExpressionInSomeSplits checks a series that comes from a
// different side of "or" in different splits of a spun-off subquery. The pod is the leader in the first
// day and the follower in the second, so only the second day's series comes from the name-dropping "0 *".
// The series has no __name__ label, so dropping the name has no effect, and the splits must merge into one series.
func TestSubquerySpinOff_SeriesFromNameDroppingExpressionInSomeSplits(t *testing.T) {
	// Each series is in its own load command, so that the older samples are always appended first.
	// The samples of one load command are appended in random series order, and the test storage rejects
	// samples that are much older than the samples already appended.
	data := `
		load 1h
			role_info{pod="p", role="leader"}   1x23

		load 1h
			role_info{pod="p", role="follower"} _x24 1x24
	`

	storage := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	testCases := map[string]string{
		"name-dropping expression on right side": `changes((max by (pod) (role_info{role="leader"}) or (0 * max by (pod) (role_info{role="follower"})))[2d:1h])`,
		"name-dropping expression on left side":  `changes(((0 * max by (pod) (role_info{role="follower"})) or max by (pod) (role_info{role="leader"}))[2d:1h])`,
	}

	evalTime := time.Unix(0, 0).Add(47 * time.Hour)
	expected := `{pod="p"} => 1 @[169200000]`
	ctx := user.InjectOrgID(context.Background(), "tenant-1")

	for name, expr := range testCases {
		t.Run(name, func(t *testing.T) {
			for _, enableDelayedNameRemoval := range []bool{false, true} {
				t.Run(fmt.Sprintf("delayed name removal=%v", enableDelayedNameRemoval), func(t *testing.T) {
					baselineEngine, _ := newSubquerySpinOffTestEngine(t, false, enableDelayedNameRemoval)
					spinOffEngine, reg := newSubquerySpinOffTestEngine(t, true, enableDelayedNameRemoval)

					require.Equal(t, expected, execInstantQuery(t, ctx, baselineEngine, storage, expr, evalTime))
					require.Equal(t, expected, execInstantQuery(t, ctx, spinOffEngine, storage, expr, evalTime))

					// The splits are merged only if the subquery is spun off, so the test is not valid without it.
					require.NoError(t, testutil.CollectAndCompare(reg, strings.NewReader(`
						# HELP cortex_frontend_subquery_spinoff_successes_total Total number of queries the query-frontend successfully spun off subqueries from.
						# TYPE cortex_frontend_subquery_spinoff_successes_total counter
						cortex_frontend_subquery_spinoff_successes_total 1
					`), "cortex_frontend_subquery_spinoff_successes_total"))
				})
			}
		})
	}
}

func newSubquerySpinOffTestEngine(t *testing.T, enableSpinOff bool, enableDelayedNameRemoval bool) (*streamingpromql.Engine, *prometheus.Registry) {
	reg := prometheus.NewPedanticRegistry()
	opts := streamingpromql.NewTestEngineOpts()
	opts.CommonOpts.Reg = reg
	limits := streamingpromql.NewStaticQueryLimitsProvider()
	limits.EnableDelayedNameRemoval = enableDelayedNameRemoval
	opts.Limits = limits
	opts.RangeQuerySplittingAndCaching.SplitEnabled = true
	opts.RangeQuerySplittingAndCaching.SplitInterval = 24 * time.Hour
	opts.RangeQuerySplittingAndCaching.CacheEnabled = true
	opts.RangeQuerySplittingAndCaching.MinCacheExtent = querymiddleware.DefaultMinCacheExtent
	opts.RangeQuerySplittingAndCaching.CacheClient = cache.NewMockCache()
	opts.RangeQuerySplittingAndCaching.CacheMetrics = splitandcache.NewResultsCacheMetrics("query_range", opts.CommonOpts.Reg)

	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	if enableSpinOff {
		planner.RegisterASTOptimizationPass(NewOptimizationPass(spinOffEnabledLimits{}, opts.CommonOpts.NoStepSubqueryIntervalFn, frontendspinoff.Options{}, reg, log.NewNopLogger()))
	}

	engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	return engine, reg
}

func execInstantQuery(t *testing.T, ctx context.Context, engine *streamingpromql.Engine, queryable storage.Queryable, expr string, ts time.Time) string {
	q, err := engine.NewInstantQuery(ctx, queryable, nil, expr, ts)
	require.NoError(t, err)
	t.Cleanup(q.Close)

	res := q.Exec(ctx)
	require.NoError(t, res.Err)

	return res.String()
}

// execInstantQueryWithAnnotations is like execInstantQuery, but also returns the annotations as rendered for the
// user, so that they can be compared too.
func execInstantQueryWithAnnotations(t *testing.T, ctx context.Context, engine *streamingpromql.Engine, queryable storage.Queryable, expr string, ts time.Time) (result string, warnings, infos []string) {
	q, err := engine.NewInstantQuery(ctx, queryable, nil, expr, ts)
	require.NoError(t, err)
	t.Cleanup(q.Close)

	res := q.Exec(ctx)
	require.NoError(t, res.Err)

	warnings, infos = res.Warnings.AsStrings(expr, 0, 0)
	slices.Sort(warnings)
	slices.Sort(infos)
	return res.String(), warnings, infos
}

type spinOffEnabledLimits struct{}

func (spinOffEnabledLimits) SubquerySpinOffEnabled(string) bool { return true }
