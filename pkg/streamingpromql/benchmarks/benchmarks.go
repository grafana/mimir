// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/blob/main/promql/bench_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package benchmarks

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// This file contains the details of the benchmarks so that tools/benchmark-query-engine can use the same information.
// tools/benchmark-query-engine needs to know the exact name of each benchmark case so that it can run each in a separate process.
// (go test -list only lists top-level tests, not sub-tests.)

var MetricSizes = []int{1, 100, 2000}

// tools/benchmark-query-engine sets this environment variable to "true" to ask the benchmark process to report its own
// peak RSS on stdout (see TestMain in comparison_test.go), as a line starting with PeakRSSOutputLinePrefix followed by
// the value in bytes.
const ReportPeakRSSEnvVar = "MIMIR_PROMQL_ENGINE_BENCHMARK_REPORT_PEAK_RSS"

const PeakRSSOutputLinePrefix = "MIMIR_PROMQL_ENGINE_BENCHMARK_PEAK_RSS_BYTES="

type BenchCase struct {
	Expr                        string
	Steps                       int
	InstantQueryOnly            bool
	IgnoreAnnotationDifferences bool
}

func (c BenchCase) Name() string {
	name := c.Expr

	switch c.Steps {
	case 0:
		name += ", instant query"
	case 1:
		name += fmt.Sprintf(", range query with %d step", c.Steps)
	default:
		name += fmt.Sprintf(", range query with %d steps", c.Steps)
	}

	return name
}

func (c BenchCase) Run(ctx context.Context, t testing.TB, start, end time.Time, interval time.Duration, engine promql.QueryEngine, q storage.Queryable) (*promql.Result, func()) {
	var qry promql.Query
	var err error

	if c.Steps == 0 {
		qry, err = engine.NewInstantQuery(ctx, q, nil, c.Expr, start)
	} else {
		qry, err = engine.NewRangeQuery(ctx, q, nil, c.Expr, start, end, interval)
	}

	if err != nil {
		require.NoError(t, err)
		return nil, nil
	}

	res := qry.Exec(ctx)

	if res.Err != nil {
		require.NoError(t, res.Err)
		return nil, nil
	}

	return res, qry.Close
}

// These test cases are taken from https://github.com/prometheus/prometheus/blob/main/promql/bench_test.go
// and enhanced/added to.
func TestCases(metricSizes []int) []BenchCase {
	cases := []BenchCase{
		// Plain retrieval.
		{
			Expr: "a_X",
		},
		// Histogram retrieval
		{
			Expr: "nh_X",
		},
		// Range vector selector.
		{
			Expr:             "a_X[1m]",
			InstantQueryOnly: true,
		},
		// Simple rate.
		{
			Expr: "rate(a_X[1m])",
		},
		{
			Expr:  "rate(a_X[1m])",
			Steps: 10000,
		},
		{
			Expr: "rate(nh_X[1m])",
		},
		{
			Expr:  "rate(nh_X[1m])",
			Steps: 10000,
		},
		{
			Expr: "rate(a_X[1m] smoothed)",
		},
		{
			Expr:  "rate(a_X[1m] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "rate(a_X[2h] smoothed)",
		},
		{
			Expr:  "rate(a_X[2h] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "delta(a_X[1m] smoothed)",
		},
		{
			Expr:  "delta(a_X[1m] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "delta(a_X[2h] smoothed)",
		},
		{
			Expr:  "delta(a_X[2h] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "rate(a_X[1m] anchored)",
		},
		{
			Expr:  "rate(a_X[1m] anchored)",
			Steps: 10000,
		},
		{
			Expr: "rate(a_X[2h] anchored)",
		},
		{
			Expr:  "rate(a_X[2h] anchored)",
			Steps: 10000,
		},
		// Native histogram equivalents of the smoothed/anchored cases above, to track parity with
		// the float implementation.
		{
			Expr: "rate(nh_X[1m] smoothed)",
		},
		{
			Expr:  "rate(nh_X[1m] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "rate(nh_X[2h] smoothed)",
		},
		{
			Expr:  "rate(nh_X[2h] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "delta(nh_X[1m] smoothed)",
		},
		{
			Expr:  "delta(nh_X[1m] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "delta(nh_X[2h] smoothed)",
		},
		{
			Expr:  "delta(nh_X[2h] smoothed)",
			Steps: 10000,
		},
		{
			Expr: "rate(nh_X[1m] anchored)",
		},
		{
			Expr:  "rate(nh_X[1m] anchored)",
			Steps: 10000,
		},
		{
			Expr: "rate(nh_X[2h] anchored)",
		},
		{
			Expr:  "rate(nh_X[2h] anchored)",
			Steps: 10000,
		},
		//// Holt-Winters and long ranges.
		//{
		//	Expr: "holt_winters(a_X[1d], 0.3, 0.3)",
		//},
		{
			Expr: "changes(a_X[1d])",
		},
		{
			Expr: "changes(nh_X[5m])",
		},
		{
			Expr: "resets(a_X[1h])",
		},
		{
			Expr: "rate(a_X[1d])",
		},
		// last_over_time only looks at the last point, so this shows the per-step cost of a long range that does not
		// depend on the function.
		{
			Expr: "last_over_time(a_X[1d])",
		},
		// Test a long range histogram. 1d slows tests down too much, so use 1h.
		{
			Expr: "rate(nh_X[1h])",
		},
		{
			Expr: "avg_over_time(a_X[1m])",
		},
		{
			Expr: "avg_over_time(nh_X[1m])",
		},
		{
			Expr: "sum_over_time(a_X[1m])",
		},
		{
			Expr: "sum_over_time(nh_X[1m])",
		},
		{
			Expr: "quantile_over_time(0.3, a_X[1m])",
		},
		//{
		//	Expr: "absent_over_time(a_X[1d])",
		//},
		// Histogram functions that are eligible to skip native histogram buckets.
		{
			Expr: `histogram_count(sum(rate(nh_X[2m])))`,
		},
		{
			Expr: `histogram_count(sum(rate(nh_X[20m])))`,
		},
		{
			Expr: `histogram_sum(sum(rate(nh_X[2m])))`,
		},
		{
			Expr: `histogram_sum(sum(rate(nh_X[20m])))`,
		},
		// Subqueries.
		{
			Expr: "sum_over_time(a_X[10m:3m])",
		},
		{
			Expr: "sum_over_time(nh_X[10m:3m])",
		},
		{
			Expr: "sum(sum_over_time(a_X[10m:3m]))",
		},
		// A long subquery range with a short subquery step, so each parent step covers many inner steps.
		{
			Expr: "max_over_time(a_X[1d:1m])",
		},
		// Unary operators.
		{
			Expr: "-a_X",
		},
		// Binary operators.
		{
			Expr: "a_X - b_X",
		},
		{
			Expr:  "a_X - b_X",
			Steps: 10000,
		},
		{
			Expr: "nh_X + nh_X",
		},
		{
			Expr: "nh_X / a_X",
		},
		{
			Expr: "a_X == b_X",
		},
		{
			Expr: "2 * a_X",
		},
		{
			Expr: "nh_X / 2",
		},
		{
			Expr: "h_X * on(l) group_left() a_X",
		},
		// Test the hint-based narrowing for group_left/group_right: the one side selects only 2
		// out of 2000 distinct "l" values, so the optimizer passes {l=~"1|3"} to the many side
		// and reduces the series it needs to fetch from ~12000 down to ~12.
		{
			Expr: `h_2000 * on(l) group_left() a_2000{l=~"[13]"}`,
		},
		{
			Expr: `a_2000{l=~"[13]"} * on(l) group_right() h_2000`,
		},
		// Test the case where one side of a binary operation has many more series than the other.
		{
			Expr: `a_100{l=~"[13579]."} - b_100`,
		},
		{
			Expr: `a_2000{l=~"1..."} - b_2000`,
		},
		{
			Expr: `a_2000{l="1234"} - b_2000`,
		},
		{
			Expr: `a_2000 - b_2000{l="1234"}`,
		},
		{
			Expr: "a_X and b_X{l=~'.*[0-4]$'}",
		},
		{
			Expr: "a_X or b_X{l=~'.*[0-4]$'}",
		},
		{
			Expr: "a_X unless b_X{l=~'.*[0-4]$'}",
		},
		{
			Expr: "a_X and b_X{l='notfound'}",
		},
		// Simple functions.
		{
			Expr: "abs(a_X)",
		},
		{
			Expr: "clamp(a_X, 100, 1000)",
		},
		{
			Expr: "label_replace(a_X, 'l2', '$1', 'l', '(.*)')",
		},
		{
			Expr: "label_join(a_X, 'l2', '-', 'l', 'l')",
		},
		{
			Expr:             "sort(a_X)",
			InstantQueryOnly: true,
		},
		// Simple aggregations.
		{
			Expr: "sum(a_X)",
		},
		{
			Expr: "sum without (l)(h_X)",
		},
		{
			Expr: "sum without (le)(h_X)",
		},
		{
			Expr: "sum(nh_X)",
		},
		{
			Expr: "sum by (l)(h_X)",
		},
		{
			Expr: "sum by (le)(h_X)",
		},
		{
			Expr: "sum by (l)(nh_X)",
		},
		{
			Expr: "avg(a_X)",
		},
		{
			Expr: "avg without (l)(h_X)",
		},
		{
			Expr: "avg without (le)(h_X)",
		},
		{
			Expr: "avg(nh_X)",
		},
		{
			Expr: "avg by (l)(h_X)",
		},
		{
			Expr: "avg by (le)(h_X)",
		},
		{
			Expr: "avg by (l)(nh_X)",
		},
		{
			Expr:  "count_values('value', h_X)", // Every sample has a different value, so this expression will produce X * 100 output series.
			Steps: 100,
		},
		{
			Expr:  "count_values('value', h_X * 0)", // Every sample has the same value (0), so this expression will produce 1 series.
			Steps: 100,
		},
		{
			Expr: "topk(1, a_X)",
		},
		{
			Expr: "topk(5, a_X)",
		},
		{
			Expr: "topk by (le) (5, h_X)",
		},

		{
			Expr: "limitk(1, a_X)",
		},
		{
			Expr: "limitk(5, a_X)",
		},
		{
			Expr: "limit_ratio(0.2, a_X)",
		},
		{
			Expr: "limit_ratio(-0.8, a_X)",
		},

		{
			Expr: "quantile(0.9, a_X)",
		},
		{
			Expr: "quantile by (le) (0.1, h_X)",
		},
		// Combinations.
		{
			Expr: "rate(a_X[1m]) + rate(b_X[1m])",
		},
		{
			Expr: "sum(a_X + b_X)",
		},
		{
			Expr: "sum by (le)(rate(h_X[1m]))",
		},
		{
			Expr: "sum without (l)(rate(a_X[1m]))",
		},
		{
			Expr: "sum without (l)(rate(a_X[1m])) / sum without (l)(rate(b_X[1m]))",
		},
		{
			Expr: "histogram_quantile(0.9, h_X)",
		},
		{
			Expr: "histogram_quantile(0.9, nh_X)",
		},
		// Label compared to blank string.
		{
			Expr:  "count({__name__!=\"\"})",
			Steps: 1,
		},
		{
			Expr:  "count({__name__!=\"\",l=\"\"})",
			Steps: 1,
		},
		// Functions which have special handling inside eval()
		{
			Expr: "timestamp(a_X)",
		},
		{
			Expr: "absent(a_X)",
		},
		// Test when no samples present
		{
			Expr: "absent(a_X > Inf)",
		},
		// Common subexpression elimination cases
		{
			Expr: "a_X + a_X",
		},
		// Multi-aggregation with quantile
		{
			Expr: "quantile(0.95, a_X) - min(a_X)",
		},
		{
			Expr: "quantile(0.95, a_X) - quantile(0.4, a_X)",
		},
		{
			Expr: "sum(a_X) + sum(a_X)",
		},
		{
			Expr: "max(a_X) - min(a_X)",
		},
		{
			Expr: "a_X / (a_X + b_X)",
		},
		{
			Expr: "sum(a_X) / (sum(a_X) + sum(b_X))",
		},
		{
			Expr: "min(a_X) / (max(a_X) + max(b_X))",
		},
		{
			Expr: "sum(sum_over_time(a_X[1m])) / sum(count_over_time(a_X[1m]))",
		},
		{
			Expr: "sum(sum_over_time(a_X[1d])) / sum(count_over_time(a_X[1d]))",
		},
		// Subset selector elimination cases
		{
			Expr: `a_X{l=~"[13579].*"} / a_X`,
		},
		{
			Expr:                        `rate(a_X{l=~"[13579].*"}[1m]) / rate(a_X[1m])`,
			IgnoreAnnotationDifferences: true, // The a_1 metric has no 'l' label, so this query selects no data, short-circuits and doesn't generate "metric might not be a counter" annotations.
		},
		{
			Expr: `sum(a_X{l=~"[13579].*"}) / sum(a_X)`,
		},
		{
			Expr:                        `sum(rate(a_X{l=~"[13579].*"}[1m])) / sum(rate(a_X[1m]))`,
			IgnoreAnnotationDifferences: true, // The a_1 metric has no 'l' label, so this query selects no data, short-circuits and doesn't generate "metric might not be a counter" annotations.
		},
		{
			Expr: `sum(a_X{l=~"[13].*"}) / sum(a_X)`,
		},
		{
			Expr:                        `sum(rate(a_X{l=~"[13].*"}[1m])) / sum(rate(a_X[1m]))`,
			IgnoreAnnotationDifferences: true, // The a_1 metric has no 'l' label, so this query selects no data, short-circuits and doesn't generate "metric might not be a counter" annotations.
		},
		// info()
		{
			Expr: `info(info_sparse_100, {__name__="target_info_X"})`,
		},
		{
			Expr: `info(info_sparse_2000, {__name__="target_info_X"})`,
		},
		{
			Expr: `info(info_dense_100, {__name__="target_info_X"})`,
		},
		{
			Expr: `info(info_dense_2000, {__name__="target_info_X"})`,
		},
		{
			// Info series whose data labels change during the query range.
			Expr: `info(info_sparse_X, {__name__="target_info_churn_X"})`,
		},
		{
			// Info series with gaps longer than the lookback delta.
			Expr: `info(info_sparse_X, {__name__="target_info_gappy_X"})`,
		},
		{
			// Two info metrics with the same identifying labels.
			Expr: `info(info_sparse_X, {__name__=~"target_info_X|build_info_X"})`,
		},
		{
			// Inner series that don't arrive in identifying-label order.
			Expr: `info(info_misaligned_X, {__name__="target_info_X"})`,
		},
		{
			// Many steps, to show costs that grow with the number of steps.
			Expr:  `info(info_sparse_X, {__name__="target_info_X"})`,
			Steps: 10000,
		},
		{
			Expr:  `info(info_misaligned_X, {__name__="target_info_X"})`,
			Steps: 10000,
		},
		// CSE eligible query that uses longer range selectors than the step
		{
			Expr:  `histogram_count(sum(rate(nh_X[1h]))) / histogram_fraction(0, +Inf, sum(increase(nh_X[1h])))`,
			Steps: 50,
		},
	}

	// X in an expr will be replaced by different metric sizes.
	tmp := []BenchCase{}
	for _, c := range cases {
		if !strings.Contains(c.Expr, "X") {
			tmp = append(tmp, c)
		} else {
			for _, count := range metricSizes {
				tmp = append(tmp, BenchCase{Expr: strings.ReplaceAll(c.Expr, "X", strconv.Itoa(count)), Steps: c.Steps, InstantQueryOnly: c.InstantQueryOnly, IgnoreAnnotationDifferences: c.IgnoreAnnotationDifferences})
			}
		}
	}
	cases = tmp

	// No step will be replaced by cases with the standard step.
	tmp = []BenchCase{}
	for _, c := range cases {
		if c.Steps != 0 || c.InstantQueryOnly {
			if c.InstantQueryOnly && c.Steps != 0 {
				panic(fmt.Sprintf("invalid test case '%v': configured as instant query with non-zero number of steps %v", c.Expr, c.Steps))
			}

			if c.Steps >= NumIntervals {
				// Note that this doesn't check we have enough data to cover any range selectors.
				panic(fmt.Sprintf("invalid test case '%v' with %v steps: test setup only creates %v steps", c.Expr, c.Steps, NumIntervals))
			}

			tmp = append(tmp, c)
		} else {
			tmp = append(tmp, BenchCase{Expr: c.Expr, Steps: 0, IgnoreAnnotationDifferences: c.IgnoreAnnotationDifferences})
			tmp = append(tmp, BenchCase{Expr: c.Expr, Steps: 100, IgnoreAnnotationDifferences: c.IgnoreAnnotationDifferences})
			tmp = append(tmp, BenchCase{Expr: c.Expr, Steps: 1000, IgnoreAnnotationDifferences: c.IgnoreAnnotationDifferences})
			// Important: if adding test cases with larger numbers of steps, make sure to adjust NumIntervals as well.
		}
	}

	return tmp
}
