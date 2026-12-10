// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"context"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize"
)

// NewPlanner returns an MQE query planner with the given AST passes registered after the default ones.
func NewPlanner(passes ...optimize.ASTOptimizationPass) (*streamingpromql.QueryPlanner, error) {
	planner, err := streamingpromql.NewQueryPlanner(streamingpromql.NewTestEngineOpts(), streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	if err != nil {
		return nil, err
	}
	for _, p := range passes {
		planner.RegisterASTOptimizationPass(p)
	}
	return planner, nil
}

// NewEngine returns an in-process MQE engine with the given AST passes.
func NewEngine(passes ...optimize.ASTOptimizationPass) (promql.QueryEngine, error) {
	planner, err := NewPlanner(passes...)
	if err != nil {
		return nil, err
	}
	return streamingpromql.NewEngine(streamingpromql.NewTestEngineOpts(), stats.NewQueryMetrics(nil), planner)
}

// Instant evaluates expr at ts. The caller must close the returned query.
func Instant(ctx context.Context, eng promql.QueryEngine, q storage.Queryable, expr string, ts time.Time) (promql.Query, *promql.Result, error) {
	query, err := eng.NewInstantQuery(ctx, q, nil, expr, ts)
	if err != nil {
		return nil, nil, err
	}
	res := query.Exec(ctx)
	if res.Err != nil {
		query.Close()
		return nil, nil, res.Err
	}
	return query, res, nil
}

// SeriesCount returns the number of series in a query result.
func SeriesCount(res *promql.Result) int {
	switch v := res.Value.(type) {
	case promql.Vector:
		return len(v)
	case promql.Matrix:
		return len(v)
	}
	return 1
}

// CountLegs evaluates every leg at ts and returns the number of series per leg and in total.
func CountLegs(ctx context.Context, eng promql.QueryEngine, q storage.Queryable, legs []parser.Expr, ts time.Time) ([]int, int, error) {
	var per []int
	total := 0
	for _, leg := range legs {
		query, res, err := Instant(ctx, eng, q, leg.String(), ts)
		if err != nil {
			return nil, 0, err
		}
		n := SeriesCount(res)
		query.Close()
		per = append(per, n)
		total += n
	}
	return per, total, nil
}
