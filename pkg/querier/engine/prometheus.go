// SPDX-License-Identifier: AGPL-3.0-only

package engine

import (
	"context"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions" //lint:ignore faillint requestoptions is fine
	"github.com/grafana/mimir/pkg/util/limiter"                   //lint:ignore faillint limiter is fine
)

// StartTimestampsLimits provides the per-tenant default for using start timestamps in PromQL functions.
type StartTimestampsLimits interface {
	GetUseStartTimestamps(ctx context.Context) (bool, error)
}

type prometheusEngine struct {
	inner              promql.QueryEngine
	useStartTimestamps bool
	limits             StartTimestampsLimits
}

// NewPrometheusEngine configures query execution with memory tracking and start-timestamp collection.
// If limits is not nil, it provides the start timestamps default for queries that don't override it.
func NewPrometheusEngine(opts promql.EngineOpts, limits StartTimestampsLimits) promql.QueryEngine {
	return &prometheusEngine{
		inner:              limiter.NewUnlimitedMemoryTrackerPromQLEngine(promql.NewEngine(opts)),
		useStartTimestamps: opts.UseStartTimestamps,
		limits:             limits,
	}
}

func (e *prometheusEngine) NewInstantQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, qs string, ts time.Time) (promql.Query, error) {
	opts, collectStartTimestamps, err := e.resolveStartTimestamps(ctx, opts)
	if err != nil {
		return nil, err
	}
	query, err := e.inner.NewInstantQuery(ctx, q, opts, qs, ts)
	if err != nil {
		return nil, err
	}
	return &startTimestampQuery{Query: query, collectStartTimestamps: collectStartTimestamps}, nil
}

func (e *prometheusEngine) NewRangeQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, qs string, start, end time.Time, interval time.Duration) (promql.Query, error) {
	opts, collectStartTimestamps, err := e.resolveStartTimestamps(ctx, opts)
	if err != nil {
		return nil, err
	}
	query, err := e.inner.NewRangeQuery(ctx, q, opts, qs, start, end, interval)
	if err != nil {
		return nil, err
	}
	return &startTimestampQuery{Query: query, collectStartTimestamps: collectStartTimestamps}, nil
}

// resolveStartTimestamps returns whether the query uses start timestamps. If the query doesn't override it
// and the tenant default enables it, it also returns options that tell the inner engine to use them.
func (e *prometheusEngine) resolveStartTimestamps(ctx context.Context, opts promql.QueryOpts) (promql.QueryOpts, bool, error) {
	option := requestoptions.StartTimestampsUnset
	if opts != nil {
		option = requestoptions.StartTimestampOptionFromBool(opts.UseStartTimestamps())
	}
	if option != requestoptions.StartTimestampsUnset || e.useStartTimestamps || e.limits == nil {
		return opts, option.Resolve(e.useStartTimestamps), nil
	}

	tenantDefault, err := e.limits.GetUseStartTimestamps(ctx)
	if err != nil || !tenantDefault {
		return opts, false, err
	}
	return withUseStartTimestamps(opts), true, nil
}

// withUseStartTimestamps returns a copy of opts with start timestamps enabled, keeping per-query cost overrides.
func withUseStartTimestamps(opts promql.QueryOpts) promql.QueryOpts {
	enabled := true
	if opts == nil {
		return promql.NewPrometheusQueryOpts(false, 0, &enabled)
	}
	if costOpts, ok := opts.(promql.QueryCostOpts); ok {
		return promql.NewPrometheusQueryOptsWithLimits(opts.EnablePerStepStats(), opts.LookbackDelta(), costOpts.MaxSeries(), costOpts.MaxSamplesRead(), costOpts.MaxQueryDuration(), &enabled)
	}
	return promql.NewPrometheusQueryOpts(opts.EnablePerStepStats(), opts.LookbackDelta(), &enabled)
}

type startTimestampQuery struct {
	promql.Query
	collectStartTimestamps bool
}

func (q *startTimestampQuery) Exec(ctx context.Context) *promql.Result {
	// Exec may receive a different context from query construction.
	ctx = requestoptions.ContextWithStartTimestampCollection(ctx, q.collectStartTimestamps)
	return q.Query.Exec(ctx)
}
