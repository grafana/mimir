// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/web/api/v1/api.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors.

package querymiddleware

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/regexp"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/promql"
	"go.opentelemetry.io/otel"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/querydetails"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	day                                               = 24 * time.Hour
	queryRangePathSuffix                              = "/api/v1/query_range"
	instantQueryPathSuffix                            = "/api/v1/query"
	queryRangeCostPathSuffix                          = "/api/v1/query_range_cost"
	instantQueryCostPathSuffix                        = "/api/v1/query_cost"
	cardinalityLabelNamesPathSuffix                   = "/api/v1/cardinality/label_names"
	cardinalityLabelValuesPathSuffix                  = "/api/v1/cardinality/label_values"
	cardinalityActiveSeriesPathSuffix                 = "/api/v1/cardinality/active_series"
	cardinalityActiveNativeHistogramMetricsPathSuffix = "/api/v1/cardinality/active_native_histogram_metrics"
	cardinalityEstimatePathSuffix                     = "/api/v1/cardinality/estimate"
	labelNamesPathSuffix                              = "/api/v1/labels"
	remoteReadPathSuffix                              = "/api/v1/read"
	seriesPathSuffix                                  = "/api/v1/series"

	queryTypeInstant                      = "query"
	queryTypeRange                        = "query_range"
	queryTypeRemoteRead                   = "remote_read"
	queryTypeCardinality                  = "cardinality"
	queryTypeLabels                       = "label_names_and_values"
	queryTypeActiveSeries                 = "active_series"
	queryTypeActiveNativeHistogramMetrics = "active_native_histogram_metrics"
	queryTypeQueryCost                    = "query_cost"
	queryTypeOther                        = "other"

	EnableRemoteExecutionFlag = "query-frontend.enable-remote-execution"
	UseMQEForShardingFlag     = "query-frontend.use-mimir-query-engine-for-sharding"
	ShardedQueriesFlag        = "query-frontend.parallelize-shardable-queries"
)

var (
	tracer                = otel.Tracer("pkg/querymiddleware")
	labelValuesPathSuffix = regexp.MustCompile(`\/api\/v1\/label\/([^\/]+)\/values$`)
)

// Config for query_range middleware chain.
type Config struct {
	SplitQueriesByInterval              time.Duration                    `yaml:"split_queries_by_interval" category:"advanced"`
	ResultsCache                        ResultsCacheConfig               `yaml:"results_cache"`
	CardinalityEstimationCache          CardinalityEstimationCacheConfig `yaml:"cardinality_estimation_cache" category:"experimental"`
	CacheResults                        bool                             `yaml:"cache_results"`
	UseMQEForSplittingAndCachingResults bool                             `yaml:"use_mimir_query_engine_for_splitting_and_caching_results" category:"experimental"`
	CacheErrors                         bool                             `yaml:"cache_errors"`
	MaxRetries                          int                              `yaml:"max_retries" category:"advanced"`
	NotRunningTimeout                   time.Duration                    `yaml:"not_running_timeout" category:"advanced"`
	ShardedQueries                      bool                             `yaml:"parallelize_shardable_queries"`
	EnableRemoteExecution               bool                             `yaml:"enable_remote_execution" category:"experimental"`
	UseMQEForSharding                   bool                             `yaml:"use_mimir_query_engine_for_sharding" category:"experimental"`
	RewriteQueriesHistogram             bool                             `yaml:"rewrite_histogram_queries" category:"experimental"`
	TargetSeriesPerShard                uint64                           `yaml:"query_sharding_target_series_per_shard" category:"advanced"`
	ActiveSeriesMaxShardConcurrency     int                              `yaml:"active_series_max_shard_concurrency" category:"experimental"`
	ActiveSeriesFramedResponses         bool                             `yaml:"active_series_framed_responses" category:"experimental"`

	SubquerySpinOff subqueryspinoff.Options `yaml:",inline"`

	// CacheKeyGenerator allows to inject a CacheKeyGenerator to use for generating cache keys.
	// If nil, the querymiddleware package uses a DefaultCacheKeyGenerator with SplitQueriesByInterval.
	CacheKeyGenerator CacheKeyGenerator `yaml:"-"`

	// CardinalityEstimationCacheClient allows to inject the cache used for cardinality estimates.
	// If nil, the querymiddleware package uses the results cache.
	CardinalityEstimationCacheClient cache.Cache `yaml:"-"`

	// ExtraInstantQueryMiddlewares and ExtraRangeQueryMiddlewares allows to
	// inject custom middlewares into the middleware chain of instant and
	// range queries. These middlewares will be placed right after default
	// middlewares and before the query sharding middleware, in order to avoid
	// interfering with core functionality.
	ExtraInstantQueryMiddlewares []MetricsQueryMiddleware `yaml:"-"`
	ExtraRangeQueryMiddlewares   []MetricsQueryMiddleware `yaml:"-"`

	InternalFunctionNames FunctionNamesSet `yaml:"-"`

	ExtraPropagateHeaders flagext.StringSliceCSV `yaml:"extra_propagated_headers" category:"advanced"`

	QueryResultResponseFormat string `yaml:"query_result_response_format"`
}

// RegisterFlags adds the flags required to config this to the given FlagSet.
func (cfg *Config) RegisterFlags(f *flag.FlagSet) {
	const splitQueriesByIntervalFlag = "query-frontend.split-queries-by-interval"
	const cacheResultsFlag = "query-frontend.cache-results"
	f.IntVar(&cfg.MaxRetries, "query-frontend.max-retries-per-request", 5, "Maximum number of retries for a single request; beyond this, the downstream error is returned.")
	f.DurationVar(&cfg.NotRunningTimeout, "query-frontend.not-running-timeout", 2*time.Second, "Maximum time to wait for the query-frontend to become ready before rejecting requests received before the frontend was ready. 0 to disable (i.e. fail immediately if a request is received while the frontend is still starting up)")
	f.DurationVar(&cfg.SplitQueriesByInterval, splitQueriesByIntervalFlag, 24*time.Hour, "Split range queries by an interval and execute in parallel. You should use a multiple of 24 hours to optimize querying blocks. 0 to disable it.")
	f.BoolVar(&cfg.CacheResults, cacheResultsFlag, false, "Cache query results.")
	f.BoolVar(&cfg.UseMQEForSplittingAndCachingResults, "query-frontend.use-mimir-query-engine-for-splitting-and-caching-results", true, fmt.Sprintf("Set to true to enable performing splitting range queries by interval and caching inside the Mimir query engine (MQE), and spinning off subqueries from instant queries inside MQE. This only has an effect if the corresponding feature is enabled (with -%v=true, -%v=true or -%v=true, respectively). Requires MQE, remote execution and sharding inside MQE to be enabled.", splitQueriesByIntervalFlag, cacheResultsFlag, validation.SubquerySpinOffEnabledFlag))
	f.BoolVar(&cfg.CacheErrors, "query-frontend.cache-errors", false, "Cache non-transient errors from queries.")
	f.BoolVar(&cfg.ShardedQueries, ShardedQueriesFlag, true, "True to enable query sharding.")
	f.BoolVar(&cfg.EnableRemoteExecution, EnableRemoteExecutionFlag, true, "If set to true and the Mimir query engine is in use, use remote execution to evaluate queries in queriers.")
	f.BoolVar(&cfg.UseMQEForSharding, UseMQEForShardingFlag, true, fmt.Sprintf("Set to true to enable performing query sharding inside the Mimir query engine (MQE). Requires remote execution and MQE to be enabled. Has no effect if sharding is not enabled with -%s=true", ShardedQueriesFlag))
	f.BoolVar(&cfg.RewriteQueriesHistogram, "query-frontend.rewrite-histogram-queries", false, "Set to true to enable rewriting histogram queries for a more efficient order of execution.")
	f.Uint64Var(&cfg.TargetSeriesPerShard, "query-frontend.query-sharding-target-series-per-shard", 0, "How many series a single sharded partial query should load at most. This is not a strict requirement guaranteed to be honoured by query sharding, but a hint given to the query sharding when the query execution is initially planned. 0 to disable cardinality-based hints.")
	f.IntVar(&cfg.ActiveSeriesMaxShardConcurrency, "query-frontend.active-series-max-shard-concurrency", 0, "Maximum number of sharded active series (and active native histogram metrics) sub-requests dispatched and merged concurrently within a single request. This bounds the resource usage caused by fanning out to a large number of shards, both on queriers and on the query-frontend. 0 to disable the limit.")
	f.BoolVar(&cfg.ActiveSeriesFramedResponses, "query-frontend.active-series-framed-responses", false, "Request active series responses from queriers in a length-delimited framed format that the query-frontend can merge using significantly less CPU. Queriers that don't support the format fall back to JSON transparently.")
	f.BoolVar(&cfg.SubquerySpinOff.SpinOffSimpleSubqueries, "query-frontend.subquery-spin-off-simple-subqueries", false, fmt.Sprintf("Set to true to spin off subqueries whose inner expression is considered simple. Has no effect unless subquery spin-off is enabled with -%s=true.", validation.SubquerySpinOffEnabledFlag))
	f.BoolVar(&cfg.SubquerySpinOff.SpinOffWithExcessDownstreamQueries, "query-frontend.subquery-spin-off-with-excess-downstream-queries", false, fmt.Sprintf("Set to true to spin off subqueries even when the query contains more downstream queries than spun-off subqueries. Has no effect unless subquery spin-off is enabled with -%s=true.", validation.SubquerySpinOffEnabledFlag))
	f.Var(&cfg.ExtraPropagateHeaders, "query-frontend.extra-propagated-headers", "Comma-separated list of request header names to allow to pass through to the rest of the query path. This is in addition to a list of required headers that the read path needs.")
	f.StringVar(&cfg.QueryResultResponseFormat, "query-frontend.query-result-response-format", formatProtobuf, fmt.Sprintf("Format to use when retrieving query results from queriers. Supported values: %s", strings.Join(allFormats, ", ")))
	cfg.ResultsCache.RegisterFlags(f)
	cfg.CardinalityEstimationCache.RegisterFlags(f)

	// This field isn't user-configurable, but we still need to set a default value so that subsequent Add() calls don't panic due to a nil map.
	cfg.InternalFunctionNames = FunctionNamesSet{}
}

// Validate validates the config.
func (cfg *Config) Validate() error {
	if cfg.CacheResults {
		if cfg.SplitQueriesByInterval <= 0 {
			return errors.New("-query-frontend.cache-results may only be enabled in conjunction with -query-frontend.split-queries-by-interval. Please set the latter")
		}
	}

	if cfg.CacheResults || cfg.CacheErrors || cfg.CardinalityBasedShardingEnabled() {
		if err := cfg.ResultsCache.Validate(); err != nil {
			return errors.Wrap(err, "invalid query-frontend results cache config")
		}
	}

	if err := cfg.CardinalityEstimationCache.Validate(); err != nil {
		return errors.Wrap(err, "invalid query-frontend cardinality estimation cache config")
	}

	if !slices.Contains(allFormats, cfg.QueryResultResponseFormat) {
		return fmt.Errorf("unknown query result response format '%s'. Supported values: %s", cfg.QueryResultResponseFormat, strings.Join(allFormats, ", "))
	}
	return nil
}

func (cfg *Config) CardinalityBasedShardingEnabled() bool {
	return cfg.TargetSeriesPerShard > 0
}

func (cfg *Config) isPruningQueriesEnabled() bool {
	return cfg.RewriteQueriesHistogram
}

// HandlerFunc is like http.HandlerFunc, but for MetricsQueryHandler.
type HandlerFunc func(context.Context, MetricsQueryRequest) (Response, error)

// Do implements MetricsQueryHandler.
func (q HandlerFunc) Do(ctx context.Context, req MetricsQueryRequest) (Response, error) {
	return q(ctx, req)
}

// MetricsQueryHandler is like http.Handler, but specifically for Prometheus query and query_range calls.
type MetricsQueryHandler interface {
	Do(context.Context, MetricsQueryRequest) (Response, error)
}

// LabelsHandlerFunc is like http.HandlerFunc, but for LabelsQueryHandler.
type LabelsHandlerFunc func(context.Context, LabelsSeriesQueryRequest) (Response, error)

// Do implements LabelsQueryHandler.
func (q LabelsHandlerFunc) Do(ctx context.Context, req LabelsSeriesQueryRequest) (Response, error) {
	return q(ctx, req)
}

// LabelsQueryHandler is like http.Handler, but specifically for Prometheus label names and values calls.
type LabelsQueryHandler interface {
	Do(context.Context, LabelsSeriesQueryRequest) (Response, error)
}

// MetricsQueryMiddlewareFunc is like http.HandlerFunc, but for MetricsQueryMiddleware.
type MetricsQueryMiddlewareFunc func(MetricsQueryHandler) MetricsQueryHandler

// Wrap implements MetricsQueryMiddleware.
func (q MetricsQueryMiddlewareFunc) Wrap(h MetricsQueryHandler) MetricsQueryHandler {
	return q(h)
}

// MetricsQueryMiddleware is a higher order MetricsQueryHandler.
type MetricsQueryMiddleware interface {
	Wrap(MetricsQueryHandler) MetricsQueryHandler
}

// MergeMetricsQueryMiddlewares produces a middleware that applies multiple middleware in turn;
// ie Merge(f,g,h).Wrap(handler) == f.Wrap(g.Wrap(h.Wrap(handler)))
func MergeMetricsQueryMiddlewares(middleware ...MetricsQueryMiddleware) MetricsQueryMiddleware {
	return MetricsQueryMiddlewareFunc(func(next MetricsQueryHandler) MetricsQueryHandler {
		for i := len(middleware) - 1; i >= 0; i-- {
			next = middleware[i].Wrap(next)
		}
		return next
	})
}

// Tripperware is a signature for all http client-side middleware.
type Tripperware func(http.RoundTripper) http.RoundTripper

// MergeTripperwares produces a tripperware that applies multiple tripperware in turn;
// ie Merge(f,g,h).Wrap(tripper) == f(g(h(tripper)))
func MergeTripperwares(tripperware ...Tripperware) Tripperware {
	return func(next http.RoundTripper) http.RoundTripper {
		for i := len(tripperware) - 1; i >= 0; i-- {
			next = tripperware[i](next)
		}
		return next
	}
}

// RoundTripFunc is to http.RoundTripper what http.HandlerFunc is to http.Handler.
type RoundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip implements http.RoundTripper.
func (f RoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// NewTripperware returns a Tripperware configured with middlewares to limit, align, split, retry and cache requests.
func NewTripperware(
	cfg Config,
	log log.Logger,
	limits Limits,
	queryLimits streamingpromql.QueryLimitsProvider,
	codec Codec,
	cacheClient cache.Cache,
	cacheExtractor Extractor,
	engine promql.QueryEngine,
	engineOpts promql.EngineOpts,
	ingestStorageOffsetsReader ReadConsistencyOffsetsReader,
	useRemoteExecution bool,
	useQueueReservation bool,
	streamingEngine *streamingpromql.Engine,
	registerer prometheus.Registerer,
	memoryConsumptionTrackerFactory *limiter.InflightMemoryConsumptionTracker,
) (Tripperware, error) {
	queryRangeTripperware, err := newQueryTripperware(cfg, log, limits, queryLimits, codec, cacheClient, cacheExtractor, engine, engineOpts, ingestStorageOffsetsReader, useRemoteExecution, useQueueReservation, streamingEngine, registerer, memoryConsumptionTrackerFactory)
	if err != nil {
		return nil, err
	}
	return MergeTripperwares(
		newQueryCountTripperware(registerer),
		queryRangeTripperware,
	), err
}

func newQueryTripperware(
	cfg Config,
	log log.Logger,
	limits Limits,
	queryLimits streamingpromql.QueryLimitsProvider,
	codec Codec,
	cacheClient cache.Cache,
	cacheExtractor Extractor,
	engine promql.QueryEngine,
	engineOpts promql.EngineOpts,
	ingestStorageOffsetsReader ReadConsistencyOffsetsReader,
	useRemoteExecution bool,
	useQueueReservation bool,
	streamingEngine *streamingpromql.Engine,
	registerer prometheus.Registerer,
	memoryConsumptionTrackerFactory *limiter.InflightMemoryConsumptionTracker,
) (Tripperware, error) {
	cacheKeyGenerator := cfg.CacheKeyGenerator
	if cacheKeyGenerator == nil {
		cacheKeyGenerator = NewDefaultCacheKeyGenerator(codec, cfg.SplitQueriesByInterval)
	}

	if cacheClient != nil {
		cacheClient = cache.NewVersioned(cacheClient, resultsCacheVersion, log)
	}

	cardinalityCacheClient := cacheClient
	if cfg.CardinalityEstimationCacheClient != nil {
		cardinalityCacheClient = cache.NewVersioned(cfg.CardinalityEstimationCacheClient, resultsCacheVersion, log)
	}

	retryMetrics := newRetryMetrics(registerer)

	queryRangeMiddleware, queryInstantMiddleware, remoteReadMiddleware, queryCostMiddleware := newQueryMiddlewares(
		cfg,
		log,
		limits,
		queryLimits,
		codec,
		cacheClient,
		cardinalityCacheClient,
		cacheKeyGenerator,
		cacheExtractor,
		engine,
		engineOpts,
		registerer,
		retryMetrics,
		memoryConsumptionTrackerFactory,
	)
	requestBlocker := newRequestBlocker(limits, log, registerer)

	return func(next http.RoundTripper) http.RoundTripper {
		// IMPORTANT: roundtrippers are executed in *reverse* order because they are wrappers.
		// It means that the first roundtrippers defined in this function will be the last to be
		// executed.

		var queryHandler MetricsQueryHandler

		if useRemoteExecution {
			queryHandler = NewEngineQueryRequestRoundTripperHandler(streamingEngine, codec, useQueueReservation, log)
		} else {
			queryHandler = NewHTTPQueryRequestRoundTripperHandler(next, codec, log)
		}
		queryrange := NewLimitedParallelismRoundTripper(queryHandler, codec, limits, cfg.EnableRemoteExecution, queryRangeMiddleware...)
		instant := NewLimitedParallelismRoundTripper(queryHandler, codec, limits, cfg.EnableRemoteExecution, queryInstantMiddleware...)
		remoteRead := NewRemoteReadRoundTripper(next, remoteReadMiddleware...)

		// Wrap next for cardinality, labels queries and all other queries.
		// That attempts to parse "start" and "end" from the HTTP request and set them in the request's QueryDetails.
		// range and instant queries have more accurate logic for query details.
		next = NewQueryDetailsStartEndRoundTripper(next)
		cardinality := next
		cardinalityEstimate := next
		activeSeries := next
		activeNativeHistogramMetrics := next
		labels := next
		series := next

		if cfg.MaxRetries > 0 {
			cardinality = newRetryRoundTripper(cardinality, log, cfg.MaxRetries, retryMetrics)
			series = newRetryRoundTripper(series, log, cfg.MaxRetries, retryMetrics)
			labels = newRetryRoundTripper(labels, log, cfg.MaxRetries, retryMetrics)
			activeSeries = newRetryRoundTripper(activeSeries, log, cfg.MaxRetries, retryMetrics)
		}

		// Shard active series requests using special middleware.
		activeSeries = newShardActiveSeriesMiddleware(activeSeries, cfg.ActiveSeriesMaxShardConcurrency, cfg.ActiveSeriesFramedResponses, limits, log)
		activeNativeHistogramMetrics = newShardActiveNativeHistogramMetricsMiddleware(activeNativeHistogramMetrics, cfg.ActiveSeriesMaxShardConcurrency, limits, log)

		// Enforce read consistency after caching.
		if ingestStorageOffsetsReader != nil {
			metrics := newReadConsistencyMetrics(registerer, ingestStorageOffsetsReader)

			queryrange = newReadConsistencyRoundTripper(queryrange, ingestStorageOffsetsReader, limits, log, metrics)
			instant = newReadConsistencyRoundTripper(instant, ingestStorageOffsetsReader, limits, log, metrics)
			cardinality = newReadConsistencyRoundTripper(cardinality, ingestStorageOffsetsReader, limits, log, metrics)
			cardinalityEstimate = newReadConsistencyRoundTripper(cardinalityEstimate, ingestStorageOffsetsReader, limits, log, metrics)
			activeSeries = newReadConsistencyRoundTripper(activeSeries, ingestStorageOffsetsReader, limits, log, metrics)
			activeNativeHistogramMetrics = newReadConsistencyRoundTripper(activeNativeHistogramMetrics, ingestStorageOffsetsReader, limits, log, metrics)
			labels = newReadConsistencyRoundTripper(labels, ingestStorageOffsetsReader, limits, log, metrics)
			series = newReadConsistencyRoundTripper(series, ingestStorageOffsetsReader, limits, log, metrics)
			remoteRead = newReadConsistencyRoundTripper(remoteRead, ingestStorageOffsetsReader, limits, log, metrics)
			next = newReadConsistencyRoundTripper(next, ingestStorageOffsetsReader, limits, log, metrics)
		}

		// Cost estimates are not split, sharded or cached, but they are subject to the same
		// tenant query limits and blocked queries as the queries that they estimate.
		queryCostNext := next
		if cfg.MaxRetries > 0 {
			queryCostNext = newRetryRoundTripper(next, log, cfg.MaxRetries, retryMetrics)
		}
		queryCost := newQueryCostRoundTripper(queryCostNext, codec, queryCostMiddleware...)

		// Look up cache as first thing after validation.
		if cfg.CacheResults {
			cardinality = newCardinalityQueryCacheRoundTripper(cacheClient, cacheKeyGenerator, limits, cardinality, log, registerer)
			cardinalityEstimate = newCardinalityEstimateCacheRoundTripper(cacheClient, cacheKeyGenerator, limits, cardinalityEstimate, log, registerer)
			labels = newLabelsQueryCacheRoundTripper(cacheClient, cacheKeyGenerator, limits, labels, log, registerer)
		}

		// Optimize labels queries after validation.
		labels = newLabelsQueryOptimizer(codec, limits, labels, log, registerer)

		// Validate the request before any processing.
		queryrange = NewMetricsQueryRequestValidationRoundTripper(codec, queryrange)
		instant = NewMetricsQueryRequestValidationRoundTripper(codec, instant)
		labels = NewLabelsQueryRequestValidationRoundTripper(codec, labels)
		series = NewLabelsQueryRequestValidationRoundTripper(codec, series)
		cardinality = NewCardinalityQueryRequestValidationRoundTripper(cardinality)

		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if err := requestBlocker.isBlocked(r); err != nil {
				return nil, err
			}

			switch {
			case IsRangeQuery(r.URL.Path):
				return queryrange.RoundTrip(r)
			case IsInstantQuery(r.URL.Path):
				return instant.RoundTrip(r)
			case IsCardinalityQuery(r.URL.Path):
				return cardinality.RoundTrip(r)
			case IsCardinalityEstimateQuery(r.URL.Path):
				return cardinalityEstimate.RoundTrip(r)
			case IsActiveSeriesQuery(r.URL.Path):
				return activeSeries.RoundTrip(r)
			case IsActiveNativeHistogramMetricsQuery(r.URL.Path):
				return activeNativeHistogramMetrics.RoundTrip(r)
			case IsLabelsQuery(r.URL.Path):
				return labels.RoundTrip(r)
			case IsSeriesQuery(r.URL.Path):
				return series.RoundTrip(r)
			case IsRemoteReadQuery(r.URL.Path):
				return remoteRead.RoundTrip(r)
			case IsQueryCostQuery(r.URL.Path):
				return queryCost.RoundTrip(r)
			default:
				return next.RoundTrip(r)
			}
		})
	}, nil
}

// newQueryMiddlewares creates and returns the middlewares that should injected for each type of request
// handled by the query-frontend.
func newQueryMiddlewares(
	cfg Config,
	log log.Logger,
	limits Limits,
	queryLimits streamingpromql.QueryLimitsProvider,
	codec Codec,
	cacheClient cache.Cache,
	cardinalityCacheClient cache.Cache,
	cacheKeyGenerator CacheKeyGenerator,
	cacheExtractor Extractor,
	engine promql.QueryEngine,
	engineOpts promql.EngineOpts,
	registerer prometheus.Registerer,
	retryMetrics prometheus.Observer,
	memoryConsumptionTrackerFactory *limiter.InflightMemoryConsumptionTracker,
) (queryRangeMiddleware, queryInstantMiddleware, remoteReadMiddleware, queryCostMiddleware []MetricsQueryMiddleware) {
	// Metric used to keep track of each middleware execution duration.
	metrics := newInstrumentMiddlewareMetrics(registerer)
	blockedQueriesCounter := promauto.With(registerer).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_query_frontend_rejected_queries_total",
		Help: "Number of queries that were rejected by the cluster administrator.",
	}, []string{"user", "reason"})

	queryBlockerMiddleware := newQueryBlockerMiddleware(limits, log, blockedQueriesCounter)
	queryLimiterMiddleware := newQueryLimiterMiddleware(cacheClient, cacheKeyGenerator, limits, log, blockedQueriesCounter)
	queryStatsMiddleware := newQueryStatsMiddleware(registerer)
	prom2CompatMiddleware := newProm2RangeCompatMiddleware(limits, log, registerer)
	blockInternalFunctionsMiddleware := newBlockInternalFunctionsMiddleware(cfg.InternalFunctionNames, log)

	remoteReadMiddleware = append(remoteReadMiddleware,
		// Track query range statistics. Added first before any subsequent middleware modifies the request.
		queryStatsMiddleware,
		newLimitsMiddleware(limits, log),
		queryBlockerMiddleware,
	)

	queryCostMiddleware = append(queryCostMiddleware,
		newLimitsMiddleware(limits, log),
		queryBlockerMiddleware,
		blockInternalFunctionsMiddleware,
	)

	queryRangeMiddleware = append(queryRangeMiddleware,
		// Track query range statistics. Added first before any subsequent middleware modifies the request.
		queryStatsMiddleware,
		newLimitsMiddleware(limits, log),
		queryBlockerMiddleware,
		queryLimiterMiddleware,
		blockInternalFunctionsMiddleware,
		newInstrumentMiddleware("prom2_compat", metrics),
		newDurationsMiddleware(log),
		prom2CompatMiddleware,
		newInstrumentMiddleware("step_align", metrics),
		newStepAlignMiddleware(limits, log, registerer),
	)

	queryInstantMiddleware = append(queryInstantMiddleware,
		queryStatsMiddleware,
		newLimitsMiddleware(limits, log),
		queryBlockerMiddleware,
		queryLimiterMiddleware,
		blockInternalFunctionsMiddleware,
		newInstrumentMiddleware("prom2_compat", metrics),
		newDurationsMiddleware(log),
		prom2CompatMiddleware,
	)

	// This is here for now as we need to run it before query sharding and before any extra middlewares
	// that may transform the query and prevent the rewrite from matching. We plan to make it an AST
	// optimization pass later.
	if cfg.isPruningQueriesEnabled() {
		rewriteMiddleware := newRewriteMiddleware(log, cfg, registerer)
		queryRangeMiddleware = append(
			queryRangeMiddleware,
			newInstrumentMiddleware("rewriting", metrics),
			rewriteMiddleware,
		)
		queryInstantMiddleware = append(
			queryInstantMiddleware,
			newInstrumentMiddleware("rewriting", metrics),
			rewriteMiddleware,
		)
	}

	// Inject the extra middlewares provided by the user before the caching and query sharding
	// middlewares, but after the rewriting middleware so that query rewrites see the original query.
	// This is important because these extra middlewares can potentially mutate the incoming
	// query.
	if len(cfg.ExtraInstantQueryMiddlewares) > 0 {
		queryInstantMiddleware = append(queryInstantMiddleware, cfg.ExtraInstantQueryMiddlewares...)
	}
	if len(cfg.ExtraRangeQueryMiddlewares) > 0 {
		queryRangeMiddleware = append(queryRangeMiddleware, cfg.ExtraRangeQueryMiddlewares...)
	}

	if cfg.CacheResults && cfg.CacheErrors {
		errorCachingMiddleware := newErrorCachingMiddleware(cacheClient, limits, resultsCacheEnabledByOption, cacheKeyGenerator, log, registerer)

		queryRangeMiddleware = append(
			queryRangeMiddleware,
			newInstrumentMiddleware("error_caching", metrics),
			errorCachingMiddleware,
		)
		queryInstantMiddleware = append(
			queryInstantMiddleware,
			newInstrumentMiddleware("error_caching", metrics),
			errorCachingMiddleware,
		)
	}

	// Does not apply to remote read as those are executed remotely and the enabling of PromQL experimental
	// functions for those are not controlled here.
	experimentalFunctionsMiddleware := newExperimentalFeaturesMiddleware(limits, log)
	// Reject estimates of queries that the query-frontend would reject.
	queryCostMiddleware = append(queryCostMiddleware, experimentalFunctionsMiddleware)
	queryRangeMiddleware = append(
		queryRangeMiddleware,
		newInstrumentMiddleware("experimental_functions", metrics),
		experimentalFunctionsMiddleware,
	)
	queryInstantMiddleware = append(
		queryInstantMiddleware,
		newInstrumentMiddleware("experimental_functions", metrics),
		experimentalFunctionsMiddleware,
	)

	// Create split and cache middleware if either splitting or caching is enabled
	var splitAndCacheMiddleware MetricsQueryMiddleware
	if (cfg.SplitQueriesByInterval > 0 || cfg.CacheResults) && !cfg.UseMQEForSplittingAndCachingResults {
		splitAndCacheMiddleware = newSplitAndCacheMiddleware(
			cfg.SplitQueriesByInterval > 0,
			cfg.CacheResults,
			cfg.SplitQueriesByInterval,
			limits,
			queryLimits,
			codec,
			cacheClient,
			cacheKeyGenerator,
			cacheExtractor,
			resultsCacheEnabledByOption,
			log,
			registerer,
			memoryConsumptionTrackerFactory,
		)

		queryRangeMiddleware = append(queryRangeMiddleware, newInstrumentMiddleware("split_by_interval_and_results_cache", metrics), splitAndCacheMiddleware)
	}

	// When subquery spin-off runs inside MQE (as part of splitting and caching results inside MQE), we
	// must not run it as a middleware here.
	if !cfg.UseMQEForSplittingAndCachingResults {
		queryInstantMiddleware = append(
			queryInstantMiddleware,
			newInstrumentMiddleware("spin_off_subqueries", metrics),
			newSpinOffSubqueriesMiddleware(limits, log, engine, registerer, splitAndCacheMiddleware, engineOpts.NoStepSubqueryIntervalFn, cfg.SubquerySpinOff),
		)
	}

	if cfg.ShardedQueries {
		// Inject the cardinality estimation middleware after time-based splitting and
		// before query-sharding so that it can operate on the partial queries that are
		// considered for sharding.
		//
		// When splitting and caching run inside MQE, this is handled by the cardinality
		// estimator inside the sharding optimisation pass.
		if cfg.CardinalityBasedShardingEnabled() && !cfg.UseMQEForSplittingAndCachingResults {
			cardinalityEstimationMiddleware := newCardinalityEstimationMiddleware(cardinalityCacheClient, log, registerer)
			queryRangeMiddleware = append(
				queryRangeMiddleware,
				newInstrumentMiddleware("cardinality_estimation", metrics),
				cardinalityEstimationMiddleware,
			)
			queryInstantMiddleware = append(
				queryInstantMiddleware,
				newInstrumentMiddleware("cardinality_estimation", metrics),
				cardinalityEstimationMiddleware,
			)
		}

		if !cfg.UseMQEForSharding {
			queryShardingMiddleware := newQueryShardingMiddleware(
				log,
				engine,
				limits,
				cfg.TargetSeriesPerShard,
				registerer,
			)

			queryRangeMiddleware = append(
				queryRangeMiddleware,
				newInstrumentMiddleware("querysharding", metrics),
				queryShardingMiddleware,
			)
			queryInstantMiddleware = append(
				queryInstantMiddleware,
				newInstrumentMiddleware("querysharding", metrics),
				queryShardingMiddleware,
			)
		}
	}

	if cfg.MaxRetries > 0 {
		queryRangeMiddleware = append(queryRangeMiddleware, newInstrumentMiddleware("retry", metrics), newRetryMiddleware(log, cfg.MaxRetries, retryMetrics))
		queryInstantMiddleware = append(queryInstantMiddleware, newInstrumentMiddleware("retry", metrics), newRetryMiddleware(log, cfg.MaxRetries, retryMetrics))
		remoteReadMiddleware = append(remoteReadMiddleware, newInstrumentMiddleware("retry", metrics), newRetryMiddleware(log, cfg.MaxRetries, retryMetrics))
	}

	return
}

// NewQueryDetailsStartEndRoundTripper parses "start" and "end" parameters from the query and sets same fields in the QueryDetails in the context.
func NewQueryDetailsStartEndRoundTripper(next http.RoundTripper) http.RoundTripper {
	return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		params, _ := util.ParseRequestFormWithoutConsumingBody(req)
		if details := querydetails.QueryDetailsFromContext(req.Context()); details != nil {
			if startMs, _ := util.ParseTime(params.Get("start")); startMs != 0 {
				details.Start = time.UnixMilli(startMs)
				details.MinT = details.Start
			}

			if endMs, _ := util.ParseTime(params.Get("end")); endMs != 0 {
				details.End = time.UnixMilli(endMs)
				details.MaxT = details.End
			}
		}
		return next.RoundTrip(req)
	})
}

func newQueryCountTripperware(registerer prometheus.Registerer) Tripperware {
	// Per tenant query metrics.
	queriesPerTenant := promauto.With(registerer).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_query_frontend_queries_total",
		Help: "Total queries sent per tenant.",
	}, []string{"op", "user"})

	activeUsers := util.NewActiveUsersCleanupWithDefaultValues(func(user string) {
		queriesPerTenant.DeletePartialMatch(prometheus.Labels{"user": user})
	})

	// Start cleanup. If cleaner stops or fail, we will simply not clean the metrics for inactive users.
	_ = activeUsers.StartAsync(context.Background())
	return func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			op := queryTypeOther
			switch {
			case IsRangeQuery(r.URL.Path):
				op = queryTypeRange
			case IsInstantQuery(r.URL.Path):
				op = queryTypeInstant
			case IsRemoteReadQuery(r.URL.Path):
				op = queryTypeRemoteRead
			case IsCardinalityQuery(r.URL.Path):
				op = queryTypeCardinality
			case IsCardinalityEstimateQuery(r.URL.Path):
				op = queryTypeCardinalityEstimate
			case IsActiveSeriesQuery(r.URL.Path):
				op = queryTypeActiveSeries
			case IsActiveNativeHistogramMetricsQuery(r.URL.Path):
				op = queryTypeActiveNativeHistogramMetrics
			case IsLabelsQuery(r.URL.Path):
				op = queryTypeLabels
			case IsQueryCostQuery(r.URL.Path):
				op = queryTypeQueryCost
			}

			tenantIDs, err := tenant.TenantIDs(r.Context())
			// This should never happen anyways because we have auth middleware before this.
			if err != nil {
				return nil, err
			}
			userStr := tenant.JoinTenantIDs(tenantIDs)
			activeUsers.UpdateUserTimestamp(userStr, time.Now())
			queriesPerTenant.WithLabelValues(op, userStr).Inc()

			return next.RoundTrip(r)
		})
	}
}

func IsRangeQuery(path string) bool {
	return strings.HasSuffix(path, queryRangePathSuffix)
}

func IsInstantQuery(path string) bool {
	return strings.HasSuffix(path, instantQueryPathSuffix)
}

func IsRangeQueryCost(path string) bool {
	return strings.HasSuffix(path, queryRangeCostPathSuffix)
}

func IsInstantQueryCost(path string) bool {
	return strings.HasSuffix(path, instantQueryCostPathSuffix)
}

// IsQueryCostQuery reports whether path is an instant or range query cost estimation endpoint.
func IsQueryCostQuery(path string) bool {
	return IsRangeQueryCost(path) || IsInstantQueryCost(path)
}

func IsCardinalityQuery(path string) bool {
	return strings.HasSuffix(path, cardinalityLabelNamesPathSuffix) ||
		strings.HasSuffix(path, cardinalityLabelValuesPathSuffix)
}

func IsLabelNamesQuery(path string) bool {
	return strings.HasSuffix(path, labelNamesPathSuffix)
}

func IsLabelValuesQuery(path string) bool {
	return labelValuesPathSuffix.MatchString(path)
}

func IsLabelsQuery(path string) bool {
	return IsLabelNamesQuery(path) || IsLabelValuesQuery(path)
}

func IsSeriesQuery(path string) bool {
	return strings.HasSuffix(path, seriesPathSuffix)
}

func IsActiveSeriesQuery(path string) bool {
	return strings.HasSuffix(path, cardinalityActiveSeriesPathSuffix)
}

func IsActiveNativeHistogramMetricsQuery(path string) bool {
	return strings.HasSuffix(path, cardinalityActiveNativeHistogramMetricsPathSuffix)
}

// IsCardinalityEstimateQuery reports whether path is the experimental
// cardinality estimate route.
func IsCardinalityEstimateQuery(path string) bool {
	return strings.HasSuffix(path, cardinalityEstimatePathSuffix)
}

func IsRemoteReadQuery(path string) bool {
	return strings.HasSuffix(path, remoteReadPathSuffix)
}
