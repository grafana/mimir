// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/prometheus/prometheus/tree/main/promql/engine_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Prometheus Authors

package streamingpromql

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/concurrency"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
	promstats "github.com/prometheus/prometheus/util/stats"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/storage/lazyquery"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streamingpromql/caching"
	"github.com/grafana/mimir/pkg/streamingpromql/compat"
	"github.com/grafana/mimir/pkg/streamingpromql/operators"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan"
	rangevectorsplittingcache "github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	mqetest "github.com/grafana/mimir/pkg/streamingpromql/testutils"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/rootqueryid"
	syncutil "github.com/grafana/mimir/pkg/util/sync"
	"github.com/grafana/mimir/pkg/util/test"
)

var (
	// We use an in-memory span exporter since we test that things are instrumented
	// correctly in unit tests, but it only retains a fixed number of spans to avoid
	// using an excessive amount of memory.
	spanExporter = mqetest.NewFixedInMemoryExporter(1024)
)

const (
	prometheusEngineName = "Prometheus' engine"
	mimirEngineName      = "Mimir's engine"
)

func init() {
	// Set a tracer provider with in memory span exporter so we can check the spans later.
	otel.SetTracerProvider(
		tracesdk.NewTracerProvider(
			tracesdk.WithSpanProcessor(tracesdk.NewSimpleSpanProcessor(spanExporter)),
		),
	)
}

func TestUnsupportedPromQLFeatures(t *testing.T) {
	// The goal of this is not to list every conceivable expression that is unsupported, but to cover all the
	// different cases and make sure we produce a reasonable error message when these cases are encountered.
	unsupportedExpressions := map[string]string{
		// Grouped (group_left/group_right) fills are not supported yet.
		"left_vector + on(instance) group_left fill_right(0) right_vector": "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
		"left_vector + on(instance) group_left fill(0) right_vector":       "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
		"left_vector + on(instance) group_right fill_left(0) right_vector": "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",

		// Fills with __name__ in the 'on' clause are not supported yet: two match groups that
		// differ only by __name__ produce the same filled output series.
		"left_vector + on(__name__, instance) fill_left(0) right_vector":  "'fill' modifier with __name__ in the 'on' clause",
		"left_vector + on(__name__, instance) fill_right(0) right_vector": "'fill' modifier with __name__ in the 'on' clause",
		"left_vector + on(__name__, instance) fill(0) right_vector":       "'fill' modifier with __name__ in the 'on' clause",
		"left_vector + on(__name__) fill(0) right_vector":                 "'fill' modifier with __name__ in the 'on' clause",
		"left_vector + on(__name__) fill_left(0) right_vector":            "'fill' modifier with __name__ in the 'on' clause",
		"left_vector + on(__name__) fill_right(0) right_vector":           "'fill' modifier with __name__ in the 'on' clause",
		// A name-retaining operator (NEQ without the bool modifier acts as a filter) hits the same guard.
		"left_vector != on(__name__, instance) fill_left(0) right_vector": "'fill' modifier with __name__ in the 'on' clause",
		// '== bool' does not retain the metric name, unlike '!=' without 'bool'. These cases cover the
		// other side of the RetainsMetricName split.
		"left_vector == bool on(__name__, instance) fill_left(0) right_vector":  "'fill' modifier with __name__ in the 'on' clause",
		"left_vector == bool on(__name__, instance) fill_right(0) right_vector": "'fill' modifier with __name__ in the 'on' clause",
		// The grammar also accepts fill_left and fill_right together.
		"left_vector + on(__name__, instance) fill_left(0) fill_right(0) right_vector": "'fill' modifier with __name__ in the 'on' clause",

		"start_timestamp(vector(0))": "'start_timestamp' function",
		"integral(some_metric[1m])":  "'integral' function",
	}

	for expression, expectedError := range unsupportedExpressions {
		t.Run(expression, func(t *testing.T) {
			requireQueryIsUnsupported(t, expression, expectedError)
		})
	}
}

// TestNewEngine_DelayedNameRemovalViaPrometheusOptionRejected verifies that MQE fails loudly when
// delayed name removal is enabled the Prometheus way (via CommonOpts) rather than being silently
// ignored, since MQE only honours the per-tenant limits setting.
func TestNewEngine_DelayedNameRemovalViaPrometheusOptionRejected(t *testing.T) {
	opts := NewTestEngineOpts()
	opts.CommonOpts.EnableDelayedNameRemoval = true

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)

	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.EqualError(t, err, "enabling delayed name removal via the Prometheus engine option is not supported by the Mimir query engine; enable it per-tenant via the enable_delayed_name_removal setting (-querier.enable-delayed-name-removal flag) instead")
	require.Nil(t, engine)
}

func requireQueryIsUnsupported(t *testing.T, expression string, expectedError string) {
	t.Run("range query", func(t *testing.T) {
		requireRangeQueryIsUnsupported(t, expression, expectedError)
	})

	t.Run("instant query", func(t *testing.T) {
		requireInstantQueryIsUnsupported(t, expression, expectedError)
	})
}

func requireRangeQueryIsUnsupported(t *testing.T, expression string, expectedError string) {
	opts := NewTestEngineOpts()

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	qry, err := engine.NewRangeQuery(context.Background(), nil, nil, expression, time.Now().Add(-time.Hour), time.Now(), time.Minute)
	require.EqualError(t, err, "not supported by streaming engine: "+expectedError)
	require.ErrorIs(t, err, compat.NotSupportedError{})
	require.Nil(t, qry)
}

func requireInstantQueryIsUnsupported(t *testing.T, expression string, expectedError string) {
	opts := NewTestEngineOpts()

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	qry, err := engine.NewInstantQuery(context.Background(), nil, nil, expression, time.Now())
	require.Error(t, err)
	require.ErrorIs(t, err, compat.NotSupportedError{})
	require.EqualError(t, err, "not supported by streaming engine: "+expectedError)
	require.Nil(t, qry)
}

func TestNewRangeQuery_InvalidQueryTime(t *testing.T) {
	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = engine.NewRangeQuery(ctx, nil, nil, "vector(0)", time.Now(), time.Now(), 0)
	require.Equal(t, apierror.New(apierror.TypeBadData, "0s is not a valid interval for a range query, must be greater than 0"), err)

	start := time.Date(2024, 3, 22, 3, 0, 0, 0, time.UTC)
	_, err = engine.NewRangeQuery(ctx, nil, nil, "vector(0)", start, start.Add(-time.Hour), time.Second)
	require.Equal(t, apierror.New(apierror.TypeBadData, "range query time range is invalid: end time 2024-03-22T02:00:00Z is before start time 2024-03-22T03:00:00Z"), err)
}

func TestNewRangeQuery_InvalidExpressionTypes(t *testing.T) {
	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = engine.NewRangeQuery(ctx, nil, nil, "metric[3m]", time.Now(), time.Now(), time.Second)
	require.Equal(t, apierror.New(apierror.TypeBadData, "query expression produces a range vector, but expression for range queries must produce an instant vector or scalar"), err)

	_, err = engine.NewRangeQuery(ctx, nil, nil, `"thing"`, time.Now(), time.Now(), time.Second)
	require.Equal(t, apierror.New(apierror.TypeBadData, "query expression produces a string, but expression for range queries must produce an instant vector or scalar"), err)
}

func TestNewInstantQuery_Strings(t *testing.T) {
	ctx := context.Background()
	opts := NewTestEngineOpts()
	prometheusEngine := promql.NewEngine(opts.CommonOpts)

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	storage := promqltest.LoadedStorage(t, ``)

	expr := `"thing"`
	q, err := mimirEngine.NewInstantQuery(ctx, storage, nil, expr, time.Now())
	require.NoError(t, err)
	mimir := q.Exec(context.Background())
	defer q.Close()

	q, err = prometheusEngine.NewInstantQuery(ctx, storage, nil, expr, time.Now())
	require.NoError(t, err)
	prometheus := q.Exec(context.Background())
	defer q.Close()

	mqetest.RequireEqualResults(t, expr, prometheus, mimir, false)
}

// Testing instant queries that return a range vector is not supported by Prometheus' PromQL testing framework,
// and adding support for this would be quite involved.
//
// So instead, we test these few cases here instead.
func TestRangeVectorSelectors(t *testing.T) {
	opts := NewTestEngineOpts()
	prometheusEngine := promql.NewEngine(opts.CommonOpts)
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	delayedLimits := NewStaticQueryLimitsProvider()
	delayedLimits.EnableDelayedNameRemoval = true
	delayedOpts := NewTestEngineOpts()
	delayedOpts.Limits = delayedLimits
	delayedOpts.EnableDelayedNameRemovalPrometheusEngine = true

	delayedPrometheusEngine := promql.NewEngine(delayedOpts.PrometheusEngineOpts())
	delayedPlanner, err := NewQueryPlanner(delayedOpts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	delayedMimirEngine, err := NewEngine(delayedOpts, stats.NewQueryMetrics(nil), delayedPlanner)
	require.NoError(t, err)

	baseT := timestamp.Time(0)
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{env="1"} 0+1x4
			some_metric{env="2"} 0+2x4
			some_metric_with_gaps 0 1 _ 3
			some_metric_with_stale_marker 0 1 stale 3
			incr_histogram{env="1"}	{{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:2 count:1 buckets:[1] offset:1}}x4
			incr_histogram{env="2"}	{{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:4 count:2 buckets:[1 2] offset:1}}x4
			histogram_with_gaps	{{sum:1 count:1 buckets:[1]}} {{sum:2 count:2 buckets:[1 1]}} _ {{sum:3 count:3 buckets:[1 1 1]}}
			histogram_with_stale_marker	{{sum:1 count:1 buckets:[1]}} {{sum:2 count:2 buckets:[1 1]}} stale {{sum:4 count:4 buckets:[1 1 1 1]}}
			mixed_metric {{schema:0 sum:4 count:4 buckets:[1 2 1]}} 1 2 {{schema:0 sum:3 count:3 buckets:[1 2 1]}}
			mixed_metric_histogram_first {{schema:0 sum:4 count:4 buckets:[1 2 1]}} 1
			mixed_metric_float_first 1 {{schema:0 sum:4 count:4 buckets:[1 2 1]}}
	`)

	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	testCases := map[string]struct {
		expr     string
		expected *promql.Result
		ts       time.Time
	}{
		"floats: matches series with points in range": {
			expr: "some_metric[1m1s]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
		"floats: matches no series": {
			expr: "some_nonexistent_metric[1m]",
			ts:   baseT,
			expected: &promql.Result{
				Value: promql.Matrix{},
			},
		},
		"floats: no samples in range": {
			expr: "some_metric[1m]",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{},
			},
		},
		"floats: does not return points outside range if last selected point does not align to end of range": {
			expr: "some_metric_with_gaps[1m1s]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric_with_gaps"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
						},
					},
				},
			},
		},
		"floats: metric with stale marker": {
			expr: "some_metric_with_stale_marker[3m1s]",
			ts:   baseT.Add(3 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric_with_stale_marker"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT), F: 0},
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(3 * time.Minute)), F: 3},
						},
					},
				},
			},
		},
		"histograms: matches series with points in range": {
			expr: "incr_histogram[1m1s]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "incr_histogram", "env", "1"),
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   6,
									Count: 5,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 3, 1,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
							{
								T: timestamp.FromTime(baseT.Add(2 * time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   8,
									Count: 6,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 4, 1,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "incr_histogram", "env", "2"),
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   8,
									Count: 6,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 3, 3,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
							{
								T: timestamp.FromTime(baseT.Add(2 * time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   12,
									Count: 8,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 4, 5,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
						},
					},
				},
			},
		},
		"histograms: no samples in range": {
			expr: "incr_histogram[1m]",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{},
			},
		},
		"histograms: does not return points outside range if last selected point does not align to end of range": {
			expr: "histogram_with_gaps[1m1s]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "histogram_with_gaps"),
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   2,
									Count: 2,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 1, 0,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
						},
					},
				},
			},
		},
		"histograms: metric with stale marker": {
			expr: "histogram_with_stale_marker[3m1s]",
			ts:   baseT.Add(3 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "histogram_with_stale_marker"),
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT),
								H: &histogram.FloatHistogram{
									Sum:   1,
									Count: 1,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 2,
										},
									},
									PositiveBuckets: []float64{
										1, 0,
									},
									CounterResetHint: histogram.UnknownCounterReset,
								},
							},
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   2,
									Count: 2,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 2,
										},
									},
									PositiveBuckets: []float64{
										1, 1,
									},
									CounterResetHint: histogram.NotCounterReset,
								},
							},
							{
								T: timestamp.FromTime(baseT.Add(3 * time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   4,
									Count: 4,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 4,
										},
									},
									PositiveBuckets: []float64{
										1, 1, 1, 1,
									},
									CounterResetHint: histogram.UnknownCounterReset,
								},
							},
						},
					},
				},
			},
		},
		"mixed series with histograms and floats": {
			expr: "mixed_metric[4m]",
			ts:   baseT.Add(4 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "mixed_metric"),
						Floats: []promql.FPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								F: 1,
							},
							{
								T: timestamp.FromTime(baseT.Add(2 * time.Minute)),
								F: 2,
							},
						},
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT.Add(3 * time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   3,
									Count: 3,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 2, 1,
									},
								},
							},
						},
					},
				},
			},
		},
		"mixed series with a histogram then a float": {
			// This is unexpected, but consistent behavior between the engines
			// See: https://github.com/prometheus/prometheus/issues/14172
			expr: "mixed_metric_histogram_first[2m]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "mixed_metric_histogram_first"),
						Floats: []promql.FPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								F: 1,
							},
						},
					},
				},
			},
		},
		"mixed series with a float then a histogram": {
			// No incorrect lookback
			expr: "mixed_metric_float_first[2m1s]",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "mixed_metric_float_first"),
						Floats: []promql.FPoint{
							{
								T: timestamp.FromTime(baseT),
								F: 1,
							},
						},
						Histograms: []promql.HPoint{
							{
								T: timestamp.FromTime(baseT.Add(time.Minute)),
								H: &histogram.FloatHistogram{
									Sum:   4,
									Count: 4,
									PositiveSpans: []histogram.Span{
										{
											Offset: 0,
											Length: 3,
										},
									},
									PositiveBuckets: []float64{
										1, 2, 1,
									},
								},
							},
						},
					},
				},
			},
		},
		"selector with positive offset (looking backwards)": {
			expr: "some_metric[1m1s] offset 1m",
			ts:   baseT.Add(3 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
		"selector with negative offset (looking forwards)": {
			expr: "some_metric[1m1s] offset -1m",
			ts:   baseT.Add(1 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
		"selector with offset to before beginning of available data": {
			expr: "some_metric[1m] offset 10m",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{},
			},
		},
		"selector with offset to after end of available data": {
			expr: "some_metric[1m] offset -20m",
			ts:   baseT.Add(2 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{},
			},
		},
		"selector with @ modifier": {
			expr: "some_metric[1m1s] @ 2m",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
		"selector with @ modifier and subquery 1m resolution": {
			expr: "some_metric[1m1s:1m] @ 2m",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
		"selector with @ modifier and subquery 30s resolution": {
			expr: "some_metric[1m1s:30s] @ 2m",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Second * 60)), F: 1},
							{T: timestamp.FromTime(baseT.Add(time.Second * 90)), F: 1},
							{T: timestamp.FromTime(baseT.Add(time.Second * 120)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Second * 60)), F: 2},
							{T: timestamp.FromTime(baseT.Add(time.Second * 90)), F: 2},
							{T: timestamp.FromTime(baseT.Add(time.Second * 120)), F: 4},
						},
					},
				},
			},
		},
		"selector with @ modifier and offset": {
			expr: "some_metric[1m1s] @ 3m offset 1m",
			ts:   baseT.Add(20 * time.Minute),
			expected: &promql.Result{
				Value: promql.Matrix{
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "1"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 1},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 2},
						},
					},
					{
						Metric: labels.FromStrings("__name__", "some_metric", "env", "2"),
						Floats: []promql.FPoint{
							{T: timestamp.FromTime(baseT.Add(time.Minute)), F: 2},
							{T: timestamp.FromTime(baseT.Add(2 * time.Minute)), F: 4},
						},
					},
				},
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			runTest := func(t *testing.T, eng promql.QueryEngine, expr string, ts time.Time, expected *promql.Result) {
				q, err := eng.NewInstantQuery(context.Background(), storage, nil, expr, ts)
				require.NoError(t, err)
				defer q.Close()

				res := q.Exec(context.Background())
				require.NoError(t, res.Err)

				// Because Histograms are pointers, it is hard to use Equal for the whole result
				// Instead, compare each point individually.
				expectedMatrix := expected.Value.(promql.Matrix)
				actualMatrix := res.Value.(promql.Matrix)
				require.Equal(t, expectedMatrix.Len(), actualMatrix.Len(), "Result has incorrect number of series")
				for seriesIdx, expectedSeries := range expectedMatrix {
					actualSeries := actualMatrix[seriesIdx]

					if expectedSeries.Histograms == nil {
						require.Equalf(t, expectedSeries, actualSeries, "Result for series does not match expected value")
					} else {
						require.Equal(t, expectedSeries.Metric, actualSeries.Metric, "Metric does not match expected value")
						require.Equal(t, expectedSeries.Floats, actualSeries.Floats, "Float samples do not match expected samples")
						require.Lenf(t, actualSeries.Histograms, len(expectedSeries.Histograms), "Number of histogram samples does not match expected result (%v)", expectedSeries.Histograms)

						for sampleIdx := range expectedSeries.Histograms {
							require.EqualValuesf(
								t,
								expectedSeries.Histograms[sampleIdx].H,
								actualSeries.Histograms[sampleIdx].H,
								"Histogram samples for %v do not match expected result. First difference is at sample index %v. Expected: %v, actual: %v",
								expectedSeries.Metric,
								sampleIdx,
								expectedSeries.Histograms,
								actualSeries.Histograms,
							)
						}
					}
				}
			}

			t.Run(mimirEngineName, func(t *testing.T) {
				runTest(t, mimirEngine, testCase.expr, testCase.ts, testCase.expected)
			})

			t.Run(fmt.Sprintf("%s - delayed name removal", mimirEngineName), func(t *testing.T) {
				runTest(t, delayedMimirEngine, testCase.expr, testCase.ts, testCase.expected)
			})

			// Run the tests against Prometheus' engine to ensure our test cases are valid.
			t.Run(prometheusEngineName, func(t *testing.T) {
				runTest(t, prometheusEngine, testCase.expr, testCase.ts, testCase.expected)
			})

			t.Run(fmt.Sprintf("%s - delayed name removal", prometheusEngineName), func(t *testing.T) {
				runTest(t, delayedPrometheusEngine, testCase.expr, testCase.ts, testCase.expected)
			})
		})
	}
}

func TestSubqueries(t *testing.T) {
	// This test is based on Prometheus' TestSubquerySelector.
	data := `load 10s
	           metric{type="floats"} 1 2
	           metric{type="histograms"} {{count:1}} {{count:2}}
	           http_requests{job="api-server", instance="0", group="production"} 0+10x1000 100+30x1000
	           http_requests{job="api-server", instance="1", group="production"} 0+20x1000 200+30x1000
	           http_requests{job="api-server", instance="0", group="canary"}     0+30x1000 300+80x1000
	           http_requests{job="api-server", instance="1", group="canary"}     0+40x2000
	           other_metric{type="floats"} 0 4 3 6 -1 10
	           other_metric{type="histograms"} {{count:0}} {{count:4}} {{count:3}} {{count:6}} {{count:1}} {{count:10}}
	           other_metric{type="mixed"} 0 4 3 6 {{count:1}} {{count:10}}
	`

	opts := NewTestEngineOpts()
	prometheusEngine := promql.NewEngine(opts.CommonOpts)
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	storage := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { storage.Close() })

	testCases := []struct {
		Query  string
		Result promql.Result
		Start  time.Time
	}{
		{
			Query: "metric[20s:10s]",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}, {F: 2, T: 10000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}, {H: &histogram.FloatHistogram{Count: 2}, T: 10000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(10, 0),
		},
		{
			// A query where SeriesMetadata returns some series but evaluates to no samples should not return anything.
			Query: `(metric{type="floats"} > Inf)[20s:10s]`,
			Start: time.Unix(30, 0),
			Result: promql.Result{
				Value: promql.Matrix{},
			},
		},
		{
			// A nested subquery with the same properties as above.
			Query: `last_over_time((metric{type="floats"} > Inf)[20s:10s])[30s:5s]`,
			Start: time.Unix(30, 0),
			Result: promql.Result{
				Value: promql.Matrix{},
			},
		},
		{
			Query: "metric[20s:5s]",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}, {F: 1, T: 5000}, {F: 2, T: 10000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}, {H: &histogram.FloatHistogram{Count: 1}, T: 5000}, {H: &histogram.FloatHistogram{Count: 2}, T: 10000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(10, 0),
		},
		{
			Query: "metric[20s:5s] @ end()",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}, {F: 1, T: 5000}, {F: 2, T: 10000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}, {H: &histogram.FloatHistogram{Count: 1}, T: 5000}, {H: &histogram.FloatHistogram{Count: 2}, T: 10000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(10, 0),
		},
		{
			// subquery is evaluated from 0 - so only a single sample is found
			Query: "metric[20s:5s] @ 0",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(10, 0),
		},
		{
			// subquery is evaluated from 60s - the 2nd (and last) sample falls within the lookback window so this value is used
			Query: "metric[20s:5s] @ 60s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 45000}, {F: 2, T: 50000}, {F: 2, T: 55000}, {F: 2, T: 60000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 45000}, {H: &histogram.FloatHistogram{Count: 2}, T: 50000}, {H: &histogram.FloatHistogram{Count: 2}, T: 55000}, {H: &histogram.FloatHistogram{Count: 2}, T: 60000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(10, 0),
		},
		{
			// subquery is evaluated from 60m - no samples are recorded 20s back from 60m and this is outside the lookback window so no results are found
			Query: "metric[20s:5s] @ 60m",
			Result: promql.Result{
				Value: promql.Matrix{},
			},
			Start: time.Unix(10, 0),
		},
		{
			Query: "metric[20s:5s] offset 2s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}, {F: 1, T: 5000}, {F: 2, T: 10000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}, {H: &histogram.FloatHistogram{Count: 1}, T: 5000}, {H: &histogram.FloatHistogram{Count: 2}, T: 10000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(12, 0),
		},
		{
			Query: "metric[20s:5s] offset 6s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1, T: 0}, {F: 1, T: 5000}, {F: 2, T: 10000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 1}, T: 0}, {H: &histogram.FloatHistogram{Count: 1}, T: 5000}, {H: &histogram.FloatHistogram{Count: 2}, T: 10000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(20, 0),
		},
		{
			Query: "metric[20s:5s] offset 4s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 15000}, {F: 2, T: 20000}, {F: 2, T: 25000}, {F: 2, T: 30000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 15000}, {H: &histogram.FloatHistogram{Count: 2}, T: 20000}, {H: &histogram.FloatHistogram{Count: 2}, T: 25000}, {H: &histogram.FloatHistogram{Count: 2}, T: 30000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(35, 0),
		},
		{
			Query: "metric[20s:5s]",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 15000}, {F: 2, T: 20000}, {F: 2, T: 25000}, {F: 2, T: 30000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 15000}, {H: &histogram.FloatHistogram{Count: 2}, T: 20000}, {H: &histogram.FloatHistogram{Count: 2}, T: 25000}, {H: &histogram.FloatHistogram{Count: 2}, T: 30000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(30, 0),
		},
		{
			Query: "metric[20s:5s] offset 5s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 15000}, {F: 2, T: 20000}, {F: 2, T: 25000}, {F: 2, T: 30000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 15000}, {H: &histogram.FloatHistogram{Count: 2}, T: 20000}, {H: &histogram.FloatHistogram{Count: 2}, T: 25000}, {H: &histogram.FloatHistogram{Count: 2}, T: 30000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(35, 0),
		},
		{
			Query: "metric[20s:5s] offset 6s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 10000}, {F: 2, T: 15000}, {F: 2, T: 20000}, {F: 2, T: 25000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 10000}, {H: &histogram.FloatHistogram{Count: 2}, T: 15000}, {H: &histogram.FloatHistogram{Count: 2}, T: 20000}, {H: &histogram.FloatHistogram{Count: 2}, T: 25000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(35, 0),
		},
		{
			Query: "metric[20s:5s] offset 7s",
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 2, T: 10000}, {F: 2, T: 15000}, {F: 2, T: 20000}, {F: 2, T: 25000}},
						Metric: labels.FromStrings("__name__", "metric", "type", "floats"),
					},
					promql.Series{
						Histograms: []promql.HPoint{{H: &histogram.FloatHistogram{Count: 2}, T: 10000}, {H: &histogram.FloatHistogram{Count: 2}, T: 15000}, {H: &histogram.FloatHistogram{Count: 2}, T: 20000}, {H: &histogram.FloatHistogram{Count: 2}, T: 25000}},
						Metric:     labels.FromStrings("__name__", "metric", "type", "histograms"),
					},
				},
			},
			Start: time.Unix(35, 0),
		},
		{ // Normal selector.
			Query: `http_requests{group=~"pro.*",instance="0"}[30s:10s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 10000, T: 10000000}, {F: 100, T: 10010000}, {F: 130, T: 10020000}},
						Metric: labels.FromStrings("__name__", "http_requests", "job", "api-server", "instance", "0", "group", "production"),
					},
				},
			},
			Start: time.Unix(10020, 0),
		},
		{ // Normal selector. Add 1ms to the range to see the legacy behavior of the previous test.
			Query: `http_requests{group=~"pro.*",instance="0"}[30s1ms:10s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 9990, T: 9990000}, {F: 10000, T: 10000000}, {F: 100, T: 10010000}, {F: 130, T: 10020000}},
						Metric: labels.FromStrings("__name__", "http_requests", "job", "api-server", "instance", "0", "group", "production"),
					},
				},
			},
			Start: time.Unix(10020, 0),
		},
		{ // Default step.
			Query: `http_requests{group=~"pro.*",instance="0"}[5m:]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 9840, T: 9840000}, {F: 9900, T: 9900000}, {F: 9960, T: 9960000}, {F: 130, T: 10020000}, {F: 310, T: 10080000}},
						Metric: labels.FromStrings("__name__", "http_requests", "job", "api-server", "instance", "0", "group", "production"),
					},
				},
			},
			Start: time.Unix(10100, 0),
		},
		{ // Checking if high offset (>LookbackDelta) is being taken care of.
			Query: `http_requests{group=~"pro.*",instance="0"}[5m:] offset 20m`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 8640, T: 8640000}, {F: 8700, T: 8700000}, {F: 8760, T: 8760000}, {F: 8820, T: 8820000}, {F: 8880, T: 8880000}},
						Metric: labels.FromStrings("__name__", "http_requests", "job", "api-server", "instance", "0", "group", "production"),
					},
				},
			},
			Start: time.Unix(10100, 0),
		},
		{
			Query: `rate(http_requests[1m])[15s:5s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats:   []promql.FPoint{{F: 3, T: 7990000}, {F: 3, T: 7995000}, {F: 3, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "0", "group", "canary"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 4, T: 7990000}, {F: 4, T: 7995000}, {F: 4, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "1", "group", "canary"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 1, T: 7990000}, {F: 1, T: 7995000}, {F: 1, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "0", "group", "production"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 2, T: 7990000}, {F: 2, T: 7995000}, {F: 2, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "1", "group", "production"),
						DropName: true,
					},
				},
				Warnings: annotations.New().Add(annotations.NewPossibleNonCounterInfo("http_requests", posrange.PositionRange{Start: 5})),
			},
			Start: time.Unix(8000, 0),
		},
		{
			Query: `rate(http_requests[1m])[15s1ms:5s]`, // Add 1ms to the range to see the legacy behavior of the previous test.
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats:   []promql.FPoint{{F: 3, T: 7985000}, {F: 3, T: 7990000}, {F: 3, T: 7995000}, {F: 3, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "0", "group", "canary"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 4, T: 7985000}, {F: 4, T: 7990000}, {F: 4, T: 7995000}, {F: 4, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "1", "group", "canary"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 1, T: 7985000}, {F: 1, T: 7990000}, {F: 1, T: 7995000}, {F: 1, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "0", "group", "production"),
						DropName: true,
					},
					promql.Series{
						Floats:   []promql.FPoint{{F: 2, T: 7985000}, {F: 2, T: 7990000}, {F: 2, T: 7995000}, {F: 2, T: 8000000}},
						Metric:   labels.FromStrings("job", "api-server", "instance", "1", "group", "production"),
						DropName: true,
					},
				},
				Warnings: annotations.New().Add(annotations.NewPossibleNonCounterInfo("http_requests", posrange.PositionRange{Start: 5})),
			},
			Start: time.Unix(8000, 0),
		},
		{
			Query: `sum(http_requests{group=~"pro.*"})[30s:10s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 300, T: 100000}, {F: 330, T: 110000}, {F: 360, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(120, 0),
		},
		{
			Query: `sum(http_requests{group=~"pro.*"})[30s:10s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 300, T: 100000}, {F: 330, T: 110000}, {F: 360, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(121, 0), // 1s later doesn't change the result compared to above.
		},
		{
			Query: `sum(http_requests)[40s:10s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 900, T: 90000}, {F: 1000, T: 100000}, {F: 1100, T: 110000}, {F: 1200, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(120, 0),
		},
		{
			Query: `sum(http_requests)[40s1ms:10s]`, // Add 1ms to the range to see the legacy behavior of the previous test.
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 800, T: 80000}, {F: 900, T: 90000}, {F: 1000, T: 100000}, {F: 1100, T: 110000}, {F: 1200, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(120, 0),
		},
		{
			Query: `(sum(http_requests{group=~"p.*"})+sum(http_requests{group=~"c.*"}))[20s:5s]`,
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1000, T: 105000}, {F: 1100, T: 110000}, {F: 1100, T: 115000}, {F: 1200, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(120, 0),
		},
		{
			Query: `(sum(http_requests{group=~"p.*"})+sum(http_requests{group=~"c.*"}))[20s1ms:5s]`, // Add 1ms to the range to see the legacy behavior of the previous test.
			Result: promql.Result{
				Value: promql.Matrix{
					promql.Series{
						Floats: []promql.FPoint{{F: 1000, T: 100000}, {F: 1000, T: 105000}, {F: 1100, T: 110000}, {F: 1100, T: 115000}, {F: 1200, T: 120000}},
						Metric: labels.EmptyLabels(),
					},
				},
			},
			Start: time.Unix(120, 0),
		},
		// These tests exercise @ start() and @ end(), and use the same data as testdata/ours/subqueries.test, to
		// mirror the range query tests there.
		{
			Query: `last_over_time(other_metric[20s:10s] @ start())`,
			Result: promql.Result{
				Value: promql.Vector{
					{
						F:      -1,
						T:      40000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "floats"),
					},
					{
						H:      &histogram.FloatHistogram{Count: 1, CounterResetHint: histogram.UnknownCounterReset},
						T:      40000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "histograms"),
					},
					{
						H:      &histogram.FloatHistogram{Count: 1, CounterResetHint: histogram.UnknownCounterReset},
						T:      40000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "mixed"),
					},
				},
			},
			Start: time.Unix(40, 0),
		},
		{
			Query: `last_over_time(other_metric[20s:10s] @ end())`,
			Result: promql.Result{
				Value: promql.Vector{
					{
						F:      6,
						T:      30000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "floats"),
					},
					{
						H:      &histogram.FloatHistogram{Count: 6},
						T:      30000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "histograms"),
					},
					{
						F:      6,
						T:      30000,
						Metric: labels.FromStrings(model.MetricNameLabel, "other_metric", "type", "mixed"),
					},
				},
			},
			Start: time.Unix(30, 0),
		},
	}

	for _, testCase := range testCases {
		t.Run(fmt.Sprintf("%v evaluated at %v", testCase.Query, testCase.Start.Unix()), func(t *testing.T) {
			runTest := func(t *testing.T, engine promql.QueryEngine) {
				qry, err := engine.NewInstantQuery(context.Background(), storage, nil, testCase.Query, testCase.Start)
				require.NoError(t, err)

				res := qry.Exec(context.Background())
				mqetest.RequireEqualResults(t, testCase.Query, &testCase.Result, res, false)
				qry.Close()
			}

			t.Run(mimirEngineName, func(t *testing.T) {
				runTest(t, mimirEngine)
			})

			// Ensure our test cases are correct by running them against Prometheus' engine too.
			t.Run(prometheusEngineName, func(t *testing.T) {
				runTest(t, prometheusEngine)
			})
		})
	}
}

func TestQueryCancellation(t *testing.T) {
	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	// Simulate the query being cancelled by another goroutine by waiting for the Select() call to be made,
	// then cancel the query and wait for the query context to be cancelled.
	//
	// In both this test and production, we rely on the underlying storage responding to the context cancellation -
	// we don't explicitly check for context cancellation in the query engine.
	var q promql.Query
	queryable := cancellationQueryable{func() {
		q.Cancel()
	}}

	q, err = engine.NewInstantQuery(context.Background(), queryable, nil, "some_metric", timestamp.Time(0))
	require.NoError(t, err)
	defer q.Close()

	res := q.Exec(context.Background())

	require.Error(t, res.Err)
	require.ErrorIs(t, res.Err, context.Canceled)
	require.EqualError(t, res.Err, "context canceled: query execution cancelled")
	require.Nil(t, res.Value)
}

func TestQueryTimeout(t *testing.T) {
	opts := NewTestEngineOpts()
	opts.CommonOpts.Timeout = 20 * time.Millisecond
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	// Simulate the query doing some work and check that the query context has been cancelled.
	//
	// In both this test and production, we rely on the underlying storage responding to the context cancellation -
	// we don't explicitly check for context cancellation in the query engine.
	var q promql.Query
	queryable := cancellationQueryable{func() {
		time.Sleep(opts.CommonOpts.Timeout * 10)
	}}

	q, err = engine.NewInstantQuery(context.Background(), queryable, nil, "some_metric", timestamp.Time(0))
	require.NoError(t, err)
	defer q.Close()

	res := q.Exec(context.Background())

	require.Error(t, res.Err)
	require.ErrorIs(t, res.Err, context.DeadlineExceeded)
	require.EqualError(t, res.Err, "context deadline exceeded: query timed out")
	require.Nil(t, res.Value)
}

type cancellationQueryable struct {
	onQueried func()
}

func (w cancellationQueryable) Querier(_, _ int64) (storage.Querier, error) {
	// nolint:gosimple
	return cancellationQuerier(w), nil
}

type cancellationQuerier struct {
	onQueried func()
}

func (w cancellationQuerier) LabelValues(ctx context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, w.waitForCancellation(ctx)
}

func (w cancellationQuerier) LabelNames(ctx context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, w.waitForCancellation(ctx)
}

func (w cancellationQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.ErrSeriesSet(w.waitForCancellation(ctx))
}

func (w cancellationQuerier) Close() error {
	return nil
}

func (w cancellationQuerier) waitForCancellation(ctx context.Context) error {
	w.onQueried()

	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(time.Second):
		return errors.New("expected query context to be cancelled after 1 second, but it was not")
	}
}

func TestQueryContextCancelledOnceQueryFinished(t *testing.T) {
	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric 0+1x4
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	queryable := &contextCapturingQueryable{inner: storage}

	q, err := engine.NewInstantQuery(context.Background(), queryable, nil, "some_metric", timestamp.Time(0))
	require.NoError(t, err)
	defer q.Close()

	res := q.Exec(context.Background())
	require.NoError(t, res.Err)
	require.NotNil(t, res.Value)

	contextErr := queryable.capturedContext.Err()
	require.Equal(t, context.Canceled, contextErr)

	contextCause := context.Cause(queryable.capturedContext)
	require.ErrorIs(t, contextCause, context.Canceled)
	require.EqualError(t, contextCause, "context canceled: query execution finished")
}

type contextCapturingQueryable struct {
	capturedContext context.Context
	inner           storage.Queryable
}

func (q *contextCapturingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	innerQuerier, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}

	return &contextCapturingQuerier{
		queryable: q,
		inner:     innerQuerier,
	}, nil
}

type contextCapturingQuerier struct {
	queryable *contextCapturingQueryable
	inner     storage.Querier
}

func (q *contextCapturingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	q.queryable.capturedContext = ctx
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *contextCapturingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	q.queryable.capturedContext = ctx
	return q.inner.LabelNames(ctx, hints, matchers...)
}

func (q *contextCapturingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	q.queryable.capturedContext = ctx
	return q.inner.Select(ctx, sortSeries, hints, matchers...)
}

func (q *contextCapturingQuerier) Close() error {
	return q.inner.Close()
}

func TestInfoFunction_FetchMatchers(t *testing.T) {
	// target_info{job="c"} has no instance label, so selecting it with the first argument could make instance
	// optional in the matchers used to fetch info series.
	storage := promqltest.LoadedStorage(t, `
		load 1m
			metric{job="a", instance="x"} 1
			target_info{job="a", instance="x", data="1"} 1
			target_info{job="b", instance="y", data="2"} 1
			target_info{job="c", data="3"} 1
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	testCases := map[string]struct {
		expr string
		// expectedFirstArgumentSelect are the matchers of the select for the first argument of info(), which is
		// made first.
		expectedFirstArgumentSelect []string
		// expectedInfoSelect are the matchers of the select that info() makes for the info series to enrich the
		// first argument's series with, or nil if info() should not make that select.
		expectedInfoSelect []string
	}{
		"info series selected by the first argument do not add their identifying label values": {
			expr:                        `info({__name__=~"metric|target_info", job=~"a|b"})`,
			expectedFirstArgumentSelect: []string{`__name__=~"metric|target_info"`, `job=~"a|b"`},
			expectedInfoSelect:          []string{`__name__="target_info"`, `instance="x"`, `job="a"`},
		},
		"info series selected by the first argument do not make an identifying label optional": {
			expr:                        `info({__name__=~"metric|target_info", job=~"a|c"})`,
			expectedFirstArgumentSelect: []string{`__name__=~"metric|target_info"`, `job=~"a|c"`},
			expectedInfoSelect:          []string{`__name__="target_info"`, `instance="x"`, `job="a"`},
		},
		"no select for info series if the first argument only selects info series": {
			expr:                        `info({__name__="target_info", job="b"})`,
			expectedFirstArgumentSelect: []string{`__name__="target_info"`, `job="b"`},
			expectedInfoSelect:          nil,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			queryable := &matcherCapturingQueryable{inner: storage}
			q, err := engine.NewInstantQuery(t.Context(), queryable, nil, testCase.expr, timestamp.Time(0))
			require.NoError(t, err)
			defer q.Close()

			res := q.Exec(t.Context())
			require.NoError(t, res.Err)

			require.NotEmpty(t, queryable.capturedMatchers, "expected a select for the first argument")
			require.Equal(t, testCase.expectedFirstArgumentSelect, queryable.capturedMatchers[0], "select for the first argument")

			infoSelects := queryable.capturedMatchers[1:]
			if testCase.expectedInfoSelect == nil {
				require.Empty(t, infoSelects, "expected no select for info series")
			} else {
				require.Equal(t, [][]string{testCase.expectedInfoSelect}, infoSelects, "select for info series")
			}
		})
	}
}

// matcherCapturingQueryable records the matchers and Limit hint of each Select call, sorted, as strings.
type matcherCapturingQueryable struct {
	mu               sync.Mutex
	capturedMatchers [][]string
	capturedLimits   []int
	inner            storage.Queryable
}

func (q *matcherCapturingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	innerQuerier, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}

	return &matcherCapturingQuerier{queryable: q, inner: innerQuerier}, nil
}

type matcherCapturingQuerier struct {
	queryable *matcherCapturingQueryable
	inner     storage.Querier
}

func (q *matcherCapturingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *matcherCapturingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelNames(ctx, hints, matchers...)
}

func (q *matcherCapturingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	captured := make([]string, 0, len(matchers))
	for _, m := range matchers {
		captured = append(captured, m.String())
	}
	slices.Sort(captured)
	limit := 0
	if hints != nil {
		limit = hints.Limit
	}
	q.queryable.mu.Lock()
	q.queryable.capturedMatchers = append(q.queryable.capturedMatchers, captured)
	q.queryable.capturedLimits = append(q.queryable.capturedLimits, limit)
	q.queryable.mu.Unlock()

	return q.inner.Select(ctx, sortSeries, hints, matchers...)
}

func (q *matcherCapturingQuerier) Close() error {
	return q.inner.Close()
}

// deduplicatingMemoryTrackingQueryable mirrors querier.NewMemoryTrackingQueryable without creating
// an import cycle on pkg/querier: it charges SeriesLabelsDeduplicator during Select, decrements via
// MemoryTrackingSeriesSet.At, and releases any unconsumed label bytes on Querier.Close.
type deduplicatingMemoryTrackingQueryable struct {
	inner             storage.Queryable
	metrics           *limiter.SeriesDeduplicatorMetrics
	queryMetrics      *stats.QueryMetrics
	maxChunkBytes     int
	chunkBytesForLbls func(lbls labels.Labels) int
	failOnPositiveLim func(ctx context.Context, dedup limiter.SeriesLabelsDeduplicator, tracker *limiter.MemoryConsumptionTracker) error
}

func (q *deduplicatingMemoryTrackingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	innerQ, err := q.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return &deduplicatingMemoryTrackingQuerier{parent: q, inner: innerQ}, nil
}

type deduplicatingMemoryTrackingQuerier struct {
	parent  *deduplicatingMemoryTrackingQueryable
	inner   storage.Querier
	mu      sync.Mutex
	tracked []struct {
		dedup   limiter.SeriesLabelsDeduplicator
		tracker *limiter.MemoryConsumptionTracker
	}
}

func (q *deduplicatingMemoryTrackingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	dedup := limiter.NewSeriesLabelsDeduplicator(q.parent.metrics)
	q.mu.Lock()
	q.tracked = append(q.tracked, struct {
		dedup   limiter.SeriesLabelsDeduplicator
		tracker *limiter.MemoryConsumptionTracker
	}{dedup: dedup, tracker: tracker})
	q.mu.Unlock()

	if hints != nil && hints.Limit > 0 && q.parent.failOnPositiveLim != nil {
		if err := q.parent.failOnPositiveLim(ctx, dedup, tracker); err != nil {
			return storage.ErrSeriesSet(err)
		}
	}

	innerSet := q.inner.Select(ctx, sortSeries, hints, matchers...)
	if innerSet.Err() != nil {
		return innerSet
	}

	// Mirror multiQuerier.getQueriers: create a per-Select QueryLimiter whose rejection metric
	// recording is suppressed when ctx carries ContextWithSuppressedRejectionMetrics.
	var ql *limiter.QueryLimiter
	if q.parent.maxChunkBytes > 0 {
		qm := q.parent.queryMetrics
		if limiter.RejectionMetricsSuppressed(ctx) {
			qm = nil
		}
		ql = limiter.NewQueryLimiter(0, q.parent.maxChunkBytes, 0, 0, qm)
	}

	var buffered []storage.Series
	for innerSet.Next() {
		s := innerSet.At()
		if _, err := dedup.Deduplicate(s.Labels(), tracker); err != nil {
			return storage.ErrSeriesSet(err)
		}
		if ql != nil && q.parent.chunkBytesForLbls != nil {
			s = &chunkByteLimitedSeries{Series: s, ql: ql, bytes: q.parent.chunkBytesForLbls(s.Labels())}
		}
		buffered = append(buffered, s)
	}
	if innerSet.Err() != nil {
		return storage.ErrSeriesSet(innerSet.Err())
	}

	return series.NewMemoryTrackingSeriesSetWithDeduplicator(
		series.NewConcreteSeriesSetFromUnsortedSeries(buffered),
		tracker,
		dedup,
	)
}

type chunkByteLimitedSeries struct {
	storage.Series
	ql    *limiter.QueryLimiter
	bytes int
}

func (s *chunkByteLimitedSeries) Iterator(it chunkenc.Iterator) chunkenc.Iterator {
	if s.bytes > 0 {
		if err := s.ql.AddChunkBytes(s.bytes); err != nil {
			return series.NewErrIterator(err)
		}
	}
	return s.Series.Iterator(it)
}

func (q *deduplicatingMemoryTrackingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelValues(ctx, name, hints, matchers...)
}

func (q *deduplicatingMemoryTrackingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return q.inner.LabelNames(ctx, hints, matchers...)
}

func (q *deduplicatingMemoryTrackingQuerier) Close() error {
	err := q.inner.Close()
	q.mu.Lock()
	tracked := q.tracked
	q.tracked = nil
	q.mu.Unlock()
	for _, t := range tracked {
		t.dedup.Release(t.tracker)
	}
	return err
}

func TestInfoFunction_FilterPushdown(t *testing.T) {
	// The cluster="dup" target_info series include unrelated over-fetched series with duplicate
	// timestamps and native histograms; they must not error when metric only matches job="j1".
	st := promqltest.LoadedStorage(t, `
		load 1m
			metric{job="j1", instance="i1"} 1+1x10
			metric{job="j2", instance="i2"} 10+1x10
			metric{job="a.1", instance="10.0.0.1:8080"} 20+1x10
			metric{job="b+2", instance="10.0.0.2:8080"} 30+1x10
			metric{job="pjob", instance="i1"} 40+1x10
			metric{job="pjob"} 50+1x10
			metric{job="dup_used", instance="i1"} 60+1x10
			other{job="j1", instance="i1"} 100x10
			other{job="j1", instance="i3"} 300x10
			other{job="j2", instance="i2"} 200x10
			q 0.9x10
			non_info_metric{job="j1", instance="i1", cluster="a"} 1x10
			target_info{job="j1", instance="i1", cluster="a", extra="e1"} 1x10
			target_info{job="j2", instance="i2", cluster="a", extra="e2"} 1x10
			target_info{job="a.1", instance="10.0.0.1:8080", cluster="meta"} 1x10
			target_info{job="b+2", instance="10.0.0.2:8080", cluster="meta"} 1x10
			target_info{job="pjob", instance="i1", cluster="partial", extra="with_inst"} 1x10
			target_info{job="pjob", cluster="partial", extra="no_inst"} 1x10
			target_info{cluster="noid", extra="orphan"} 1x10
			target_info{job="only_info", instance="i9", cluster="only_info"} 1x10
			target_info{job="unused", instance="u1", cluster="dup", ver="1"} 1x10
			target_info{job="unused", instance="u1", cluster="dup", ver="2"} 1x10
			target_info{job="unused_hist", instance="u2", cluster="dup"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x10
			target_info{job="dup_used", instance="i1", cluster="dup", ver="ok"} 1x10
	`)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	evalT := timestamp.Time(10 * 60 * 1000)
	rangeStart := timestamp.Time(5 * 60 * 1000)
	rangeEnd := evalT
	step := time.Minute

	runCompare := func(t *testing.T, storageQ storage.Queryable, expr string, isRange bool, configureOpts func(*EngineOpts), configureLimits func(*StaticQueryLimitsProvider)) *matcherCapturingQueryable {
		t.Helper()

		opts := NewTestEngineOpts()
		limits := NewStaticQueryLimitsProvider()
		if configureLimits != nil {
			configureLimits(&limits)
		}
		opts.Limits = limits
		opts.EnableDelayedNameRemovalPrometheusEngine = limits.EnableDelayedNameRemoval
		if configureOpts != nil {
			configureOpts(&opts)
		}

		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		var mqe *Engine
		if opts.RangeVectorSplitting.Enabled {
			cacheKeyGen := caching.NewCacheKeyGenerator(caching.VersioningAndItemTypePrefixGenerator("IR", 1), opts.CachePrefixGenerator, false)
			irCache := rangevectorsplittingcache.NewCacheFactoryWithBackend(caching.NewInMemoryCache(), limits, cacheKeyGen, prometheus.NewRegistry(), log.NewNopLogger())
			mqe, err = NewEngineWithCache(opts, stats.NewQueryMetrics(nil), planner, irCache)
		} else {
			mqe, err = NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		}
		require.NoError(t, err)

		promOpts := opts.PrometheusEngineOpts()
		promOpts.Reg = nil
		promEng := limiter.NewUnlimitedMemoryTrackerPromQLEngine(promql.NewEngine(promOpts))

		capturing := &matcherCapturingQueryable{inner: storageQ}
		ctx := user.InjectOrgID(t.Context(), "test")

		var mqeRes, promRes *promql.Result
		if isRange {
			mqeQ, err := mqe.NewRangeQuery(ctx, capturing, nil, expr, rangeStart, rangeEnd, step)
			require.NoError(t, err)
			defer mqeQ.Close()
			mqeRes = mqeQ.Exec(ctx)

			promQ, err := promEng.NewRangeQuery(ctx, storageQ, nil, expr, rangeStart, rangeEnd, step)
			require.NoError(t, err)
			defer promQ.Close()
			promRes = promQ.Exec(ctx)
		} else {
			mqeQ, err := mqe.NewInstantQuery(ctx, capturing, nil, expr, evalT)
			require.NoError(t, err)
			defer mqeQ.Close()
			mqeRes = mqeQ.Exec(ctx)

			promQ, err := promEng.NewInstantQuery(ctx, storageQ, nil, expr, evalT)
			require.NoError(t, err)
			defer promQ.Close()
			promRes = promQ.Exec(ctx)
		}

		require.NoError(t, promRes.Err)
		require.NoError(t, mqeRes.Err)
		mqetest.RequireEqualResults(t, expr, promRes, mqeRes, false)
		return capturing
	}

	t.Run("pushdown active", func(t *testing.T) {
		cases := map[string]struct {
			expr                   string
			isRange                bool
			enableDelayedName      bool
			expectedFirstMatchers  []string
			expectedSecondMatchers []string
		}{
			"direct vector selector": {
				expr:                   `info(metric, {cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"multiple values with regex metacharacters": {
				expr:                   `info(metric, {cluster="meta"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="meta"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"10\\.0\\.0\\.1:8080|10\\.0\\.0\\.2:8080"`, `job=~"a\\.1|b\\+2"`},
			},
			"partially present identifying label is omitted": {
				expr:                   `info(metric, {cluster="partial"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="partial"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `job="pjob"`},
			},
			"rate over range vector": {
				expr:                   `info(rate(metric[5m]), {cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"rate over range vector with delayed name removal enabled": {
				expr:                   `info(rate(metric[5m]), {cluster="a"})`,
				enableDelayedName:      true,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"last_over_time over range vector": {
				expr:                   `info(last_over_time(metric[5m]), {cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"quantile_over_time with literal scalar argument": {
				expr:                   `info(quantile_over_time(0.9, metric[5m]), {cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"at modifier step invariant range query": {
				expr:                   `info(metric @ 300, {cluster="a"})`,
				isRange:                true,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"offset modifier": {
				expr:                   `info(metric offset 1m, {cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"negative-only info name matcher appends synthetic info regex": {
				expr:                   `info(metric, {__name__!="other_info", cluster="a"})`,
				expectedFirstMatchers:  []string{`__name__!="other_info"`, `__name__=~".+_info"`, `cluster="a"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|i2"`, `job=~"j1|j2"`},
			},
			"over-fetched unrelated info series with duplicate timestamps or histograms are ignored": {
				expr:                   `info(metric, {cluster="dup"})`,
				expectedFirstMatchers:  []string{`__name__="target_info"`, `cluster="dup"`},
				expectedSecondMatchers: []string{`__name__="metric"`, `instance=~"i1|u1|u2"`, `job=~"dup_used|unused|unused_hist"`},
			},
		}

		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				capturing := runCompare(t, st, tc.expr, tc.isRange, nil, func(l *StaticQueryLimitsProvider) {
					l.EnableDelayedNameRemoval = tc.enableDelayedName
				})
				require.Len(t, capturing.capturedMatchers, 2)
				require.Equal(t, tc.expectedFirstMatchers, capturing.capturedMatchers[0])
				require.Equal(t, 256, capturing.capturedLimits[0])
				require.Equal(t, tc.expectedSecondMatchers, capturing.capturedMatchers[1])
				require.Equal(t, 0, capturing.capturedLimits[1])
			})
		}
	})

	t.Run("enclosing binary op outer matchers narrow speculative info lookup", func(t *testing.T) {
		// Disable compile-time matcher propagation so job and instance constraints arrive dynamically
		// via runtime outerMatchers from the enclosing binary op (which evaluates LHS before RHS).
		capturing := runCompare(t, st, `other{job="j1"} + on(job, instance) info(metric, {cluster="a"})`, false, func(o *EngineOpts) {
			o.EnablePropagateMatchers = false
		}, nil)
		require.Len(t, capturing.capturedMatchers, 3)
		require.Equal(t, []string{`__name__="other"`, `job="j1"`}, capturing.capturedMatchers[0])
		require.Equal(t, []string{`__name__="target_info"`, `cluster="a"`, `instance=~"i1|i3"`, `job=~"j1"`}, capturing.capturedMatchers[1])
		require.Equal(t, 256, capturing.capturedLimits[1])
		require.Equal(t, []string{`__name__="metric"`, `instance="i1"`, `instance=~"i1|i3"`, `job="j1"`, `job=~"j1"`}, capturing.capturedMatchers[2])
		require.Equal(t, 0, capturing.capturedLimits[2])
	})

	t.Run("short-circuit cases", func(t *testing.T) {
		t.Run("zero matching info series skips inner select", func(t *testing.T) {
			capturing := runCompare(t, st, `info(metric, {cluster="missing"})`, false, nil, nil)
			require.Equal(t, [][]string{{`__name__="target_info"`, `cluster="missing"`}}, capturing.capturedMatchers)
			require.Equal(t, []int{256}, capturing.capturedLimits)
		})

		t.Run("non-identifying-only info series skips inner select", func(t *testing.T) {
			capturing := runCompare(t, st, `info(metric, {cluster="noid"})`, false, nil, nil)
			require.Equal(t, [][]string{{`__name__="target_info"`, `cluster="noid"`}}, capturing.capturedMatchers)
			require.Equal(t, []int{256}, capturing.capturedLimits)
		})

		t.Run("narrowed inner returning zero series succeeds under pedantic mode", func(t *testing.T) {
			capturing := runCompare(t, st, `info(metric, {cluster="only_info"})`, false, nil, nil)
			require.Equal(t, [][]string{
				{`__name__="target_info"`, `cluster="only_info"`},
				{`__name__="metric"`, `instance="i9"`, `job="only_info"`},
			}, capturing.capturedMatchers)
			require.Equal(t, []int{256, 0}, capturing.capturedLimits)
		})
	})

	t.Run("overflow above 255 info series falls back cleanly with memory tracking", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString("load 1m\n")
		for i := range 256 {
			fmt.Fprintf(&sb, "\ttarget_info{job=\"j%03d\", instance=\"i%03d\", env=\"many\"} 1x10\n", i, i)
		}
		sb.WriteString("\tmetric{job=\"j000\", instance=\"i000\"} 42x10\n")
		sb.WriteString("\tmetric{job=\"j001\", instance=\"i001\"} 43x10\n")

		overflowSt := promqltest.LoadedStorage(t, sb.String())
		t.Cleanup(func() { require.NoError(t, overflowSt.Close()) })

		memQ := &deduplicatingMemoryTrackingQueryable{
			inner:   overflowSt,
			metrics: limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
		}
		// Run with Pedantic: true (default in NewTestEngineOpts) so any leaked label memory panics.
		capturing := runCompare(t, memQ, `info(metric, {env="many"})`, false, nil, nil)

		// Expect: (1) speculative target_info with Limit=256 (aborted on 256th series),
		// (2) fallback inner metric select with Limit=0, (3) fallback narrowed target_info with Limit=0.
		require.Len(t, capturing.capturedMatchers, 3)
		require.Equal(t, []string{`__name__="target_info"`, `env="many"`}, capturing.capturedMatchers[0])
		require.Equal(t, 256, capturing.capturedLimits[0])
		require.Equal(t, []string{`__name__="metric"`}, capturing.capturedMatchers[1])
		require.Equal(t, 0, capturing.capturedLimits[1])
		require.Equal(t, []string{`__name__="target_info"`, `env="many"`, `instance=~"(i000|i001)"`, `job=~"(j000|j001)"`}, func() []string {
			// generateInfoMatchers iterates a map so regex alternative order is non-deterministic;
			// normalize only for the assertion below.
			got := slices.Clone(capturing.capturedMatchers[2])
			for idx, m := range got {
				if m == `instance=~"(i001|i000)"` {
					got[idx] = `instance=~"(i000|i001)"`
				}
				if m == `job=~"(j001|j000)"` {
					got[idx] = `job=~"(j000|j001)"`
				}
			}
			return got
		}())
		require.Equal(t, 0, capturing.capturedLimits[2])
	})

	t.Run("tight storage limit error on speculative select falls back cleanly with memory tracking", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		queryMetrics := stats.NewQueryMetrics(reg)
		memQ := &deduplicatingMemoryTrackingQueryable{
			inner:   st,
			metrics: limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
			failOnPositiveLim: func(ctx context.Context, dedup limiter.SeriesLabelsDeduplicator, tracker *limiter.MemoryConsumptionTracker) error {
				qm := queryMetrics
				if limiter.RejectionMetricsSuppressed(ctx) {
					qm = nil
				}
				ql := limiter.NewQueryLimiter(5, 0, 0, 0, qm)
				// Simulate charging several series before hitting the per-query series limit mid-Select.
				for i := range 6 {
					lbls := labels.FromStrings("__name__", "target_info", "id", fmt.Sprint(i))
					if _, err := dedup.Deduplicate(lbls, tracker); err != nil {
						return err
					}
					if err := ql.AddSeries(lbls); err != nil {
						return err
					}
				}
				return nil
			},
		}

		capturing := runCompare(t, memQ, `info(metric, {cluster="a"})`, false, nil, nil)
		require.Len(t, capturing.capturedMatchers, 3)
		require.Equal(t, 256, capturing.capturedLimits[0])
		require.Equal(t, []string{`__name__="metric"`}, capturing.capturedMatchers[1])
		require.Equal(t, 0, capturing.capturedLimits[1])
		require.Equal(t, 0, capturing.capturedLimits[2])
		require.Equal(t, float64(0), testutil.ToFloat64(queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxSeries)), "recovered speculative limit error must not increment cortex_querier_queries_rejected_total")
	})

	t.Run("deferred sample limit error during speculative info read falls back to narrowed info select", func(t *testing.T) {
		// target_info{instance="i0"} sorts before i1 and does not join metric{instance="i1"}.
		// Reading chunks for i0 triggers a deferred chunk-bytes limit error on the speculative stream.
		deferredSt := promqltest.LoadedStorage(t, `
			load 1m
				metric{job="j1", instance="i1"} 42x10
				target_info{job="j1", instance="i0", cluster="a", extra="unused"} 1x10
				target_info{job="j1", instance="i1", cluster="a", extra="used"} 1x10
		`)
		t.Cleanup(func() { require.NoError(t, deferredSt.Close()) })

		t.Run("recoverable when only non-joining targets exceed limit", func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			queryMetrics := stats.NewQueryMetrics(reg)
			memQ := &deduplicatingMemoryTrackingQueryable{
				inner:         deferredSt,
				metrics:       limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
				queryMetrics:  queryMetrics,
				maxChunkBytes: 50,
				chunkBytesForLbls: func(lbls labels.Labels) int {
					if lbls.Get("__name__") == "target_info" && lbls.Get("instance") == "i0" {
						return 100
					}
					return 10
				},
			}

			opts := NewTestEngineOpts()
			opts.Limits = NewStaticQueryLimitsProvider()
			planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			mqe, err := NewEngine(opts, queryMetrics, planner)
			require.NoError(t, err)

			capturing := &matcherCapturingQueryable{inner: memQ}
			ctx := user.InjectOrgID(t.Context(), "test")
			mqeQ, err := mqe.NewInstantQuery(ctx, capturing, nil, `info(metric, {cluster="a"})`, evalT)
			require.NoError(t, err)
			defer mqeQ.Close()
			mqeRes := mqeQ.Exec(ctx)
			require.NoError(t, mqeRes.Err)

			promOpts := opts.PrometheusEngineOpts()
			promOpts.Reg = nil
			promEng := limiter.NewUnlimitedMemoryTrackerPromQLEngine(promql.NewEngine(promOpts))
			promQ, err := promEng.NewInstantQuery(ctx, deferredSt, nil, `info(metric, {cluster="a"})`, evalT)
			require.NoError(t, err)
			defer promQ.Close()
			promRes := promQ.Exec(ctx)
			require.NoError(t, promRes.Err)
			mqetest.RequireEqualResults(t, `info(metric, {cluster="a"})`, promRes, mqeRes, false)

			// Expect: (1) speculative target_info (Limit=256), (2) narrowed metric (Limit=0),
			// (3) non-speculative narrowed fallback target_info for i1 only (Limit=0, metric NOT re-selected).
			require.Len(t, capturing.capturedMatchers, 3)
			require.Equal(t, 256, capturing.capturedLimits[0])
			require.Contains(t, capturing.capturedMatchers[1], `__name__="metric"`)
			require.Equal(t, 0, capturing.capturedLimits[1])
			require.Equal(t, []string{`__name__="target_info"`, `cluster="a"`, `instance="i1"`, `job="j1"`}, capturing.capturedMatchers[2])
			require.Equal(t, 0, capturing.capturedLimits[2])
			require.Equal(t, float64(0), testutil.ToFloat64(queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxChunkBytes)))
			require.Equal(t, float64(0), testutil.ToFloat64(queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxEstimatedQueryMemoryConsumption)))
		})

		t.Run("non-recoverable when joining target also exceeds limit still records rejection once", func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			queryMetrics := stats.NewQueryMetrics(reg)
			memQ := &deduplicatingMemoryTrackingQueryable{
				inner:         deferredSt,
				metrics:       limiter.NewSeriesDeduplicatorMetrics(prometheus.NewPedanticRegistry()),
				queryMetrics:  queryMetrics,
				maxChunkBytes: 50,
				chunkBytesForLbls: func(lbls labels.Labels) int {
					if lbls.Get("__name__") == "target_info" {
						return 100
					}
					return 10
				},
			}

			opts := NewTestEngineOpts()
			opts.Limits = NewStaticQueryLimitsProvider()
			planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			mqe, err := NewEngine(opts, queryMetrics, planner)
			require.NoError(t, err)

			ctx := user.InjectOrgID(t.Context(), "test")
			mqeQ, err := mqe.NewInstantQuery(ctx, memQ, nil, `info(metric, {cluster="a"})`, evalT)
			require.NoError(t, err)
			defer mqeQ.Close()
			mqeRes := mqeQ.Exec(ctx)
			require.Error(t, mqeRes.Err)
			require.ErrorContains(t, mqeRes.Err, "err-mimir-max-chunks-bytes-per-query")
			require.Equal(t, float64(1), testutil.ToFloat64(queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxChunkBytes)), "non-recoverable narrowed fallback failure must record rejection metric once")
		})
	})

	t.Run("eligibility exclusions", func(t *testing.T) {
		cases := map[string]struct {
			expr              string
			isRange           bool
			eagerLoad         bool
			enableDelayedName bool
			enableSplit       bool
			expectInnerFirst  bool
			expectedFirstName string
		}{
			"empty-matching data label matcher": {
				expr:              `info(metric, {cluster=~".*"})`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="metric"`,
			},
			"omitted data label matcher": {
				expr:              `info(metric)`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="metric"`,
			},
			"non-exact inner metric name": {
				expr:              `info({__name__=~"metric.*"}, {cluster="a"})`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__=~"metric.*"`,
			},
			"absent_over_time excluded": {
				expr:              `info(absent_over_time(metric[5m]), {cluster="a"})`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="metric"`,
			},
			"non-literal scalar arg in quantile_over_time": {
				expr:             `info(quantile_over_time(scalar(q), metric[5m]), {cluster="a"})`,
				expectInnerFirst: true,
			},
			"both job and instance exact on inner": {
				expr:              `info(metric{job="j1", instance="i1"}, {cluster="a"})`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="metric"`,
			},
			"EagerLoadSelectors enabled": {
				expr:      `info(metric, {cluster="a"})`,
				eagerLoad: true,
			},
			"delayed name removal enabled on rate(target_info[5m])": {
				// Under delayed name removal, rate(target_info[5m]) still carries __name__="target_info"
				// when InfoFunction.identifyIgnoreSeries runs, so those series are passed through unchanged.
				expr:              `info(rate(target_info[5m]), {cluster="a"})`,
				enableDelayedName: true,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="target_info"`,
			},
			"first_over_time on target_info preserves metric name": {
				expr:              `info(first_over_time(target_info[5m]), {cluster="a"})`,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="target_info"`,
			},
			"empty-matching info name regex with rate and delayed name removal disabled": {
				// When __name__ is stripped before info(), effectiveNameMatchers matches "", so every
				// inner series is ignored and passed through unchanged.
				expr:              `info(rate(metric[5m]), {__name__=~"target_info|", cluster="a"})`,
				enableDelayedName: false,
				expectInnerFirst:  true,
				expectedFirstName: `__name__="metric"`,
			},
			"CSE shared selector": {
				expr: `info(metric, {cluster="a"}) + metric`,
			},
			"RangeVectorSplitting enabled": {
				// RangeVectorSplitting rewrites instant range-vector functions whose range exceeds
				// SplitInterval into FunctionOverRangeVectorSplit, which is excluded from pushdown.
				expr:        `info(sum_over_time(metric[5m]), {cluster="a"})`,
				isRange:     false,
				enableSplit: true,
			},
		}

		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				capturing := runCompare(t, st, tc.expr, tc.isRange, func(o *EngineOpts) {
					o.EagerLoadSelectors = tc.eagerLoad
					if tc.enableSplit {
						o.RangeVectorSplitting.Enabled = true
						o.RangeVectorSplitting.SplitInterval = 2 * time.Minute
					}
				}, func(l *StaticQueryLimitsProvider) {
					l.EnableDelayedNameRemoval = tc.enableDelayedName
				})

				// None of the excluded cases should ever issue a bounded speculative select (Limit > 0).
				for _, lim := range capturing.capturedLimits {
					require.Equal(t, 0, lim, "excluded case must not issue speculative bounded select")
				}
				if tc.expectInnerFirst && tc.expectedFirstName != "" {
					require.NotEmpty(t, capturing.capturedMatchers)
					require.Contains(t, capturing.capturedMatchers[0], tc.expectedFirstName)
				}
			})
		}
	})
}

func TestMemoryConsumptionLimit_SingleQueries(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{idx="1"} 0+1x5
			some_metric{idx="2"} 0+1x5
			some_metric{idx="3"} 0+1x5
			some_metric{idx="4"} 0+1x5
			some_metric{idx="5"} 0+1x5
			some_histogram{idx="1"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
			some_histogram{idx="2"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	// sumGroupOverhead is the per-group struct overhead for sum() queries: SumAggregationGroup (136 bytes).
	// The group container struct comes from a zeropool and is not charged to the query.
	// This is charged to limiter.AggregationGroupStructs when each group is first created in ComputeGroups.
	sumGroupOverhead := uint64(unsafe.Sizeof(aggregations.SumAggregationGroup{}))

	// sumGroupPointerSlicesOverhead is the combined memory of the two pool-allocated []*group slices
	// used during sum() aggregation over 5 input series:
	//   - groupPointerSlicePool: 1 output group → cap=1 → 1 pointer (8 bytes)
	//   - groupPointerSlicePool (for inner groups): 5 input series → cap=8 after bucketed pool rounding → 8 pointers (64 bytes)
	sumGroupPointerSlicesOverhead := uint64(9 * unsafe.Sizeof(uintptr(0)))

	rangeQueryStatsMemoryConsumption := 3 * (8 * types.Int64Size) // Three sample counter slices (one for samples processed, one for samples read if first step, one for samples read if subsequent step), each with capacity 8 (5 steps, rounded up to nearest power of two)
	instantQueryStatsMemoryConsumption := 3 * types.Int64Size     // Three sample counter slices (same as above), each with capacity 1
	rangeQueryFinalStatsMemoryConsumption := 8 * types.Int64Size  // One more sample counter slice for the finalizedSamplesRead slice produced by OperatorEvaluationStats.FinalizeAndComputePrometheusStats.

	testCases := map[string]struct {
		expr                     string
		rangeQueryExpectedPeak   uint64
		rangeQueryLimit          uint64
		instantQueryExpectedPeak uint64
		instantQueryLimit        uint64
		shouldSucceed            bool
	}{
		"limit disabled": {
			expr:          "some_metric",
			shouldSucceed: true,

			// Each series has five samples, which will be rounded up to eight (the nearest power of two) by the bucketed pool,
			// and we have five series and each of the series has labels of the same size.
			rangeQueryExpectedPeak: 5*8*types.FPointSize + 8*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + rangeQueryStatsMemoryConsumption + rangeQueryFinalStatsMemoryConsumption,
			rangeQueryLimit:        0,

			// At peak, we'll hold all the output samples plus one series, which has one sample.
			// The output contains five samples with SeriesMetadata, which will be rounded up to eight (the nearest power of two).
			// Five out of SeriesMetadata has labels.Labels with each of them having the same ByteSize.
			instantQueryExpectedPeak: types.FPointSize + 8*(types.VectorSampleSize+types.SeriesMetadataSize) + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        0,
		},
		"limit enabled, but query does not exceed limit": {
			expr:          "some_metric",
			shouldSucceed: true,

			// Each series has five samples with SeriesMetadata, which will be rounded up to 8 (the nearest power of two) by the bucketed pool, and we have five series.
			// Five out of SeriesMetadata has labels.Labels with each of them having the same ByteSize.
			rangeQueryExpectedPeak: 5*8*types.FPointSize + 8*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + rangeQueryStatsMemoryConsumption + rangeQueryFinalStatsMemoryConsumption,
			rangeQueryLimit:        5*8*types.FPointSize + 8*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + rangeQueryStatsMemoryConsumption + rangeQueryFinalStatsMemoryConsumption,

			// At peak, we'll hold all the output samples plus one series, which has one sample.
			// The output contains five samples with SeriesMetadata, which will be rounded up to 8 (the nearest power of two).
			// Five out of SeriesMetadata has labels.Labels with each of them having the same ByteSize.
			instantQueryExpectedPeak: types.FPointSize + 8*(types.VectorSampleSize+types.SeriesMetadataSize) + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        types.FPointSize + 8*(types.VectorSampleSize+types.SeriesMetadataSize) + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + instantQueryStatsMemoryConsumption,
		},
		"limit enabled, and query exceeds limit": {
			expr:          "some_metric",
			shouldSucceed: false,

			// Allow only a single sample.
			rangeQueryLimit:   rangeQueryStatsMemoryConsumption + types.FPointSize,
			instantQueryLimit: instantQueryStatsMemoryConsumption + types.FPointSize,

			// The query never successfully allocates anything except the stats tracker.
			rangeQueryExpectedPeak:   rangeQueryStatsMemoryConsumption,
			instantQueryExpectedPeak: instantQueryStatsMemoryConsumption,
		},
		"limit enabled, query selects more samples than limit but should not load all of them into memory at once, and peak consumption is under limit": {
			expr:          "sum(some_metric)",
			shouldSucceed: true,

			// There are two stages to processing the query. They take different memory depending on whether we're running with stringlabels or not.
			// At peak we'll hold in memory either A) or B)
			// Both phases also hold the two []*group slices tracked by sumGroupPointerSlicesOverhead.
			rangeQueryExpectedPeak: max(
				// A)
				//   - 5 input series labels (8 series metadata because of bucketed pool rounding to a power of 2)
				//   - 1 output series metadata (no labels)
				//   - groupPointerSlicePool (inner) (cap=8) + groupPointerSlicePool (cap=1)
				//   - 1 sum group struct overhead
				8*types.SeriesMetadataSize+5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize())+types.SeriesMetadataSize+sumGroupPointerSlicesOverhead+sumGroupOverhead+rangeQueryStatsMemoryConsumption,
				// B)
				//   - the running total for the sum() (two floats (due to kahan) and a bool at each step, with the number of steps rounded to the nearest power of 2),
				//   - the next series from the selector
				//   - the series metadata for the output series (no labels)
				//   - groupPointerSlicePool (inner) (cap=8) + groupPointerSlicePool (cap=1)
				//   - 1 sum group struct overhead
				8*(2*types.Float64Size+types.BoolSize)+8*types.FPointSize+types.SeriesMetadataSize+sumGroupPointerSlicesOverhead+sumGroupOverhead+rangeQueryStatsMemoryConsumption,
			),
			rangeQueryLimit: max(
				// A)
				8*types.SeriesMetadataSize+5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize())+types.SeriesMetadataSize+sumGroupPointerSlicesOverhead+sumGroupOverhead+rangeQueryStatsMemoryConsumption,
				// B)
				8*(2*types.Float64Size+types.BoolSize)+8*types.FPointSize+types.SeriesMetadataSize+sumGroupPointerSlicesOverhead+sumGroupOverhead+rangeQueryStatsMemoryConsumption,
			),

			// Each series has one sample, which is already a power of two.
			// At peak we'll hold in memory 9 SeriesMetadata, plus sumGroupPointerSlicesOverhead and sumGroupOverhead.
			instantQueryExpectedPeak: 9*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + sumGroupPointerSlicesOverhead + sumGroupOverhead + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        9*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + sumGroupPointerSlicesOverhead + sumGroupOverhead + instantQueryStatsMemoryConsumption,
		},
		"limit enabled, query selects more samples than limit but should not load all of them into memory at once, and peak consumption is over limit": {
			expr:          "sum(some_metric)",
			shouldSucceed: false,

			// At peak we'll hold in memory
			//   - 5 input series labels (8 series metadata because of bucketed pool rounding to a power of 2)
			//   - 1 output series metadata (no labels). This will tip over the limit and we won't allocate it, so the peak calculations don't include it.
			rangeQueryExpectedPeak: 8*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + rangeQueryStatsMemoryConsumption,
			rangeQueryLimit:        9*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + rangeQueryStatsMemoryConsumption - 1,

			instantQueryExpectedPeak: 8*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        9*types.SeriesMetadataSize + 5*uint64(labels.FromStrings(model.MetricNameLabel, "some_metric", "idx", "i").ByteSize()) + instantQueryStatsMemoryConsumption - 1,
		},
		"histogram: limit enabled, but query does not exceed limit": {
			expr:          "sum(some_histogram)",
			shouldSucceed: true,

			// The sum() aggregator allocates:
			//  - two []*group slices via groupPointerSlicePool (cap=1, 8 bytes) and groupPointerSlicePool (inner) (cap=2, 16 bytes) = 24 bytes total.
			//  - 1 sum group struct overhead.
			// types.HistogramPointerSize is used as a proxy for pointer size (8 bytes on 64-bit platforms).
			rangeQueryExpectedPeak: 2*8*types.HistogramPointerSize + 8*types.HPointSize + types.SeriesMetadataSize + 8*types.CounterResetHintSize + 3*types.HistogramPointerSize + sumGroupOverhead + rangeQueryStatsMemoryConsumption,
			rangeQueryLimit:        2*8*types.HistogramPointerSize + 8*types.HPointSize + types.SeriesMetadataSize + 8*types.CounterResetHintSize + 3*types.HistogramPointerSize + sumGroupOverhead + rangeQueryStatsMemoryConsumption,

			// Instant peak is during accumulation: input HPoint + histogramSums/compensatingValues (2 pointers) + counterResets
			// + pool slices (3 pointers) + output SeriesMetadata + group struct overhead.
			instantQueryExpectedPeak: types.HPointSize + 5*types.HistogramPointerSize + types.CounterResetHintSize + types.SeriesMetadataSize + sumGroupOverhead + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        types.HPointSize + 5*types.HistogramPointerSize + types.CounterResetHintSize + types.SeriesMetadataSize + sumGroupOverhead + instantQueryStatsMemoryConsumption,
		},
		"histogram: limit enabled, and query exceeds limit": {
			expr:          "sum(some_histogram)",
			shouldSucceed: false,

			// The query fails after ComputeGroups charges pool slices (3*HP = 24 bytes) and sumGroupOverhead (168 bytes).
			// Loading the first input series would then exceed the limit.
			// The peak observed is the SeriesMetadata phase: 2 inner + 1 output SeriesMetadata + pool slices + sumGroupOverhead.
			rangeQueryExpectedPeak:   3*types.SeriesMetadataSize + 2*uint64(labels.FromStrings(model.MetricNameLabel, "some_histogram", "idx", "1").ByteSize()) + 3*types.HistogramPointerSize + sumGroupOverhead + rangeQueryStatsMemoryConsumption,
			rangeQueryLimit:          8*types.HPointSize + types.SeriesMetadataSize + 8*types.HistogramPointerSize + rangeQueryStatsMemoryConsumption - 1,
			instantQueryExpectedPeak: 3*types.SeriesMetadataSize + 2*uint64(labels.FromStrings(model.MetricNameLabel, "some_histogram", "idx", "1").ByteSize()) + 3*types.HistogramPointerSize + sumGroupOverhead + instantQueryStatsMemoryConsumption,
			instantQueryLimit:        types.HPointSize + types.SeriesMetadataSize + types.VectorSampleSize + instantQueryStatsMemoryConsumption - 1,
		},
	}

	createEngine := func(t *testing.T, limit uint64) (promql.QueryEngine, *prometheus.Registry) {
		reg := prometheus.NewPedanticRegistry()
		opts := NewTestEngineOpts()
		opts.CommonOpts.Reg = reg
		limits := NewStaticQueryLimitsProvider()
		limits.MaxEstimatedMemoryConsumptionPerQuery = limit
		opts.Limits = limits

		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(opts, stats.NewQueryMetrics(reg), planner)
		require.NoError(t, err)

		spanExporter.Reset()
		return engine, reg
	}

	start := timestamp.Time(0)
	end := start.Add(4 * time.Minute)
	step := time.Minute
	ctx := context.Background()

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			queryTypes := map[string]func(t *testing.T) (promql.Query, *prometheus.Registry, uint64, uint64){
				"range": func(t *testing.T) (promql.Query, *prometheus.Registry, uint64, uint64) {
					engine, reg := createEngine(t, testCase.rangeQueryLimit)
					q, err := engine.NewRangeQuery(ctx, storage, nil, testCase.expr, start, end, step)
					require.NoError(t, err)
					return q, reg, testCase.rangeQueryLimit, testCase.rangeQueryExpectedPeak
				},
				"instant": func(t *testing.T) (promql.Query, *prometheus.Registry, uint64, uint64) {
					engine, reg := createEngine(t, testCase.instantQueryLimit)
					q, err := engine.NewInstantQuery(ctx, storage, nil, testCase.expr, start)
					require.NoError(t, err)
					return q, reg, testCase.instantQueryLimit, testCase.instantQueryExpectedPeak
				},
			}

			for queryType, createQuery := range queryTypes {
				t.Run(queryType, func(t *testing.T) {
					q, reg, memoryConsumptionLimit, expectedPeakMemoryConsumption := createQuery(t)
					t.Cleanup(q.Close)

					res := q.Exec(ctx)

					if testCase.shouldSucceed {
						assert.NoError(t, res.Err)
						assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(0)), "cortex_querier_queries_rejected_total"))
					} else {
						assert.ErrorContains(t, res.Err, globalerror.MaxEstimatedMemoryConsumptionPerQuery.Error())
						assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(1)), "cortex_querier_queries_rejected_total"))
					}

					spanStubs := filter(spanExporter.GetSpans(), func(stub tracetest.SpanStub) bool {
						return stub.Name == "Evaluator.Evaluate"
					})
					require.Len(t, spanStubs, 1)
					assertEstimatedPeakMemoryConsumption(
						t,
						reg,
						spanStubs[0],
						memoryConsumptionLimit,
						expectedPeakMemoryConsumption,
						queryType,
						testCase.expr,
						start,
						end,
						step,
						testCase.shouldSucceed,
					)
				})
			}
		})
	}
}

func filter[T any](slice []T, fn func(T) bool) []T {
	var result []T
	for _, item := range slice {
		if fn(item) {
			result = append(result, item)
		}
	}
	return result
}

func assertEstimatedPeakMemoryConsumption(
	t *testing.T,
	reg *prometheus.Registry,
	span tracetest.SpanStub,
	memoryConsumptionLimit, expectedMemoryConsumptionEstimate uint64,
	queryType string,
	expr string,
	start time.Time,
	end time.Time,
	step time.Duration,
	shouldSucceed bool,
) {
	peakMemoryConsumptionHistogram := getHistogram(t, reg, "cortex_mimir_query_engine_estimated_query_peak_memory_consumption")
	require.Equal(t, float64(expectedMemoryConsumptionEstimate), peakMemoryConsumptionHistogram.GetSampleSum())

	require.NotEmpty(t, span.Events, "There should be events in the span.")

	logEvents := filter(span.Events, func(e tracesdk.Event) bool {
		return e.Name == "log" && slices.Contains(e.Attributes, attribute.String("msg", "evaluation stats"))
	})
	require.Len(t, logEvents, 1, "There should be exactly one log event in the span.")
	logEvent := logEvents[0]
	expectedFields := []attribute.KeyValue{
		attribute.String("level", "info"),
		attribute.String("msg", "evaluation stats"),
		attribute.Int64("estimatedPeakMemoryConsumption", int64(expectedMemoryConsumptionEstimate)),
		attribute.String("originalExpression", expr),
		attribute.String("timeRangeType", queryType),
		attribute.Int("nodeCount", 1),
	}

	switch queryType {
	case "instant":
		expectedFields = append(expectedFields,
			attribute.Int64("time", start.UnixMilli()),
		)
	case "range":
		expectedFields = append(expectedFields,
			attribute.Int64("start", start.UnixMilli()),
			attribute.Int64("end", end.UnixMilli()),
			attribute.Int64("step", step.Milliseconds()),
		)
	default:
		panic(fmt.Sprintf("unknown query type: %s", queryType))
	}

	if shouldSucceed {
		expectedFields = append(expectedFields, attribute.String("status", "success"))
	} else {
		expectedFields = append(expectedFields,
			attribute.String("status", "failed"),
			attribute.String("err", limiter.NewMaxEstimatedMemoryConsumptionPerQueryLimitError(memoryConsumptionLimit).Error()),
		)
	}

	require.ElementsMatch(t, expectedFields, logEvent.Attributes)
}

type panickingOperator struct {
	*operators.TestOperator
	panicValue string
}

func (o *panickingOperator) SeriesMetadata(context.Context, types.Matchers) ([]types.SeriesMetadata, error) {
	panic(o.panicValue)
}

func TestEvaluator_PanicDuringEvaluationIsLoggedAsFailedAndRePanics(t *testing.T) {
	opts := NewTestEngineOpts()
	opts.CommonOpts.Reg = prometheus.NewPedanticRegistry()

	spanExporter.Reset()

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(opts.CommonOpts.Reg), planner)
	require.NoError(t, err)

	memoryConsumptionTracker := engine.memoryConsumptionTrackerFactory.NewMemoryConsumptionTracker(context.Background(), 0, "")
	timeRange := types.NewInstantQueryTimeRange(timestamp.Time(0))

	node := &core.VectorSelector{VectorSelectorDetails: &core.VectorSelectorDetails{
		Matchers: []core.LabelMatcher{
			{Type: labels.MatchEqual, Name: "__name__", Value: "some_metric"},
		},
	}}
	op := &panickingOperator{
		TestOperator: &operators.TestOperator{MemoryConsumptionTracker: memoryConsumptionTracker},
		panicValue:   "injected panic during evaluation",
	}

	nodeRequests := []NodeEvaluationRequest{
		{Node: node, TimeRange: timeRange, operator: op},
	}
	params := &planning.OperatorParameters{MemoryConsumptionTracker: memoryConsumptionTracker}

	evaluator, err := NewEvaluator(nodeRequests, params, engine, "panicking_query")
	require.NoError(t, err)

	observer := &noopEvaluationObserver{}

	// The panic must propagate: we only add diagnostics, we do not contain it.
	require.PanicsWithValue(t, "injected panic during evaluation", func() {
		_ = evaluator.Evaluate(context.Background(), observer)
	})

	// The deferred "evaluation stats" log event must report the query as failed (not successful) and
	// include the original expression, so the offending query is diagnosable.
	spans := filter(spanExporter.GetSpans(), func(s tracetest.SpanStub) bool {
		return s.Name == "Evaluator.Evaluate"
	})
	require.Len(t, spans, 1)

	logEvents := filter(spans[0].Events, func(e tracesdk.Event) bool {
		return e.Name == "log" && slices.Contains(e.Attributes, attribute.String("msg", "evaluation stats"))
	})
	require.Len(t, logEvents, 1)

	require.Contains(t, logEvents[0].Attributes, attribute.String("status", "failed"))
	require.Contains(t, logEvents[0].Attributes, attribute.String("originalExpression", "panicking_query"))
}

func TestMemoryConsumptionLimit_MultipleQueries(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{idx="1"} 0+1x5
			some_metric{idx="2"} 0+1x5
			some_metric{idx="3"} 0+1x5
			some_metric{idx="4"} 0+1x5
			some_metric{idx="5"} 0+1x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	reg := prometheus.NewPedanticRegistry()
	opts := NewTestEngineOpts()
	opts.CommonOpts.Reg = reg

	limits := NewStaticQueryLimitsProvider()
	limits.MaxEstimatedMemoryConsumptionPerQuery = 900
	opts.Limits = limits
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(reg), planner)
	require.NoError(t, err)

	runQuery := func(expr string, shouldSucceed bool) {
		q, err := engine.NewRangeQuery(context.Background(), storage, nil, expr, timestamp.Time(0), timestamp.Time(0).Add(4*time.Minute), time.Minute)
		require.NoError(t, err)
		defer q.Close()

		res := q.Exec(context.Background())

		if shouldSucceed {
			require.NoError(t, res.Err)
		} else {
			require.ErrorContains(t, res.Err, globalerror.MaxEstimatedMemoryConsumptionPerQuery.Error())
		}
	}

	runQuery(`some_metric{idx=~"1"}`, true)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(0)), "cortex_querier_queries_rejected_total"))

	runQuery(`some_metric{idx=~"1|2|3"}`, true)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(0)), "cortex_querier_queries_rejected_total"))

	runQuery(`some_metric{idx=~"1|2|3|4"}`, false)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(1)), "cortex_querier_queries_rejected_total"))

	runQuery(`some_metric{idx=~"1|2|3|4"}`, false)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(2)), "cortex_querier_queries_rejected_total"))

	runQuery(`some_metric{idx=~"1|2|3"}`, true)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(rejectedMetrics(2)), "cortex_querier_queries_rejected_total"))
}

func TestEvaluator_ReportsMemoryConsumptionLimit(t *testing.T) {
	spanExporter.Reset()

	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric 0+1x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	reg := prometheus.NewPedanticRegistry()
	opts := NewTestEngineOpts()
	opts.CommonOpts.Reg = reg

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(reg), planner)
	require.NoError(t, err)

	ctx := context.Background()
	expr := "some_metric"
	plan, err := planner.NewQueryPlan(ctx, expr, types.NewInstantQueryTimeRange(timestamp.Time(0)), DefaultLookbackDelta, false, nil, NoopPlanningObserver{})
	require.NoError(t, err)

	evaluator, err := engine.NewEvaluator(ctx, storage, plan.Parameters, []NodeEvaluationRequest{{Node: plan.Root, TimeRange: plan.Parameters.TimeRange}})
	require.NoError(t, err)

	err = evaluator.Evaluate(ctx, noopEvaluationObserver{})
	require.NoError(t, err)

	spanStubs := filter(spanExporter.GetSpans(), func(stub tracetest.SpanStub) bool {
		return stub.Name == "Evaluator.Evaluate"
	})
	require.Len(t, spanStubs, 1)
	assertEstimatedPeakMemoryConsumption(
		t,
		reg,
		spanStubs[0],
		0,
		85,
		"instant",
		expr,
		timestamp.Time(0),
		timestamp.Time(0),
		0,
		true,
	)
}

func TestQuery_ExecDeregistersTrackerOnFailure(t *testing.T) {
	// Verify that when Query.Exec() fails (e.g. memory limit exceeded), the tracker is
	// deregistered from the InflightMemoryConsumptionTracker even if the caller never
	// calls Query.Close(). Successful queries still rely on Close() to deregister.

	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{idx="1"} 0+1x5
			some_metric{idx="2"} 0+1x5
			some_metric{idx="3"} 0+1x5
			some_metric{idx="4"} 0+1x5
			some_metric{idx="5"} 0+1x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	reg := prometheus.NewPedanticRegistry()
	queryMetrics := stats.NewQueryMetrics(reg)
	inflightTracker := limiter.NewInflightMemoryConsumptionTracker(reg, queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxEstimatedQueryMemoryConsumption))

	opts := NewTestEngineOpts()
	opts.CommonOpts.Reg = reg
	opts.Pedantic = false // We intentionally don't call Close(), so disable pedantic mode.
	opts.MemoryConsumptionTrackerFactory = inflightTracker

	limits := NewStaticQueryLimitsProvider()
	limits.MaxEstimatedMemoryConsumptionPerQuery = 1 // 1 byte limit — any query will exceed this.
	opts.Limits = limits

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, queryMetrics, planner)
	require.NoError(t, err)

	q, err := engine.NewInstantQuery(context.Background(), storage, nil, "some_metric", timestamp.Time(0))
	require.NoError(t, err)

	const sampledMetric = "cortex_querier_inflight_query_sampled_count"
	const sampledHelp = "# HELP cortex_querier_inflight_query_sampled_count Number of in-flight memory consumption trackers accumulated during the last metrics collection.\n# TYPE cortex_querier_inflight_query_sampled_count gauge\n"

	// The tracker should be registered before Exec.
	require.True(t, inflightTracker.IsTracking(q.(*Query).memoryConsumptionTracker))
	require.NoError(t, testutil.CollectAndCompare(inflightTracker, strings.NewReader(sampledHelp+"cortex_querier_inflight_query_sampled_count 1\n"), sampledMetric))

	// Exec should fail due to memory limit.
	res := q.Exec(context.Background())
	require.ErrorContains(t, res.Err, "failed to prepare query: the query exceeded the maximum allowed estimated amount of memory consumed by a single query (limit: 1 bytes) (err-mimir-max-estimated-memory-consumption-per-query).")

	// The tracker must be deregistered even though we never called q.Close().
	require.False(t, inflightTracker.IsTracking(q.(*Query).memoryConsumptionTracker))
	require.NoError(t, testutil.CollectAndCompare(inflightTracker, strings.NewReader(sampledHelp+"cortex_querier_inflight_query_sampled_count 0\n"), sampledMetric))
}

func TestQuery_CloseDeregistersTrackerOnSuccess(t *testing.T) {
	// Verify that when Query.Exec() succeeds, the tracker remains registered until
	// the caller calls Query.Close(). This is the counterpart of
	// TestQuery_ExecDeregistersTrackerOnFailure for the success path.

	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{idx="1"} 0+1x5
			some_metric{idx="2"} 0+1x5
			some_metric{idx="3"} 0+1x5
			some_metric{idx="4"} 0+1x5
			some_metric{idx="5"} 0+1x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	reg := prometheus.NewPedanticRegistry()
	queryMetrics := stats.NewQueryMetrics(reg)
	inflightTracker := limiter.NewInflightMemoryConsumptionTracker(reg, queryMetrics.QueriesRejectedTotal.WithLabelValues(stats.RejectReasonMaxEstimatedQueryMemoryConsumption))

	opts := NewTestEngineOpts()
	opts.CommonOpts.Reg = reg
	opts.MemoryConsumptionTrackerFactory = inflightTracker

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, queryMetrics, planner)
	require.NoError(t, err)

	q, err := engine.NewInstantQuery(context.Background(), storage, nil, "some_metric", timestamp.Time(0))
	require.NoError(t, err)

	const sampledMetric = "cortex_querier_inflight_query_sampled_count"
	const sampledHelp = "# HELP cortex_querier_inflight_query_sampled_count Number of in-flight memory consumption trackers accumulated during the last metrics collection.\n# TYPE cortex_querier_inflight_query_sampled_count gauge\n"

	// The tracker should be registered before Exec.
	require.True(t, inflightTracker.IsTracking(q.(*Query).memoryConsumptionTracker))
	require.NoError(t, testutil.CollectAndCompare(inflightTracker, strings.NewReader(sampledHelp+"cortex_querier_inflight_query_sampled_count 1\n"), sampledMetric))

	// Exec should succeed with an unlimited memory limit.
	res := q.Exec(context.Background())
	require.NoError(t, res.Err)

	// The tracker should still be registered between Exec returning and Close being called.
	require.True(t, inflightTracker.IsTracking(q.(*Query).memoryConsumptionTracker))
	require.NoError(t, testutil.CollectAndCompare(inflightTracker, strings.NewReader(sampledHelp+"cortex_querier_inflight_query_sampled_count 1\n"), sampledMetric))

	q.Close()

	// After Close, the tracker must be deregistered.
	require.False(t, inflightTracker.IsTracking(q.(*Query).memoryConsumptionTracker))
	require.NoError(t, testutil.CollectAndCompare(inflightTracker, strings.NewReader(sampledHelp+"cortex_querier_inflight_query_sampled_count 0\n"), sampledMetric))
}

type noopEvaluationObserver struct{}

func (n noopEvaluationObserver) SeriesMetadataEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, series []types.SeriesMetadata) error {
	return nil
}

func (n noopEvaluationObserver) InstantVectorSeriesDataEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, seriesIndex int, seriesCount int, seriesData types.InstantVectorSeriesData) error {
	return nil
}

func (n noopEvaluationObserver) RangeVectorStepSamplesEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, seriesIndex int, stepIndex int, stepData *types.RangeVectorStepData) error {
	return nil
}

func (n noopEvaluationObserver) ScalarEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, data types.ScalarData) error {
	return nil
}

func (n noopEvaluationObserver) StringEvaluated(ctx context.Context, evaluator *Evaluator, node planning.Node, data string) error {
	return nil
}

func (n noopEvaluationObserver) EvaluationCompleted(ctx context.Context, evaluator *Evaluator, nodeInfo map[planning.Node]NodeCompletionInfo) error {
	return nil
}

func rejectedMetrics(rejectedDueToMemoryConsumption int) string {
	return fmt.Sprintf(`
		# HELP cortex_querier_queries_rejected_total Number of queries that were rejected, for example because they exceeded a limit.
		# TYPE cortex_querier_queries_rejected_total counter
		cortex_querier_queries_rejected_total{reason="max-estimated-fetched-chunks-per-query"} 0
		cortex_querier_queries_rejected_total{reason="max-estimated-memory-consumption-per-query"} %v
		cortex_querier_queries_rejected_total{reason="max-fetched-chunk-bytes-per-query"} 0
		cortex_querier_queries_rejected_total{reason="max-fetched-chunks-per-query"} 0
		cortex_querier_queries_rejected_total{reason="max-fetched-series-per-query"} 0
	`, rejectedDueToMemoryConsumption)
}

func getMetrics(t *testing.T, reg *prometheus.Registry, name string) []*dto.Metric {
	metrics, err := reg.Gather()
	require.NoError(t, err)

	for _, m := range metrics {
		if m.GetName() == name {
			return m.Metric
		}
	}

	require.Fail(t, "expected to find a metric with name "+name)
	return nil
}

func getHistogram(t *testing.T, reg *prometheus.Registry, name string) *dto.Histogram {
	m := getMetrics(t, reg, name)
	require.Len(t, m, 1)

	return m[0].Histogram
}

func TestEngine_AcquireQuerySlot(t *testing.T) {
	opts := NewTestEngineOpts()
	tracker := &testQueryTracker{}
	opts.ActiveQueryTracker = tracker
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	release, err := engine.AcquireQuerySlot(t.Context(), "up")
	require.NoError(t, err)
	require.Equal(t, []trackedQuery{{expr: "up", stage: "cost-estimation"}}, tracker.queries)
	release()
	require.Equal(t, []trackedQuery{{expr: "up", stage: "cost-estimation", deleted: true}}, tracker.queries)
}

func TestActiveQueryTracker_SuccessfulQuery(t *testing.T) {
	opts := NewTestEngineOpts()
	tracker := &testQueryTracker{}
	opts.ActiveQueryTracker = tracker
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	testActiveQueryTracker(
		t, engine, tracker,
		trackedQuery{expr: "test_query", stage: "planning", deleted: true},
		trackedQuery{expr: "test_query", stage: "materialization", deleted: true},
	)
}

func testActiveQueryTracker(t *testing.T, engine *Engine, tracker *testQueryTracker, expectedCreationActivities ...trackedQuery) {
	innerStorage := promqltest.LoadedStorage(t, "")
	t.Cleanup(func() { require.NoError(t, innerStorage.Close()) })

	// Use a fake queryable as a way to check that the query is recorded as active while the query is in progress.
	queryTrackingTestingQueryable := &activeQueryTrackerQueryable{
		innerStorage: innerStorage,
		tracker:      tracker,
	}

	queryTypes := map[string]func(expr string) (promql.Query, types.QueryTimeRange, error){
		"range": func(expr string) (promql.Query, types.QueryTimeRange, error) {
			start := timestamp.Time(0)
			end := timestamp.Time(0).Add(time.Hour)
			step := time.Minute
			q, err := engine.NewRangeQuery(context.Background(), queryTrackingTestingQueryable, nil, expr, start, end, step)

			return q, types.NewRangeQueryTimeRange(start, end, step), err
		},
		"instant": func(expr string) (promql.Query, types.QueryTimeRange, error) {
			ts := timestamp.Time(0)
			q, err := engine.NewInstantQuery(context.Background(), queryTrackingTestingQueryable, nil, expr, ts)
			return q, types.NewInstantQueryTimeRange(ts), err
		},
	}

	for queryType, createQuery := range queryTypes {
		t.Run(queryType+" query", func(t *testing.T) {
			expr := "test_query"
			queryTrackingTestingQueryable.activeQueryAtQueryTime = trackedQuery{}
			tracker.Clear()

			q, timeRange, err := createQuery(expr)
			require.NoError(t, err)
			defer q.Close()

			for i := range expectedCreationActivities {
				expectedCreationActivities[i].timeRange = timeRange
			}

			require.Equal(t, expectedCreationActivities, tracker.queries)

			res := q.Exec(context.Background())
			require.NoError(t, res.Err)

			// Check that the query was active in the query tracker while the query was executing.
			require.Equal(t, expr, queryTrackingTestingQueryable.activeQueryAtQueryTime.expr)
			require.False(t, queryTrackingTestingQueryable.activeQueryAtQueryTime.deleted)

			// Check that the query has now been marked as deleted in the query tracker.
			require.NotEmpty(t, tracker.queries)
			trackedQuery := tracker.queries[len(tracker.queries)-1]
			require.Equal(t, expr, trackedQuery.expr)
			require.Equal(t, true, trackedQuery.deleted)
		})
	}
}

func TestActiveQueryTracker_FailedQuery(t *testing.T) {
	opts := NewTestEngineOpts()
	tracker := &testQueryTracker{}
	opts.ActiveQueryTracker = tracker
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	innerStorage := promqltest.LoadedStorage(t, "")
	t.Cleanup(func() { require.NoError(t, innerStorage.Close()) })

	// Use a fake queryable as a way to check that the query is recorded as active while the query is in progress,
	// and to inject an error that causes the query to fail.
	queryTrackingTestingQueryable := &activeQueryTrackerQueryable{
		innerStorage: innerStorage,
		tracker:      tracker,
		err:          errors.New("something went wrong inside the query"),
	}

	expr := "test_metric"
	q, err := engine.NewInstantQuery(context.Background(), queryTrackingTestingQueryable, nil, expr, timestamp.Time(0))
	require.NoError(t, err)
	defer q.Close()

	res := q.Exec(context.Background())
	require.EqualError(t, res.Err, "something went wrong inside the query")

	// Check that the query was active in the query tracker while the query was executing.
	require.Equal(t, expr, queryTrackingTestingQueryable.activeQueryAtQueryTime.expr)
	require.False(t, queryTrackingTestingQueryable.activeQueryAtQueryTime.deleted)

	// Check that the query has now been marked as deleted in the query tracker.
	require.NotEmpty(t, tracker.queries)
	trackedQuery := tracker.queries[len(tracker.queries)-1]
	require.Equal(t, expr, trackedQuery.expr)
	require.Equal(t, true, trackedQuery.deleted)
}

type testQueryTracker struct {
	queries []trackedQuery
}

type trackedQuery struct {
	expr      string
	stage     string
	timeRange types.QueryTimeRange
	deleted   bool
}

func (qt *testQueryTracker) GetMaxConcurrent() int {
	return 0
}

func (qt *testQueryTracker) InsertWithDetails(ctx context.Context, query string, stage string, includeTimeRange bool, timeRange types.QueryTimeRange) (int, error) {
	qt.queries = append(qt.queries, trackedQuery{
		expr:      query,
		stage:     stage,
		timeRange: timeRange,
		deleted:   false,
	})

	return len(qt.queries) - 1, nil
}

func (qt *testQueryTracker) Delete(insertIndex int) {
	qt.queries[insertIndex].deleted = true
}

func (qt *testQueryTracker) Close() error {
	return nil
}

func (qt *testQueryTracker) Clear() {
	qt.queries = nil
}

type activeQueryTrackerQueryable struct {
	tracker *testQueryTracker

	activeQueryAtQueryTime trackedQuery

	innerStorage storage.Queryable
	err          error
}

func (a *activeQueryTrackerQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	a.activeQueryAtQueryTime = a.tracker.queries[len(a.tracker.queries)-1]

	if a.err != nil {
		return nil, a.err
	}

	return a.innerStorage.Querier(mint, maxt)
}

func TestActiveQueryTracker_WaitingForTrackerIncludesQueryTimeout(t *testing.T) {
	tracker := &timeoutTestingQueryTracker{}
	opts := NewTestEngineOpts()
	opts.CommonOpts.Timeout = 10 * time.Millisecond
	opts.ActiveQueryTracker = tracker
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	queryTypes := map[string]func() (promql.Query, error){
		"range": func() (promql.Query, error) {
			return engine.NewRangeQuery(context.Background(), nil, nil, "some_test_query", timestamp.Time(0), timestamp.Time(0).Add(time.Hour), time.Minute)
		},
		"instant": func() (promql.Query, error) {
			return engine.NewInstantQuery(context.Background(), nil, nil, "some_test_query", timestamp.Time(0))
		},
	}

	for queryType, createQuery := range queryTypes {
		t.Run(queryType+" query", func(t *testing.T) {
			tracker.shouldWaitForTimeout = false // Query planning adds activities to the tracker, but we're not interested in testing that these activities are considered in the query timeout here.
			q, err := createQuery()
			require.NoError(t, err)
			tracker.shouldWaitForTimeout = true
			defer q.Close()

			tracker.sawTimeout = false
			res := q.Exec(context.Background())

			require.True(t, tracker.sawTimeout, "query tracker was not called with a context that timed out")

			require.Error(t, res.Err)
			require.ErrorIs(t, res.Err, context.DeadlineExceeded)
			require.EqualError(t, res.Err, "context deadline exceeded: query timed out")
			require.Nil(t, res.Value)
		})
	}
}

type timeoutTestingQueryTracker struct {
	shouldWaitForTimeout bool
	sawTimeout           bool
}

func (t *timeoutTestingQueryTracker) GetMaxConcurrent() int {
	return 0
}

func (t *timeoutTestingQueryTracker) InsertWithDetails(ctx context.Context, query string, stage string, includeTimeRange bool, timeRange types.QueryTimeRange) (int, error) {
	if !t.shouldWaitForTimeout {
		return 0, nil
	}

	select {
	case <-ctx.Done():
		t.sawTimeout = true
		return 0, context.Cause(ctx)
	case <-time.After(time.Second):
		return 0, errors.New("gave up waiting for query to time out")
	}
}

func (t *timeoutTestingQueryTracker) Delete(_ int) {}

func (t *timeoutTestingQueryTracker) Close() error {
	return nil
}

type annotationTestCase struct {
	data                       string
	expr                       string
	expectedWarningAnnotations []string
	expectedInfoAnnotations    []string

	// an alternate set of annotations for when delayed name removal is enabled.
	// if not set the test will fall back to expectedWarningAnnotations / expectedInfoAnnotations
	expectedWarningAnnotationsDelayedNameRemovalEnabled []string
	expectedInfoAnnotationsDelayedNameRemovalEnabled    []string

	// an alternate set of info annotations for Prometheus where it differs,
	// including both instant and range queries.
	// if not set the test will fall back to expectedInfoAnnotations / expectedInfoAnnotationsDelayedNameRemovalEnabled
	// This is only required temporarily until we fix merging annotations in MQE.
	expectedInfoAnnotationsPrometheus                               []string
	expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheus      []string
	expectedInfoAnnotationsPrometheusRange                          []string
	expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheusRange []string
	skipComparingAnnotationsWithPrometheus                          bool

	skipComparisonWithPrometheusReason string
	instantEvaluationTimestamp         *time.Time
}

func (a annotationTestCase) getExpectedInfoAnnotations(delayedNameRemovalEnabled bool, engineName, queryType string) []string {
	isRangeQuery := queryType == "range"

	// Prometheus engine may have specific annotations that differ from Mimir
	if engineName == prometheusEngineName {
		if delayedNameRemovalEnabled {
			if isRangeQuery && a.expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheusRange != nil {
				return a.expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheusRange
			}
			if !isRangeQuery && a.expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheus != nil {
				return a.expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheus
			}
		}
		if isRangeQuery && a.expectedInfoAnnotationsPrometheusRange != nil {
			return a.expectedInfoAnnotationsPrometheusRange
		}
		if !isRangeQuery && a.expectedInfoAnnotationsPrometheus != nil {
			return a.expectedInfoAnnotationsPrometheus
		}
	}

	if delayedNameRemovalEnabled && a.expectedInfoAnnotationsDelayedNameRemovalEnabled != nil {
		return a.expectedInfoAnnotationsDelayedNameRemovalEnabled
	}
	return a.expectedInfoAnnotations
}

func (a annotationTestCase) getExpectedWarningAnnotations(delayedNameRemovalEnabled bool) []string {
	if delayedNameRemovalEnabled && a.expectedWarningAnnotationsDelayedNameRemovalEnabled != nil {
		return a.expectedWarningAnnotationsDelayedNameRemovalEnabled
	}
	return a.expectedWarningAnnotations
}

func runAnnotationTests(t *testing.T, testCases map[string]annotationTestCase) {
	startT := timestamp.Time(0).Add(time.Minute)
	step := time.Minute
	endT := startT.Add(2 * step)

	// create 2 sets of engines - a Mimir and Prometheus engine each with EnableDelayedNameRemoval=true and other with EnableDelayedNameRemoval=false
	// there are some histogram annotation test cases which will emit a different warning/info annotation string depending on the delayed name removal setting
	engineSets := make([]struct {
		mimirEngine               promql.QueryEngine
		prometheusEngine          promql.QueryEngine
		delayedNameRemovalEnabled bool
	}, 0, 2)

	for _, delayedNameRemovalEnabled := range []bool{true, false} {
		opts := NewTestEngineOpts()
		limits := NewStaticQueryLimitsProvider()
		limits.EnableDelayedNameRemoval = delayedNameRemovalEnabled
		opts.Limits = limits
		opts.EnableDelayedNameRemovalPrometheusEngine = delayedNameRemovalEnabled

		planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)
		prometheusEngine := promql.NewEngine(opts.PrometheusEngineOpts())

		engineSets = append(engineSets, struct {
			mimirEngine               promql.QueryEngine
			prometheusEngine          promql.QueryEngine
			delayedNameRemovalEnabled bool
		}{
			mimirEngine:               mimirEngine,
			prometheusEngine:          prometheusEngine,
			delayedNameRemovalEnabled: delayedNameRemovalEnabled,
		})
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			store := promqltest.LoadedStorage(t, "load 1m\n"+strings.TrimSpace(testCase.data))
			t.Cleanup(func() { _ = store.Close() })

			queryTypes := map[string]func(engine promql.QueryEngine) (promql.Query, error){
				"range": func(engine promql.QueryEngine) (promql.Query, error) {
					return engine.NewRangeQuery(context.Background(), store, nil, testCase.expr, startT, endT, step)
				},
				"instant": func(engine promql.QueryEngine) (promql.Query, error) {
					t := startT

					if testCase.instantEvaluationTimestamp != nil {
						t = *testCase.instantEvaluationTimestamp
					}

					return engine.NewInstantQuery(context.Background(), store, nil, testCase.expr, t)
				},
			}

			for queryType, generator := range queryTypes {
				for _, engineSet := range engineSets {
					subTestName := fmt.Sprintf("%s - delayed name removal enabled=%t", queryType, engineSet.delayedNameRemovalEnabled)
					t.Run(subTestName, func(t *testing.T) {
						results := make([]*promql.Result, 0, 2)
						cleanups := make([]func(), 0, 2)
						t.Cleanup(func() {
							for _, cleanup := range cleanups {
								cleanup()
							}
						})

						for _, engine := range []promql.QueryEngine{engineSet.mimirEngine, engineSet.prometheusEngine} {
							if engine == engineSet.prometheusEngine && testCase.skipComparisonWithPrometheusReason != "" {
								t.Logf("Skipping comparison with Prometheus' engine: %v", testCase.skipComparisonWithPrometheusReason)
								continue
							}
							engineName := mimirEngineName
							if engine == engineSet.prometheusEngine {
								engineName = prometheusEngineName
							}
							t.Run(engineName, func(t *testing.T) {
								query, err := generator(engine)
								require.NoError(t, err)
								cleanups = append(cleanups, query.Close)

								res := query.Exec(context.Background())
								require.NoError(t, res.Err)
								results = append(results, res)

								warnings, infos := res.Warnings.AsStrings(testCase.expr, 0, 0)
								require.ElementsMatch(t, testCase.getExpectedWarningAnnotations(engineSet.delayedNameRemovalEnabled), warnings)
								require.ElementsMatch(t, testCase.getExpectedInfoAnnotations(engineSet.delayedNameRemovalEnabled, engineName, queryType), infos)
							})
						}

						// If both results are available, compare them (sometimes we skip prometheus)
						if len(results) == 2 {
							// We do this extra comparison to ensure that we don't skip a series that may be outputted during a warning
							// or vice-versa where no result may be expected etc.
							mqetest.RequireEqualResults(t, testCase.expr, results[0], results[1], testCase.skipComparingAnnotationsWithPrometheus)
						}
					})
				}
			}
		})
	}
}

func TestAnnotations(t *testing.T) {
	floatData := `
		metric{type="float", series="1"} 0+1x3
		metric{type="float", series="2"} 1+1x3
	`

	mixedFloatHistogramData := `
		metric{type="float", series="1"} 0+1x3
		metric{type="float", series="2"} 1+1x3
		metric{type="histogram", series="1"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{type="histogram", series="2"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
	`

	nativeHistogramsWithCustomBucketsData := `
		metric{series="exponential-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{series="custom-buckets-1"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}}+{{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1 2 1]}}x3
		metric{series="custom-buckets-2"} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}}+{{schema:-53 sum:5 count:4 custom_values:[2 3] buckets:[1 2 1]}}x3
		metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
		metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1 2 1]}}
	`

	nativeHistogramsWithResetHintsMix := `
		metric{reset_hint="unknown"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{reset_hint="gauge"} {{schema:0 sum:0 count:0 counter_reset_hint:gauge}}+{{schema:0 sum:5 count:4 buckets:[1 2 1] counter_reset_hint:gauge}}x3
		metric{reset_hint="gauge-unknown"} {{schema:0 sum:0 count:0 counter_reset_hint:gauge}} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{reset_hint="unknown-gauge"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1] counter_reset_hint:gauge}}x3
	`

	testCases := map[string]annotationTestCase{
		"sum() with float and native histogram at same step": {
			data:                       mixedFloatHistogramData,
			expr:                       "sum by (series) (metric)",
			expectedWarningAnnotations: []string{`PromQL warning: encountered a mix of histograms and floats for aggregation (1:18)`},
		},
		"sum() with floats and native histograms for different output series at the same step": {
			data: mixedFloatHistogramData,
			expr: "sum by (type) (metric)",
		},
		"sum() with only floats": {
			data: mixedFloatHistogramData,
			expr: `sum(metric{type="float"})`,
		},
		"sum() with only native histograms": {
			data: mixedFloatHistogramData,
			expr: `sum(metric{type="histogram"})`,
		},

		"delta() over a native histogram with unknown CounterResetHint": {
			data:                       nativeHistogramsWithResetHintsMix,
			expr:                       `delta(metric{reset_hint="unknown"}[3m])`,
			expectedWarningAnnotations: []string{`PromQL warning: this native histogram metric is not a gauge: "metric" (1:7)`},
		},
		"delta() over a native histogram with gauge CounterResetHint": {
			data: nativeHistogramsWithResetHintsMix,
			expr: `delta(metric{reset_hint="gauge"}[3m])`,
		},
		"delta() with first point having gauge CounterResetHint and last point having unknown CounterResetHint": {
			data:                       nativeHistogramsWithResetHintsMix,
			expr:                       `delta(metric{reset_hint="gauge-unknown"}[3m])`,
			expectedWarningAnnotations: []string{`PromQL warning: this native histogram metric is not a gauge: "metric" (1:7)`},
		},
		"delta() with first point having unknown CounterResetHint and last point having gauge CounterResetHint": {
			data:                       nativeHistogramsWithResetHintsMix,
			expr:                       `delta(metric{reset_hint="unknown-gauge"}[3m])`,
			expectedWarningAnnotations: []string{`PromQL warning: this native histogram metric is not a gauge: "metric" (1:7)`},
		},

		"stdvar() with only floats": {
			data: mixedFloatHistogramData,
			expr: `stdvar(metric{type="float"})`,
		},
		"stdvar() with only native histograms": {
			data:                    mixedFloatHistogramData,
			expr:                    `stdvar(metric{type="histogram"})`,
			expectedInfoAnnotations: []string{"PromQL info: ignored histogram in stdvar aggregation (1:8)"},
		},

		"stddev() with only floats": {
			data: mixedFloatHistogramData,
			expr: `stddev(metric{type="float"})`,
		},
		"stddev() with only native histograms": {
			data:                    mixedFloatHistogramData,
			expr:                    `stddev(metric{type="histogram"})`,
			expectedInfoAnnotations: []string{"PromQL info: ignored histogram in stddev aggregation (1:8)"},
		},

		"min() with only floats": {
			data: mixedFloatHistogramData,
			expr: `min(metric{type="float"})`,
		},
		"min() with only native histograms": {
			data:                    mixedFloatHistogramData,
			expr:                    `min(metric{type="histogram"})`,
			expectedInfoAnnotations: []string{"PromQL info: ignored histogram in min aggregation (1:5)"},
		},

		"max() with only floats": {
			data: mixedFloatHistogramData,
			expr: `max(metric{type="float"})`,
		},
		"max() with only native histograms": {
			data:                    mixedFloatHistogramData,
			expr:                    `max(metric{type="histogram"})`,
			expectedInfoAnnotations: []string{"PromQL info: ignored histogram in max aggregation (1:5)"},
		},

		"avg() with float and native histogram at same step": {
			data:                       mixedFloatHistogramData,
			expr:                       "avg by (series) (metric)",
			expectedWarningAnnotations: []string{`PromQL warning: encountered a mix of histograms and floats for aggregation (1:18)`},
		},
		"avg() with floats and native histograms for different output series at the same step": {
			data: mixedFloatHistogramData,
			expr: "avg by (type) (metric)",
		},
		"avg() with only floats": {
			data: mixedFloatHistogramData,
			expr: `avg(metric{type="float"})`,
		},
		"avg() with only native histograms": {
			data: mixedFloatHistogramData,
			expr: `avg(metric{type="histogram"})`,
		},

		"sum() over native histograms with both exponential and custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `sum(metric{series=~"exponential-buckets|custom-buckets-1"})`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:5)`,
			},
		},
		"sum() over native histograms with mismatched custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `sum(metric{series=~"custom-buckets-(1|2)"})`,
			expectedInfoAnnotations: []string{
				`PromQL info: mismatched custom buckets were reconciled during aggregation (1:5)`,
			},
		},

		"sum_over_time() over series with both floats and histograms": {
			data:                       `some_metric 10 {{schema:0 sum:1 count:1 buckets:[1]}}`,
			expr:                       `sum_over_time(some_metric[1m1s])`,
			expectedWarningAnnotations: []string{`PromQL warning: encountered a mix of histograms and floats for metric name "some_metric" (1:15)`},
		},
		"sum_over_time() over native histograms with both exponential and custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `sum_over_time(metric{series="mixed-exponential-custom-buckets"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:15)`,
			},
		},
		"sum_over_time() over native histograms with mismatched custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `sum_over_time(metric{series="mismatched-custom-buckets"}[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: mismatched custom buckets were reconciled during aggregation (1:15)`,
			},
		},

		"avg_over_time() over series with both floats and histograms": {
			data:                       `some_metric 10 {{schema:0 sum:1 count:1 buckets:[1]}}`,
			expr:                       `avg_over_time(some_metric[1m1s])`,
			expectedWarningAnnotations: []string{`PromQL warning: encountered a mix of histograms and floats for metric name "some_metric" (1:15)`},
		},
		"avg_over_time() over native histograms with both exponential and custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `avg_over_time(metric{series="mixed-exponential-custom-buckets"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:15)`,
			},
		},
		"avg_over_time() over native histograms with mismatched custom buckets": {
			data: nativeHistogramsWithCustomBucketsData,
			expr: `avg_over_time(metric{series="mismatched-custom-buckets"}[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: mismatched custom buckets were reconciled during aggregation (1:15)`,
			},
		},

		"topk() with only floats": {
			data: mixedFloatHistogramData,
			expr: `topk(1, metric{type="float"})`,
		},
		"topk() with only histograms()": {
			data: mixedFloatHistogramData,
			expr: `topk(1, metric{type="histogram"})`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histogram in topk aggregation (1:1)`,
			},
		},
		"topk() with both floats and histograms()": {
			data: mixedFloatHistogramData,
			expr: `topk(1, metric)`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histogram in topk aggregation (1:1)`,
			},
		},

		"bottomk() with only floats": {
			data: mixedFloatHistogramData,
			expr: `bottomk(1, metric{type="float"})`,
		},
		"bottomk() with only histograms()": {
			data: mixedFloatHistogramData,
			expr: `bottomk(1, metric{type="histogram"})`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histogram in bottomk aggregation (1:1)`,
			},
		},
		"bottomk() with both floats and histograms()": {
			data: mixedFloatHistogramData,
			expr: `bottomk(1, metric)`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histogram in bottomk aggregation (1:1)`,
			},
		},

		"quantile_over_time() with negative quantile": {
			data: `metric 0 1 2 3`,
			expr: `quantile_over_time(-1, metric[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: quantile value should be between 0 and 1, got -1 (1:20)`,
			},
		},
		"quantile_over_time() with 0 quantile": {
			data: `some_metric 0 1 2 3`,
			expr: `quantile_over_time(0, some_metric[1m1s])`,
		},
		"quantile_over_time() with quantile between 0 and 1": {
			data: `some_metric 0 1 2 3`,
			expr: `quantile_over_time(0.5, some_metric[1m1s])`,
		},
		"quantile_over_time() with 1 quantile": {
			data: `some_metric 0 1 2 3`,
			expr: `quantile_over_time(1, some_metric[1m1s])`,
		},
		"quantile_over_time() with quantile greater than 1": {
			data: `some_metric 0 1 2 3`,
			expr: `quantile_over_time(1.2, some_metric[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: quantile value should be between 0 and 1, got 1.2 (1:20)`,
			},
		},
		"quantile_over_time() over series with only floats": {
			data: `some_metric 1 2`,
			expr: `quantile_over_time(0.2, some_metric[1m1s])`,
		},
		"quantile_over_time() over series with only histograms": {
			data: `some_metric {{count:1}} {{count:2}}`,
			expr: `quantile_over_time(0.2, some_metric[1m1s])`,
		},
		"quantile_over_time() over series with both floats and histograms": {
			data: `some_metric 1 {{count:2}}`,
			expr: `quantile_over_time(0.2, some_metric[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histograms in a range containing both floats and histograms for metric name "some_metric" (1:20)`,
			},
		},

		"multiple annotations from different operators": {
			data: `
				mixed_metric_count       10 {{schema:0 sum:1 count:1 buckets:[1]}}
				other_mixed_metric_count 10 {{schema:0 sum:1 count:1 buckets:[1]}}
				float_metric             10 20
				other_float_metric       10 20
			`,
			expr: "rate(mixed_metric_count[1m1s]) + rate(other_mixed_metric_count[1m1s]) + rate(float_metric[1m1s]) + rate(other_float_metric[1m1s])",
			expectedWarningAnnotations: []string{
				`PromQL warning: encountered a mix of histograms and floats for metric name "mixed_metric_count" (1:6)`,
				`PromQL warning: encountered a mix of histograms and floats for metric name "other_mixed_metric_count" (1:39)`,
			},
			expectedInfoAnnotations: []string{
				`PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "float_metric" (1:78)`,
				`PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "other_float_metric" (1:105)`,
			},
		},

		"quantile with mixed histograms": {
			data: mixedFloatHistogramData,
			expr: "quantile(0.9, metric)",
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histogram in quantile aggregation (1:15)`,
			},
		},
		"quantile with invalid param": {
			data: floatData,
			expr: "quantile(1.5, metric)",
			expectedWarningAnnotations: []string{
				`PromQL warning: quantile value should be between 0 and 1, got 1.5 (1:10)`,
			},
		},
		"double_exponential_smoothing() with float and native histogram at same step": {
			data:                    `some_metric 10 {{schema:0 sum:1 count:1 buckets:[1]}}`,
			expr:                    "double_exponential_smoothing(some_metric[1m1s], 0.5, 0.5)",
			expectedInfoAnnotations: []string{`PromQL info: ignored histograms in a range containing both floats and histograms for metric name "some_metric" (1:30)`},
		},
		"double_exponential_smoothing() with only native histogram at same step will result with no annotations": {
			data:                       `some_histo_metric {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:1 count:1 buckets:[1]}}`,
			expr:                       "double_exponential_smoothing(some_histo_metric[1m1s], 0.5, 0.5)",
			expectedInfoAnnotations:    []string{},
			expectedWarningAnnotations: []string{},
		},
	}

	for _, f := range []string{"min_over_time", "max_over_time", "stddev_over_time", "stdvar_over_time"} {
		testCases[fmt.Sprintf("%v() over series with only floats", f)] = annotationTestCase{
			data: `some_metric 1 2`,
			expr: fmt.Sprintf(`%v(some_metric[1m1s])`, f),
		}
		testCases[fmt.Sprintf("%v() over series with only histograms", f)] = annotationTestCase{
			data: `some_metric {{count:1}} {{count:2}}`,
			expr: fmt.Sprintf(`%v(some_metric[1m1s])`, f),
		}
		testCases[fmt.Sprintf("%v() over series with both floats and histograms", f)] = annotationTestCase{
			data: `some_metric 1 {{count:2}}`,
			expr: fmt.Sprintf(`%v(some_metric[1m1s])`, f),
			expectedInfoAnnotations: []string{
				fmt.Sprintf(`PromQL info: ignored histograms in a range containing both floats and histograms for metric name "some_metric" (1:%v)`, len(f)+2),
			},
		}
	}

	runAnnotationTests(t, testCases)
}

func TestRateIncreaseAnnotations(t *testing.T) {
	mixedFloatHistogramData := `
		metric{type="float", series="1"} 0+1x3
		metric{type="float", series="2"} 1+1x3
		metric{type="histogram", series="1"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{type="histogram", series="2"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
	`

	nativeHistogramsWithCustomBucketsData := `
		metric{series="exponential-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
		metric{series="custom-buckets-1"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}}+{{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1 2 1]}}x3
		metric{series="custom-buckets-2"} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}}+{{schema:-53 sum:5 count:4 custom_values:[2 3] buckets:[1 2 1]}}x3
		metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
		metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[2 10] buckets:[1 2 1]}}
		metric{series="mismatched-custom-buckets-with-resets"} {{schema:-53 sum:10 count:1 custom_values:[5 10] buckets:[10]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}}
    `

	testCases := map[string]annotationTestCase{}
	// rate and increase use the same annotations
	for _, function := range []string{"rate", "increase"} {
		position := len(fmt.Sprintf("%s(", function)) + 1
		testCases[fmt.Sprintf("%s() over metric without counter suffix containing only floats", function)] = annotationTestCase{
			data:                    mixedFloatHistogramData,
			expr:                    fmt.Sprintf(`%s(metric{type="float"}[1m1s])`, function),
			expectedInfoAnnotations: []string{fmt.Sprintf(`PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "metric" (1:%d)`, position)},
		}

		testCases[fmt.Sprintf("%s() over metric without counter suffix containing only native histograms", function)] = annotationTestCase{
			data: mixedFloatHistogramData,
			expr: fmt.Sprintf(`%s(metric{type="histogram"}[1m1s])`, function),
		}
		testCases[fmt.Sprintf("%s() over metric ending in _total", function)] = annotationTestCase{
			data: `some_metric_total 0+1x3`,
			expr: fmt.Sprintf(`%s(some_metric_total[1m1s])`, function),
		}
		testCases[fmt.Sprintf("%s() over metric ending in _sum", function)] = annotationTestCase{
			data: `some_metric_sum 0+1x3`,
			expr: fmt.Sprintf(`%s(some_metric_sum[1m1s])`, function),
		}
		testCases[fmt.Sprintf("%s() over metric ending in _count", function)] = annotationTestCase{
			data: `some_metric_count 0+1x3`,
			expr: fmt.Sprintf(`%s(some_metric_count[1m1s])`, function),
		}
		testCases[fmt.Sprintf("%s() over metric ending in _bucket", function)] = annotationTestCase{
			data: `some_metric_bucket 0+1x3`,
			expr: fmt.Sprintf(`%s(some_metric_bucket[1m1s])`, function),
		}
		testCases[fmt.Sprintf("%s() over multiple metric names", function)] = annotationTestCase{
			data: `
				not_a_counter{env="prod", series="1"}      0+1x3
				a_total{series="2"}                        1+1x3
				a_sum{series="3"}                          2+1x3
				a_count{series="4"}                        3+1x3
				a_bucket{series="5"}                       4+1x3
				not_a_counter{env="test", series="6"}      5+1x3
				also_not_a_counter{env="test", series="7"} 6+1x3
			`,
			expr: fmt.Sprintf(`%s({__name__!=""}[1m1s])`, function),
			expectedInfoAnnotations: []string{
				fmt.Sprintf(`PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "not_a_counter" (1:%d)`, position),
				fmt.Sprintf(`PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "also_not_a_counter" (1:%d)`, position),
			},
		}
		testCases[fmt.Sprintf("%s() over series with both floats and histograms", function)] = annotationTestCase{
			data:                       `some_metric_count 10 {{schema:0 sum:1 count:1 buckets:[1]}}`,
			expr:                       fmt.Sprintf(`%s(some_metric_count[1m1s])`, function),
			expectedWarningAnnotations: []string{fmt.Sprintf(`PromQL warning: encountered a mix of histograms and floats for metric name "some_metric_count" (1:%d)`, position)},
		}
		testCases[fmt.Sprintf("%s() over series with first histogram that is not a counter", function)] = annotationTestCase{
			data:                       `some_metric {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}`,
			expr:                       fmt.Sprintf(`%s(some_metric[1m1s])`, function),
			expectedWarningAnnotations: []string{fmt.Sprintf(`PromQL warning: this native histogram metric is not a counter: "some_metric" (1:%d)`, position)},
		}
		testCases[fmt.Sprintf("%s() over series with last histogram that is not a counter", function)] = annotationTestCase{
			data:                       `some_metric {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}`,
			expr:                       fmt.Sprintf(`%s(some_metric[1m1s])`, function),
			expectedWarningAnnotations: []string{fmt.Sprintf(`PromQL warning: this native histogram metric is not a counter: "some_metric" (1:%d)`, position)},
		}
		testCases[fmt.Sprintf("%s() over series with a histogram that is not a counter that is neither the first or last in the range", function)] = annotationTestCase{
			data:                       `some_metric {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}} {{schema:0 sum:3 count:3 buckets:[3]}}`,
			expr:                       fmt.Sprintf(`%s(some_metric[2m1s] @ 2m)`, function),
			expectedWarningAnnotations: []string{fmt.Sprintf(`PromQL warning: this native histogram metric is not a counter: "some_metric" (1:%d)`, position)},
		}

		// We ignore the first sample if it's incompatible with the second, so we need to run the two test cases below
		// at a time range where we'll get at least three points in the range.
		incompatibleSchemaEvaluationTimestamp := timestamp.Time(0).Add(2 * time.Minute)

		testCases[fmt.Sprintf("%s() over native histograms with both exponential and custom buckets", function)] = annotationTestCase{
			data:                       nativeHistogramsWithCustomBucketsData,
			expr:                       fmt.Sprintf(`%s(metric{series="mixed-exponential-custom-buckets"}[2m1s])`, function),
			instantEvaluationTimestamp: &incompatibleSchemaEvaluationTimestamp,
			expectedWarningAnnotations: []string{
				fmt.Sprintf(`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:%d)`, position),
			},
		}

		testCases[fmt.Sprintf("%s() over native histograms with mismatched custom buckets", function)] = annotationTestCase{
			data:                       nativeHistogramsWithCustomBucketsData,
			expr:                       fmt.Sprintf(`%s(metric{series="mismatched-custom-buckets"}[2m1s])`, function),
			instantEvaluationTimestamp: &incompatibleSchemaEvaluationTimestamp,
			expectedInfoAnnotations: []string{
				fmt.Sprintf(`PromQL info: mismatched custom buckets were reconciled during subtraction (1:%d)`, position),
			},
			expectedWarningAnnotations: []string{},
		}

		testCases[fmt.Sprintf("%s() over native histograms with mismatched custom buckets with reset", function)] = annotationTestCase{
			// No info annotation - as the mismatched buckets samples are also detected as a reset, no reconciled annotation is returned
			data:                       nativeHistogramsWithCustomBucketsData,
			expr:                       fmt.Sprintf(`%s(metric{series="mismatched-custom-buckets-with-resets"}[2m1s])`, function),
			instantEvaluationTimestamp: &incompatibleSchemaEvaluationTimestamp,
		}

		testCases[fmt.Sprintf("%s() over metric without counter suffix with single float or histogram in range", function)] = annotationTestCase{
			data: `
				series 3 1 {{schema:3 sum:12 count:7 buckets:[2 2 3]}}
			`,
			expr:                       fmt.Sprintf("%s(series[46s])", function),
			expectedWarningAnnotations: []string{},
			expectedInfoAnnotations:    []string{},
		}
		testCases[fmt.Sprintf("%s() over one point in range", function)] = annotationTestCase{
			data: `
				series 1
			`,
			expr:                       fmt.Sprintf("%s(series[1m1s])", function),
			expectedWarningAnnotations: []string{},
			expectedInfoAnnotations:    []string{},
		}
	}
	runAnnotationTests(t, testCases)
}

func TestDeltaAnnotations(t *testing.T) {
	nativeHistogramsWithGaugeResetHints := `
		metric{series="mix-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}}
		metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
	`

	testCases := map[string]annotationTestCase{
		"delta() over series with mixed floats and native histograms": {
			data: nativeHistogramsWithGaugeResetHints,
			expr: `delta(metric{series="mix-float-nh"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: encountered a mix of histograms and floats for metric name "metric" (1:7)`,
			},
		},
		"delta() over metric with incompatible schema": {
			data: nativeHistogramsWithGaugeResetHints,
			expr: `delta(metric{series="mixed-exponential-custom-buckets"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:7)`,
			},
		},
	}

	runAnnotationTests(t, testCases)
}

func TestIrateIdeltaAnnotations(t *testing.T) {
	irateData := `
		metric{series="floats"} 1 2
		metric{series="nh"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2]}}
		metric{series="mixed-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1]}}
		metric{series="mixed-exponential-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:5 count:4 buckets:[1 2 1]}}
		metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}} {{schema:-53 sum:5 count:4 custom_values:[2 10] buckets:[1 2 1]}}
		metric{series="mismatched-custom-buckets-with-resets"} {{schema:-53 sum:10 count:1 custom_values:[5 10] buckets:[10]}} {{schema:-53 sum:1 count:1 custom_values:[2 3] buckets:[1]}}
		metric{series="nh-first-gauge"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}
		metric{series="nh-second-gauge"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
	`

	ideltaData := `
		metric{series="floats"} 1 2
		metric{series="nh"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
		metric{series="mixed-float-nh"} 10 {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}}
		metric{series="mixed-exponential-custom-buckets"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:5 count:4 buckets:[1 2 1] counter_reset_hint:gauge}}
		metric{series="mismatched-custom-buckets"} {{schema:-53 sum:1 count:1 custom_values:[5 10] buckets:[1] counter_reset_hint:gauge}} {{schema:-53 sum:1 count:1 custom_values:[5 12] buckets:[1] counter_reset_hint:gauge}}
		metric{series="nh-first-not-gauge"} {{schema:0 sum:1 count:1 buckets:[1]}} {{schema:0 sum:2 count:2 buckets:[2] counter_reset_hint:gauge}}
		metric{series="nh-second-not-gauge"} {{schema:0 sum:1 count:1 buckets:[1] counter_reset_hint:gauge}} {{schema:0 sum:2 count:2 buckets:[2]}}
	`

	testCases := map[string]annotationTestCase{
		"irate() over series with only floats": {
			data:                       irateData,
			expr:                       `irate(metric{series="floats"}[1m1s])`,
			expectedWarningAnnotations: []string{},
		},
		"irate() over series with only native histograms": {
			data:                       irateData,
			expr:                       `irate(metric{series="nh"}[1m1s])`,
			expectedWarningAnnotations: []string{},
		},
		"irate() over series with mixed floats and native histograms": {
			data: irateData,
			expr: `irate(metric{series="mixed-float-nh"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: encountered a mix of histograms and floats for metric name "metric" (1:7)`,
			},
		},
		// In the case where irate() is run over a metric with both exponential and custom buckets,
		// the change in schema counts as a reset and so we'll just return the last point with no annotation.
		"irate() over metric with incompatible schema": {
			data:                       irateData,
			expr:                       `irate(metric{series="mixed-exponential-custom-buckets"}[1m1s])`,
			expectedWarningAnnotations: []string{},
		},
		"irate() over metric with mismatched custom buckets": {
			data: irateData,
			expr: `irate(metric{series="mismatched-custom-buckets"}[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: mismatched custom buckets were reconciled during subtraction (1:7)`,
			},
		},
		// If a reset is detected for mismatched buckets, no annotations are returned
		"irate() over metric with mismatched custom buckets with reset": {
			data: irateData,
			expr: `irate(metric{series="mismatched-custom-buckets-with-resets"}[1m1s])`,
		},
		"irate() over metric with first point not being a counter native histogram": {
			data: irateData,
			expr: `irate(metric{series="nh-first-gauge"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: this native histogram metric is not a counter: "metric" (1:7)`,
			},
		},
		"irate() over metric with second point not being a counter native histogram": {
			data: irateData,
			expr: `irate(metric{series="nh-second-gauge"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: this native histogram metric is not a counter: "metric" (1:7)`,
			},
		},

		"idelta() over series with only floats": {
			data:                       ideltaData,
			expr:                       `idelta(metric{series="floats"}[1m1s])`,
			expectedWarningAnnotations: []string{},
		},
		"idelta() over series with only native histograms": {
			data:                       ideltaData,
			expr:                       `idelta(metric{series="nh"}[1m1s])`,
			expectedWarningAnnotations: []string{},
		},
		"idelta() over series with mixed floats and native histograms": {
			data: ideltaData,
			expr: `idelta(metric{series="mixed-float-nh"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: encountered a mix of histograms and floats for metric name "metric" (1:8)`,
			},
		},
		"idelta() over metric with incompatible schema": {
			data: ideltaData,
			expr: `idelta(metric{series="mixed-exponential-custom-buckets"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name "metric" (1:8)`,
			},
		},
		"idelta() over metric with mismatched custom buckets": {
			data: ideltaData,
			expr: `idelta(metric{series="mismatched-custom-buckets"}[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: mismatched custom buckets were reconciled during subtraction (1:8)`,
			},
		},
		"idelta() over metric with first point not being a gauge native histogram": {
			data: ideltaData,
			expr: `idelta(metric{series="nh-first-not-gauge"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: this native histogram metric is not a gauge: "metric" (1:8)`,
			},
		},
		"idelta() over metric with second point not being a gauge native histogram": {
			data: ideltaData,
			expr: `idelta(metric{series="nh-second-not-gauge"}[1m1s])`,
			expectedWarningAnnotations: []string{
				`PromQL warning: this native histogram metric is not a gauge: "metric" (1:8)`,
			},
		},
	}

	runAnnotationTests(t, testCases)
}

func TestDerivPredictLinearAnnotations(t *testing.T) {
	data := `
		only_floats 0 1
		only_histograms {{count:0}} {{count:0}}
		mixed 0 {{count:0}}
    `

	testCases := map[string]annotationTestCase{
		"deriv() over series with only floats": {
			data: data,
			expr: `deriv(only_floats[1m1s])`,
			// Expect no annotations.
		},
		"deriv() over series with only histograms": {
			data: data,
			expr: `deriv(only_histograms[1m1s])`,
			// Expect no annotations.
		},
		"deriv() over series with both floats and histograms": {
			data: data,
			expr: `deriv(mixed[1m1s])`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histograms in a range containing both floats and histograms for metric name "mixed" (1:7)`,
			},
		},

		"predict_linear() over series with only floats": {
			data: data,
			expr: `predict_linear(only_floats[1m1s], 5)`,
			// Expect no annotations.
		},
		"predict_linear() over series with only histograms": {
			data: data,
			expr: `predict_linear(only_histograms[1m1s], 5)`,
			// Expect no annotations.
		},
		"predict_linear() over series with both floats and histograms": {
			data: data,
			expr: `predict_linear(mixed[1m1s], 5)`,
			expectedInfoAnnotations: []string{
				`PromQL info: ignored histograms in a range containing both floats and histograms for metric name "mixed" (1:16)`,
			},
		},
	}

	runAnnotationTests(t, testCases)
}

func TestBinaryOperationAnnotations(t *testing.T) {
	mixedFloatHistogramData := `
	metric{type="float", series="1"} 0+1x3
	metric{type="float", series="2"} 1+1x3
	metric{type="histogram", series="1"} {{schema:0 sum:0 count:0}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
	metric{type="histogram", series="2"} {{schema:0 sum:1 count:1 buckets:[1]}}+{{schema:0 sum:5 count:4 buckets:[1 2 1]}}x3
	metric{type="histogram-custom-buckets", series="1"} {{schema:-53 sum:0 count:0 custom_values:[5 10]}}+{{schema:-53 sum:5 count:4 buckets:[1 2 1] custom_values:[5 10]}}x3
	metric{type="histogram-custom-buckets", series="2"} {{schema:-53 sum:1 count:1 buckets:[1] custom_values:[5 10]}}+{{schema:-53 sum:5 count:4 buckets:[1 2 1] custom_values:[5 10]}}x3
	metric{type="histogram-custom-buckets-other-layout", series="1"} {{schema:-53 sum:0 count:0 custom_values:[5 12]}}+{{schema:-53 sum:5 count:4 buckets:[1 2 1] custom_values:[5 12]}}x3
	metric{type="histogram-custom-buckets-other-layout", series="2"} {{schema:-53 sum:1 count:1 buckets:[1] custom_values:[5 12]}}+{{schema:-53 sum:5 count:4 buckets:[1 2 1] custom_values:[5 12]}}x3
`

	testCases := map[string]annotationTestCase{}
	binaryOperations := map[string]struct {
		floatHistogramSupported              bool
		histogramFloatSupported              bool
		histogramHistogramSupported          bool
		supportsBool                         bool
		emitsWarningOnIncompatibleHistograms bool
		emitsInfoOnMismatchedCustomBuckets   bool
	}{
		"+": {
			floatHistogramSupported:              false,
			histogramFloatSupported:              false,
			histogramHistogramSupported:          true,
			emitsWarningOnIncompatibleHistograms: true,
			emitsInfoOnMismatchedCustomBuckets:   true,
		},
		"-": {
			floatHistogramSupported:              false,
			histogramFloatSupported:              false,
			histogramHistogramSupported:          true,
			emitsWarningOnIncompatibleHistograms: true,
			emitsInfoOnMismatchedCustomBuckets:   true,
		},
		"*": {
			floatHistogramSupported:     true,
			histogramFloatSupported:     true,
			histogramHistogramSupported: false,
		},
		"/": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     true,
			histogramHistogramSupported: false,
		},
		"^": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
		},
		"%": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
		},
		"atan2": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
		},
		"==": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: true,
			supportsBool:                true,
		},
		"!=": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: true,
			supportsBool:                true,
		},
		">": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
			supportsBool:                true,
		},
		"<": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
			supportsBool:                true,
		},
		">=": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
			supportsBool:                true,
		},
		"<=": {
			floatHistogramSupported:     false,
			histogramFloatSupported:     false,
			histogramHistogramSupported: false,
			supportsBool:                true,
		},
	}

	addIncompatibleTypesTestCase := func(op string, name string, expr string, left string, right string, supported bool) {
		testCase := annotationTestCase{
			data: mixedFloatHistogramData,
			expr: expr,
		}

		if !supported {
			testCase.expectedInfoAnnotations = []string{fmt.Sprintf(`PromQL info: incompatible sample types encountered for binary operator "%v": %v %v %v (1:1)`, op, left, op, right)}
		}

		testCases[name] = testCase
	}

	addIncompatibleLayoutWarningTestCase := func(op string, name string, expr string) {
		testCases[name] = annotationTestCase{
			data:                       mixedFloatHistogramData,
			expr:                       expr,
			expectedWarningAnnotations: []string{fmt.Sprintf(`PromQL warning: incompatible bucket layout encountered for binary operator %v (1:1)`, op)},
		}
	}

	addMismatchedCustomBucketsInfoTestCase := func(op string, name string, expr string) {
		opName := op

		switch op {
		case "+":
			opName = "addition"
		case "-":
			opName = "subtraction"
		}

		testCases[name] = annotationTestCase{
			data:                    mixedFloatHistogramData,
			expr:                    expr,
			expectedInfoAnnotations: []string{fmt.Sprintf(`PromQL info: mismatched custom buckets were reconciled during %v (1:1)`, opName)},
		}
	}

	cardinalities := map[string]string{
		"one-to-one":  "",
		"many-to-one": "group_left",
		"one-to-many": "group_right",
	}

	for op, binop := range binaryOperations {
		expressions := []string{op}

		if binop.supportsBool {
			expressions = append(expressions, op+" bool")
		}

		for _, expr := range expressions {
			addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between a scalar on the left side and a histogram on the right", expr), fmt.Sprintf(`2 %v metric{type="histogram"}`, expr), "float", "histogram", binop.floatHistogramSupported)
			addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between a histogram on the left side and a scalar on the right", expr), fmt.Sprintf(`metric{type="histogram"} %v 2`, expr), "histogram", "float", binop.histogramFloatSupported)

			for cardinalityName, cardinalityModifier := range cardinalities {
				addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between two floats with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="float"} %v ignoring(type) %v metric{type="float"}`, expr, cardinalityModifier), "float", "float", true)
				addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between a float on the left side and a histogram on the right with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="float"} %v ignoring(type) %v metric{type="histogram"}`, expr, cardinalityModifier), "float", "histogram", binop.floatHistogramSupported)
				addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between a histogram on the left side and a float on the right with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="histogram"} %v ignoring(type) %v metric{type="float"}`, expr, cardinalityModifier), "histogram", "float", binop.histogramFloatSupported)
				addIncompatibleTypesTestCase(op, fmt.Sprintf("binary %v between two histograms with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="histogram"} %v ignoring(type) %v metric{type="histogram"}`, expr, cardinalityModifier), "histogram", "histogram", binop.histogramHistogramSupported)

				if binop.histogramHistogramSupported {
					if binop.emitsWarningOnIncompatibleHistograms {
						addIncompatibleLayoutWarningTestCase(op, fmt.Sprintf("binary %v between histograms with exponential and custom buckets with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="histogram"} %v ignoring(type) %v metric{type="histogram-custom-buckets"}`, expr, cardinalityModifier))
					}
					if binop.emitsInfoOnMismatchedCustomBuckets {
						addMismatchedCustomBucketsInfoTestCase(op, fmt.Sprintf("binary %v between histograms with incompatible custom bucket schemas with %v matching", expr, cardinalityName), fmt.Sprintf(`metric{type="histogram-custom-buckets"} %v ignoring(type) %v metric{type="histogram-custom-buckets-other-layout"}`, expr, cardinalityModifier))
					}
				}
			}
		}
	}

	runAnnotationTests(t, testCases)
}

func TestHistogramAnnotations(t *testing.T) {
	mixedClassicHistograms := `
		series{host="a", le="0.1"}  2
		series{host="a", le="1"}    1
		series{host="a", le="10"}   5
		series{host="a", le="100"}  4
		series{host="a", le="1000"} 9
		series{host="a", le="+Inf"} 8
		series{host="a"}            {{schema:0 sum:5 count:4 buckets:[9 2 1]}}
		series{host="b"}            1
		series{host="c", le="abc"}  1
		series{host="d", le="0.1"}  2
		series{host="d", le="1"}    1
		series{host="d", le="10"}   5
		series{host="d", le="100"}  4
		series{host="d", le="1000"} 9
		series{host="d", le="+Inf"} 8
	`

	testCases := map[string]annotationTestCase{
		"bad bucket label warning": {
			data:                       mixedClassicHistograms,
			expr:                       `histogram_quantile(0.5, series{host="c"})`,
			expectedWarningAnnotations: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "abc" (1:25)`},
			expectedWarningAnnotationsDelayedNameRemovalEnabled: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "abc" for metric name "series" (1:25)`},
		},
		"invalid quantile warning": {
			data:                       mixedClassicHistograms,
			expr:                       `histogram_quantile(2, series{host="d"})`,
			expectedWarningAnnotations: []string{`PromQL warning: quantile value should be between 0 and 1, got 2 (1:20)`},
		},
		"mixed classic and native histogram warning": {
			data:                       mixedClassicHistograms,
			expr:                       `histogram_quantile(0.5, series{host="a"})`,
			expectedWarningAnnotations: []string{`PromQL warning: vector contains a mix of classic and native histograms (1:25)`},
			expectedWarningAnnotationsDelayedNameRemovalEnabled: []string{`PromQL warning: vector contains a mix of classic and native histograms for metric name "series" (1:25)`},
		},
		"forced monotonicity info": {
			data:                    mixedClassicHistograms,
			expr:                    `histogram_quantile(0.5, series{host="d"})`,
			expectedInfoAnnotations: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) (1:25)`},
			expectedInfoAnnotationsDelayedNameRemovalEnabled:                []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series" (1:25)`},
			expectedInfoAnnotationsPrometheus:                               []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets 1 to +Inf, with a max diff of 1, over 1 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:01:00Z (1:25)`},
			expectedInfoAnnotationsPrometheusRange:                          []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets 1 to +Inf, with a max diff of 1, over 3 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:03:00Z (1:25)`},
			expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheus:      []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series", from buckets 1 to +Inf, with a max diff of 1, over 1 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:01:00Z (1:25)`},
			expectedInfoAnnotationsDelayedNameRemovalEnabledPrometheusRange: []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series", from buckets 1 to +Inf, with a max diff of 1, over 3 samples from 1970-01-01T00:01:00Z to 1970-01-01T00:03:00Z (1:25)`},
			skipComparingAnnotationsWithPrometheus:                          true,
		},
		"both mixed classic+native histogram and invalid quantile warnings": {
			data: mixedClassicHistograms,
			expr: `histogram_quantile(9, series{host="a"})`,
			expectedWarningAnnotations: []string{
				`PromQL warning: vector contains a mix of classic and native histograms (1:23)`,
				`PromQL warning: quantile value should be between 0 and 1, got 9 (1:20)`,
			},
			expectedWarningAnnotationsDelayedNameRemovalEnabled: []string{
				`PromQL warning: vector contains a mix of classic and native histograms for metric name "series" (1:23)`,
				`PromQL warning: quantile value should be between 0 and 1, got 9 (1:20)`,
			},
		},
		"forced monotonicity info is not emitted when quantile is invalid": {
			data:                       mixedClassicHistograms,
			expr:                       `histogram_quantile(2, series{host="d"})`,
			expectedWarningAnnotations: []string{`PromQL warning: quantile value should be between 0 and 1, got 2 (1:20)`},
		},
		"no le label on selected series": {
			data: `
				series  2
			`,
			expr:                       `histogram_quantile(0.5, series{})`,
			expectedWarningAnnotations: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "" (1:25)`},
			expectedWarningAnnotationsDelayedNameRemovalEnabled: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "" for metric name "series" (1:25)`},
		},
		"extra entry in series without le label": {
			data: `
				series{le="+Inf"} 1
				series  2
			`,
			expr:                       `histogram_quantile(0.5, series{})`,
			expectedWarningAnnotations: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "" (1:25)`},
			expectedWarningAnnotationsDelayedNameRemovalEnabled: []string{`PromQL warning: bucket label "le" is missing or has a malformed value of "" for metric name "series" (1:25)`},
		},
	}

	runAnnotationTests(t, testCases)
}

// TestQuery_ExecFailsOnInvalidHistogramBucketLayout checks that a query fails with an error, rather than crashing the
// process, when it has to reduce the resolution of a native histogram with an invalid bucket layout.
// This mirrors Prometheus' TestInvalidHistogramBucketLayoutFailsQuery. The histograms are served by a mock querier,
// because the TSDB rejects invalid histograms when they are appended.
func TestQuery_ExecFailsOnInvalidHistogramBucketLayout(t *testing.T) {
	// The second span has a negative offset. Its schema is higher than valid's, so combining the two reduces its resolution.
	invalid := &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType,
		Schema:           1,
		Count:            5,
		Sum:              10,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 1}, {Offset: -2, Length: 1}},
		PositiveBuckets:  []float64{2, 3},
	}
	valid := &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType,
		Schema:           0,
		Count:            5,
		Sum:              10,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []float64{2, 3},
	}

	// Counter versions of the same histograms. rate() discards the first sample if there is a counter reset between
	// the first two, so the invalid sample comes after two valid ones.
	invalidCounter := invalid.Copy()
	invalidCounter.CounterResetHint = histogram.UnknownCounterReset
	validCounter := valid.Copy()
	validCounter.CounterResetHint = histogram.UnknownCounterReset

	testSeries := map[string][]test.Sample{
		"invalid_higher_schema": {{TS: 60000, FloatHist: invalid}},
		"valid_lower_schema":    {{TS: 60000, FloatHist: valid}},
		// The schema increases, so functions over both samples reduce the invalid one.
		"schema_increase":         {{TS: 0, FloatHist: valid}, {TS: 60000, FloatHist: invalid}},
		"counter_schema_increase": {{TS: 0, FloatHist: validCounter}, {TS: 30000, FloatHist: validCounter}, {TS: 60000, FloatHist: invalidCounter}},
		// The schema decreases, so the invalid histogram that is reduced is the one that is subtracted, not the one
		// that is subtracted from.
		"schema_decrease": {{TS: 30000, FloatHist: invalid}, {TS: 60000, FloatHist: valid}},
	}

	queryable := &storage.MockQueryable{MockQuerier: &storage.MockQuerier{
		SelectMockFunction: func(_ bool, _ *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
			var selected []storage.Series
		nextSeries:
			for name, samples := range testSeries {
				lset := labels.FromStrings(model.MetricNameLabel, name)
				for _, m := range matchers {
					if !m.Matches(lset.Get(m.Name)) {
						continue nextSeries
					}
				}

				// The list series iterator returns histograms without copying them, and the engine may modify them.
				copied := make([]chunks.Sample, 0, len(samples))
				for _, s := range samples {
					copied = append(copied, s.Copy())
				}
				selected = append(selected, storage.NewListSeries(lset, copied))
			}
			return series.NewConcreteSeriesSetFromUnsortedSeries(selected)
		},
	}}

	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	for _, expr := range []string{
		"invalid_higher_schema + valid_lower_schema",
		"valid_lower_schema + invalid_higher_schema",
		"invalid_higher_schema - valid_lower_schema",
		"valid_lower_schema - invalid_higher_schema",
		"rate(counter_schema_increase[2m])",
		"increase(counter_schema_increase[2m])",
		"delta(schema_increase[2m])",
		"idelta(schema_increase[2m])",
		"delta(schema_decrease[2m])",
		"idelta(schema_decrease[2m])",
		// irate() is not included, because it detects a counter reset with this data and returns the later sample
		// without a subtraction.
		"rate(counter_schema_increase[2m] anchored)",
		"increase(counter_schema_increase[2m] anchored)",
		"delta(schema_increase[30s] anchored)",
		// Smoothed selectors interpolate between the two samples at 30s.
		"schema_increase offset 30s smoothed",
		"delta(schema_increase[30s] smoothed)",
		"delta(schema_increase[30s] offset 30s smoothed)",
	} {
		t.Run(expr, func(t *testing.T) {
			q, err := engine.NewInstantQuery(t.Context(), queryable, nil, expr, timestamp.Time(60000))
			require.NoError(t, err)
			defer q.Close()

			res := q.Exec(t.Context())
			require.ErrorIs(t, res.Err, histogram.ErrHistogramSpanNegativeOffset)
		})
	}
}

func TestQueryStats(t *testing.T) {
	opts := NewTestEngineOpts()
	opts.CommonOpts.EnablePerStepStats = true

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	prometheusEngine := promql.NewEngine(opts.CommonOpts)

	start := timestamp.Time(0)
	end := start.Add(10 * time.Minute)

	storage := promqltest.LoadedStorage(t, `
		load 1m
			dense_series  0 1 2 3 4 5 6 7 8 9 10
			start_series  0 1 _ _ _ _ _ _ _ _ _
			end_series    _ _ _ _ _ 5 6 7 8 9 10
			sparse_series 0 _ _ _ _ _ _ 7 _ _ _
			stale_series  0 1 2 3 4 5 stale 7 8 9 10
			nan_series    NaN NaN NaN NaN NaN NaN NaN NaN NaN NaN NaN
			native_histogram_series {{schema:0 sum:2 count:4 buckets:[1 2 1]}} {{sum:2 count:4 buckets:[1 2 1]}}
			classic_histogram_series{le="0.1"}   0+1x10
			classic_histogram_series{le="1"}     0+5x10
			classic_histogram_series{le="10"}    0+8x10
			classic_histogram_series{le="100"}   0+12x10
			classic_histogram_series{le="1000"}  0+21x10
			classic_histogram_series{le="+Inf"}  0+21x10
	`)

	runQueryAndGetSamplesStats := func(t *testing.T, engine promql.QueryEngine, expr string, isInstantQuery bool) *promstats.QuerySamples {
		var q promql.Query
		var err error
		opts := promql.NewPrometheusQueryOpts(true, 0, nil)
		if isInstantQuery {
			q, err = engine.NewInstantQuery(context.Background(), storage, opts, expr, end)
		} else {
			q, err = engine.NewRangeQuery(context.Background(), storage, opts, expr, start, end, time.Minute)
		}

		require.NoError(t, err)
		t.Cleanup(q.Close)

		res := q.Exec(context.Background())
		require.NoError(t, res.Err)

		return q.Stats().Samples
	}

	testCases := map[string]struct {
		expr                        string
		isInstantQuery              bool
		skipCompareWithPrometheus   string
		expectedTotalSamples        int64
		expectedTotalSamplesPerStep promstats.TotalSamplesPerStep
		expectedSamplesRead         int64
		expectedSamplesReadPerStep  promstats.TotalSamplesPerStep
	}{
		"instant vector selector with point at every time step": {
			expr:                 `dense_series{}`,
			expectedTotalSamples: 11,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector selector with points only in start of time range": {
			expr:                 `start_series{}`,
			expectedTotalSamples: 2 + 4, // 2 for original points, plus 4 for lookback to last point.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"instant vector selector with points only at end of time range": {
			expr:                 `end_series{}`,
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector selector with sparse points": {
			expr:                 `sparse_series{}`,
			expectedTotalSamples: 5 + 4, // 5 for first point at T=0, and 4 for second point at T=7
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 0, 360000: 0, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 9,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 0, 360000: 0, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector selector with stale marker": {
			expr:                 `stale_series{}`,
			expectedTotalSamples: 10, // Instant vector selectors ignore stale markers.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 0, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 10,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 0, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector selector with @ modifier": {
			expr:                 `dense_series{} @ 0`,
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			isInstantQuery: true,
		},
		"instant vector with offset modifier": {
			expr:                 `dense_series{} offset 2m`,
			expectedTotalSamples: 9,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 9,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector with offset modifier before start of the series": {
			expr:                 `dense_series{} offset 1w`,
			expectedTotalSamples: 0,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 0,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},

		"raw range vector selector with single point": {
			expr:                 `dense_series[45s]`,
			isInstantQuery:       true,
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
		},
		"raw range vector selector with multiple points": {
			expr:                 `dense_series[3m45s]`,
			isInstantQuery:       true,
			expectedTotalSamples: 4,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 4,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 4,
			},
		},
		"range vector selector with point at every time step": {
			expr:                 `sum_over_time(dense_series{}[30s])`,
			expectedTotalSamples: 11,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"range vector selector with 2 points at every time step": {
			expr:                 `sum_over_time(dense_series{}[1m30s])`,
			expectedTotalSamples: 21,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 11, // Only 1 new sample per step due to overlapping windows.
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"range vector selector with points only in start of time range": {
			expr:                 `sum_over_time(start_series{}[30s])`,
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"range vector selector with points only at end of time range": {
			expr:                 `sum_over_time(end_series{}[30s])`,
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 0, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"range vector selector with sparse points": {
			expr:                 `sum_over_time(sparse_series{}[30s])`,
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 1, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 1, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"range vector selector where range overlaps previous step's range": {
			expr:                 `sum_over_time(dense_series{}[1m30s])`,
			expectedTotalSamples: 21, // Each step except the first selects two points.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 11, // Only 1 new sample per step due to overlapping windows.
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"range vector selector with stale marker": {
			expr:                 `count_over_time(stale_series{}[1m30s])`,
			expectedTotalSamples: 19, // Each step except the first selects two points. Range vector selectors ignore stale markers.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 1, 420000: 1, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 10, // Only new samples per step; T=6m has stale marker which is not read.
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 0, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"expression with multiple selectors": {
			expr:                 `dense_series{} + end_series{}`,
			expectedTotalSamples: 11 + 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 17,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
		},
		"instant vector selector with NaNs": {
			expr:                 `nan_series{}`,
			expectedTotalSamples: 11,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"range vector selector with NaNs": {
			expr:                 `sum_over_time(nan_series{}[1m])`,
			expectedTotalSamples: 11,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"instant vector selector with native histograms": {
			expr:                 `native_histogram_series{}`,
			expectedTotalSamples: 78,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 13, 60000: 13, 120000: 13, 180000: 13, 240000: 13, 300000: 13, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 78,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 13, 60000: 13, 120000: 13, 180000: 13, 240000: 13, 300000: 13, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"range vector selector with native histograms": {
			expr:                 `sum_over_time(native_histogram_series{}[1m])`,
			expectedTotalSamples: 26,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 13, 60000: 13, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
			expectedSamplesRead: 26,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 13, 60000: 13, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"range vector selector with @ modifier": {
			expr:                 `sum_over_time(dense_series{}[2m] @ 300)`,
			expectedTotalSamples: 22, // each step selects 2 points at T=300 over query range
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 2, // Step-invariant expression is only evaluated once.
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"subquery": {
			expr:                 `dense_series{}[5m:1m]`,
			expectedTotalSamples: 5,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 5,
			},
			expectedSamplesRead: 5,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 5,
			},
			isInstantQuery: true,
		},
		"aggregation over subquery": {
			expr:                 `max_over_time(dense_series{}[5m:1m])`,
			expectedTotalSamples: 5,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 5,
			},

			expectedSamplesRead: 5,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 5,
			},
			isInstantQuery: true,
		},
		"aggregation over subquery - range query": {
			expr:                 `max_over_time(dense_series[5m:1m])`,
			expectedTotalSamples: 45,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 2, 120000: 3, 180000: 4, 240000: 5, 300000: 5, 360000: 5, 420000: 5, 480000: 5, 540000: 5, 600000: 5,
			},

			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"subquery range equals subquery interval": {
			expr:                 `dense_series[1m:1m]`,
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			isInstantQuery: true,
		},
		"subquery range equals subquery interval - range query": {
			expr:                 `max_over_time(dense_series{}[1m:1m])`,
			expectedTotalSamples: 11,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},

			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"subquery resolution greater than subquery interval": {
			expr:                 `dense_series{}[1m:5m]`,
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 1,
			},
			isInstantQuery: true,
		},
		"subquery resolution greater than subquery interval - range query": {
			expr:                 `max_over_time(dense_series{}[1m:5m])`,
			expectedTotalSamples: 3,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 1,
			},

			expectedSamplesRead: 3,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 1, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 1,
			},
			isInstantQuery: false,
		},
		"subquery not aligned with parent query": {
			expr:                 `dense_series{}[5m:44s]`,
			expectedTotalSamples: 7,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 7,
			},
			expectedSamplesRead: 7,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 7,
			},
			isInstantQuery: true,
		},
		"subquery not aligned with parent query - range query": {
			expr:                 `max_over_time(dense_series{}[5m:44s])`,
			expectedTotalSamples: 57,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 2, 120000: 3, 180000: 5, 240000: 6, 300000: 6, 360000: 7, 420000: 7, 480000: 6, 540000: 7, 600000: 7,
			},

			expectedSamplesRead: 14,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 2, 240000: 1, 300000: 1, 360000: 2, 420000: 1, 480000: 1, 540000: 2, 600000: 1,
			},
		},
		"classic histogram quantile": {
			expr:                 `histogram_quantile(0.9, rate(classic_histogram_series[5m]))`,
			expectedTotalSamples: 30,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 30,
			},
			expectedSamplesRead: 30,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 30,
			},
			isInstantQuery: true,
		},
		"classic histogram quantile – range query": {
			expr:                 `histogram_quantile(0.9, rate(classic_histogram_series[5m]))`,
			expectedTotalSamples: 270,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 12, 120000: 18, 180000: 24, 240000: 30, 300000: 30, 360000: 30, 420000: 30, 480000: 30, 540000: 30, 600000: 30,
			},
			expectedSamplesRead: 66,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 6, 120000: 6, 180000: 6, 240000: 6, 300000: 6, 360000: 6, 420000: 6, 480000: 6, 540000: 6, 600000: 6,
			},
		},
		"classic histogram fraction": {
			expr:                 `histogram_fraction(10, 100, rate(classic_histogram_series[5m]))`,
			expectedTotalSamples: 30,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 30,
			},
			expectedSamplesRead: 30,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 30,
			},
			isInstantQuery: true,
		},
		"classic histogram fraction – range query": {
			expr:                 `histogram_fraction(10, 100, rate(classic_histogram_series[5m]))`,
			expectedTotalSamples: 270,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 12, 120000: 18, 180000: 24, 240000: 30, 300000: 30, 360000: 30, 420000: 30, 480000: 30, 540000: 30, 600000: 30,
			},
			expectedSamplesRead: 66,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 6, 120000: 6, 180000: 6, 240000: 6, 300000: 6, 360000: 6, 420000: 6, 480000: 6, 540000: 6, 600000: 6,
			},
		},
		"common subexpression elimination of instant vector": {
			expr:                 `sum(dense_series) + sum(dense_series)`,
			isInstantQuery:       true,
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 2,
			},
			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 2,
			},
		},
		"common subexpression elimination of range vector": {
			expr:                 `sum_over_time(dense_series[5m]) + avg_over_time(dense_series[5m])`,
			isInstantQuery:       true,
			expectedTotalSamples: 10,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},
			expectedSamplesRead: 10,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},
		},
		"common subexpression elimination inside subquery, instant query": {
			expr:                 `sum_over_time((sum(dense_series))[5m:1m]) + sum_over_time((count(dense_series))[5m:1m])`,
			isInstantQuery:       true,
			expectedTotalSamples: 10,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},

			expectedSamplesRead: 10,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},
		},
		"common subexpression elimination inside subquery, range query": {
			expr:                 `sum_over_time((sum(dense_series))[5m:1m]) + sum_over_time((count(dense_series))[5m:1m])`,
			expectedTotalSamples: 90,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 4, 120000: 6, 180000: 8, 240000: 10, 300000: 10, 360000: 10, 420000: 10, 480000: 10, 540000: 10, 600000: 10,
			},

			expectedSamplesRead: 22,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
		},
		// Three tests below cover PQE bug: sample counting is incorrect when subqueries with range vector selectors are wrapped in functions.
		// In MQE it's fixed, so that's why cases have a skipCompareWithPrometheus set.
		// See this for details: https://github.com/prometheus/prometheus/issues/16638
		"subquery with range vector selector": {
			expr:                 `rate(dense_series[1m30s])[5m:1m]`,
			expectedTotalSamples: 10,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 6,
			},
			isInstantQuery: true,
		},
		"aggregation over subquery with range vector selector": {
			expr:                 `max_over_time(rate(dense_series[1m30s])[5m:1m])`,
			expectedTotalSamples: 10,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 10,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 6,
			},
			isInstantQuery: true,
		},
		"aggregation over subquery with range vector selector, range query": {
			expr:                 `max_over_time(rate(dense_series[1m30s])[5m:1m])`,
			expectedTotalSamples: 85,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 3, 120000: 5, 180000: 7, 240000: 9, 300000: 10, 360000: 10, 420000: 10, 480000: 10, 540000: 10, 600000: 10,
			},

			expectedSamplesRead: 11,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 1, 60000: 1, 120000: 1, 180000: 1, 240000: 1, 300000: 1, 360000: 1, 420000: 1, 480000: 1, 540000: 1, 600000: 1,
			},
		},
		"subset selector elimination of instant vector": {
			expr:                 `sum(abs(classic_histogram_series)) + sum(sin(classic_histogram_series{le="1"}))`,
			expectedTotalSamples: 77,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 7, 60000: 7, 120000: 7, 180000: 7, 240000: 7, 300000: 7, 360000: 7, 420000: 7, 480000: 7, 540000: 7, 600000: 7,
			},
			expectedSamplesRead: 77,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 7, 60000: 7, 120000: 7, 180000: 7, 240000: 7, 300000: 7, 360000: 7, 420000: 7, 480000: 7, 540000: 7, 600000: 7,
			},
		},
		"subset selector elimination of range vector": {
			expr:                 `sum(sum_over_time(classic_histogram_series[5m])) + sum(sum_over_time(classic_histogram_series{le="1"}[5m]))`,
			isInstantQuery:       true,
			expectedTotalSamples: 35,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				600000: 35,
			},
			expectedSamplesRead: 35,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				600000: 35,
			},
		},
		"multi-aggregation": {
			expr:                 `sum(dense_series) / count(dense_series)`,
			expectedTotalSamples: 22,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
			expectedSamplesRead: 22,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 2, 60000: 2, 120000: 2, 180000: 2, 240000: 2, 300000: 2, 360000: 2, 420000: 2, 480000: 2, 540000: 2, 600000: 2,
			},
		},
		"multi-aggregation with subset": {
			expr:                 `sum(classic_histogram_series{le="1"}) / sum(classic_histogram_series)`,
			expectedTotalSamples: 77,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 7, 60000: 7, 120000: 7, 180000: 7, 240000: 7, 300000: 7, 360000: 7, 420000: 7, 480000: 7, 540000: 7, 600000: 7,
			},
			expectedSamplesRead: 77,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 7, 60000: 7, 120000: 7, 180000: 7, 240000: 7, 300000: 7, 360000: 7, 420000: 7, 480000: 7, 540000: 7, 600000: 7,
			},
		},

		"step-invariant range vector selector in at-modifier-unsafe function": {
			expr:                 "predict_linear(dense_series[6m] @ 10m, 60)",
			expectedTotalSamples: 66,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 6, 120000: 6, 180000: 6, 240000: 6, 300000: 6, 360000: 6, 420000: 6, 480000: 6, 540000: 6, 600000: 6,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
		"step-invariant subquery in at-modifier-unsafe function": {
			expr:                 "predict_linear(dense_series[6m:1m] @ 10m, 60)",
			expectedTotalSamples: 66,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 6, 120000: 6, 180000: 6, 240000: 6, 300000: 6, 360000: 6, 420000: 6, 480000: 6, 540000: 6, 600000: 6,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				0: 6, 60000: 0, 120000: 0, 180000: 0, 240000: 0, 300000: 0, 360000: 0, 420000: 0, 480000: 0, 540000: 0, 600000: 0,
			},
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			prometheusSamplesStats := runQueryAndGetSamplesStats(t, prometheusEngine, testCase.expr, testCase.isInstantQuery)
			if testCase.skipCompareWithPrometheus == "" {
				require.Equalf(t, testCase.expectedTotalSamples, prometheusSamplesStats.TotalSamples, "invalid test case: expected total samples does not match value from Prometheus' engine, per-step results from Prometheus: %v", *prometheusSamplesStats.TotalSamplesPerStepMap())
				require.Equal(t, &testCase.expectedTotalSamplesPerStep, prometheusSamplesStats.TotalSamplesPerStepMap(), "invalid test case: expected total samples per step does not match value from Prometheus' engine")

				require.Equalf(t, testCase.expectedSamplesRead, prometheusSamplesStats.SamplesRead, "invalid test case: expected samples read does not match value from Prometheus' engine, per-step results from Prometheus: %v", *prometheusSamplesStats.SamplesReadPerStepMap())
				require.Equal(t, &testCase.expectedSamplesReadPerStep, prometheusSamplesStats.SamplesReadPerStepMap(), "invalid test case: expected samples read does not match value from Prometheus' engine")
			}

			mimirSamplesStats := runQueryAndGetSamplesStats(t, mimirEngine, testCase.expr, testCase.isInstantQuery)
			require.Equalf(t, testCase.expectedTotalSamples, mimirSamplesStats.TotalSamples, "total samples returned by MQE does not match expected value, per-step results: %v", *mimirSamplesStats.TotalSamplesPerStepMap())
			require.Equal(t, &testCase.expectedTotalSamplesPerStep, mimirSamplesStats.TotalSamplesPerStepMap(), "total samples per step returned by MQE does not match expected value")
			require.Equalf(t, testCase.expectedSamplesRead, mimirSamplesStats.SamplesRead, "samples read returned by MQE does not match expected value, per-step results: %v", *mimirSamplesStats.SamplesReadPerStepMap())
			require.Equal(t, &testCase.expectedSamplesReadPerStep, mimirSamplesStats.SamplesReadPerStepMap(), "samples read per step returned by MQE does not match expected value")
		})
	}
}

func TestQueryStatsUpstreamTestCases(t *testing.T) {
	// TestCases are taken from Prometheus' TestQueryStatistics.
	opts := NewTestEngineOpts()
	opts.CommonOpts.EnablePerStepStats = true

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	prometheusEngine := promql.NewEngine(opts.CommonOpts)

	storage := promqltest.LoadedStorage(t, `
		load 10s
		  metricWith1SampleEvery10Seconds 1+1x100
		  metricWith3SampleEvery10Seconds{a="1",b="1"} 1+1x100
		  metricWith3SampleEvery10Seconds{a="2",b="2"} 1+1x100
		  metricWith3SampleEvery10Seconds{a="3",b="2"} 1+1x100
		  metricWith1HistogramEvery10Seconds {{schema:1 count:5 sum:20 buckets:[1 2 1 1]}}+{{schema:1 count:10 sum:5 buckets:[1 2 3 4]}}x100
	`)
	t.Cleanup(func() { storage.Close() })

	runQueryAndGetSamplesStats := func(t *testing.T, engine promql.QueryEngine, expr string, start, end time.Time, interval time.Duration) *promstats.QuerySamples {
		var q promql.Query
		var err error
		opts := promql.NewPrometheusQueryOpts(true, 0, nil)

		if interval == 0 {
			// Instant query
			q, err = engine.NewInstantQuery(context.Background(), storage, opts, expr, start)
		} else {
			// Range query
			q, err = engine.NewRangeQuery(context.Background(), storage, opts, expr, start, end, interval)
		}

		require.NoError(t, err)
		t.Cleanup(q.Close)

		res := q.Exec(context.Background())
		require.NoError(t, res.Err)

		return q.Stats().Samples
	}

	cases := []struct {
		query                       string
		start                       time.Time
		end                         time.Time
		interval                    time.Duration
		expectedTotalSamples        int64
		expectedTotalSamplesPerStep promstats.TotalSamplesPerStep
		expectedSamplesRead         int64
		expectedSamplesReadPerStep  promstats.TotalSamplesPerStep
	}{
		{
			query:                `"literal string"`,
			start:                time.Unix(21, 0),
			expectedTotalSamples: 0,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 0,
			},
			expectedSamplesRead: 0,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 0,
			},
		},
		{
			query:                "1",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 0,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 0,
			},
			expectedSamplesRead: 0,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 0,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                "metricWith1HistogramEvery10Seconds",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 13, // 1 histogram HPoint of size 13 / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 13,
			},
			expectedSamplesRead: 13,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 13,
			},
		},
		{
			// timestamp function has a special handling.
			query:                "timestamp(metricWith1SampleEvery10Seconds)",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                "timestamp(metricWith1HistogramEvery10Seconds)",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 float sample (because of timestamp) / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds",
			start:                time.Unix(22, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				22000: 1, // Aligned to the step time, not the sample time.
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				22000: 1,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds offset 10s",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds @ 15",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"}`,
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"} @ 19`,
			start:                time.Unix(21, 0),
			expectedTotalSamples: 1, // 1 sample / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 1,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"}[20s] @ 19`,
			start:                time.Unix(21, 0),
			expectedTotalSamples: 2, // (1 sample / 10 seconds) * 20s
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 2,
			},
			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 2,
			},
		},
		{
			query:                "metricWith3SampleEvery10Seconds",
			start:                time.Unix(21, 0),
			expectedTotalSamples: 3, // 3 samples / 10 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				21000: 3,
			},
			expectedSamplesRead: 3,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				21000: 3,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds[60s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 6, // 1 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
		},
		{
			query:                "metricWith1HistogramEvery10Seconds[60s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 78, // 1 histogram (size 13 HPoint) / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 78,
			},
			expectedSamplesRead: 78,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 78,
			},
		},
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[60s])[20s:5s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 24, // (1 sample / 10 seconds * 60 seconds) * 4
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 24,
			},
			expectedSamplesRead: 8,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 8,
			},
		},
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[61s])[20s:5s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 26, // (1 sample / 10 seconds * 60 seconds) * 4 + 2 as
			// max_over_time(metricWith1SampleEvery10Seconds[61s]) @ 190 and 200 will return 7 samples.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 26,
			},
			expectedSamplesRead: 8,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 8,
			},
		},
		{
			query:                "max_over_time(metricWith1HistogramEvery10Seconds[60s])[20s:5s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 312, // (1 histogram (size 13) / 10 seconds * 60 seconds) * 4
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 312,
			},
			expectedSamplesRead: 104,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 104,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds[60s] @ 30",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 4, // @ modifier force the evaluation to at 30 seconds - So it brings 4 datapoints (0, 10, 20, 30 seconds) * 1 series
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 4,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 4,
			},
		},
		{
			query:                "metricWith1HistogramEvery10Seconds[60s] @ 30",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 52, // @ modifier force the evaluation to at 30 seconds - So it brings 4 datapoints (0, 10, 20, 30 seconds) * 1 series
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 52,
			},
			expectedSamplesRead: 52,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 52,
			},
		},
		{
			query:                "sum(max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30))",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 12, // @ modifier force the evaluation to at 30 seconds - So it brings 4 datapoints (0, 10, 20, 30 seconds) * 3 series
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
			expectedSamplesRead: 12,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
		},
		{
			query:                "sum by (b) (max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30))",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 12, // @ modifier force the evaluation to at 30 seconds - So it brings 4 datapoints (0, 10, 20, 30 seconds) * 3 series
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
			expectedSamplesRead: 12,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds[60s] offset 10s",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 6, // 1 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
		},
		{
			query:                "metricWith3SampleEvery10Seconds[60s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 18, // 3 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
			},
			expectedSamplesRead: 18,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
			},
		},
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[60s])",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 6, // 1 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
		},
		{
			query:                "absent_over_time(metricWith1SampleEvery10Seconds[60s])",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 6, // 1 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
			},
		},
		{
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s])",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 18, // 3 sample / 10 seconds * 60 seconds
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
			},
			expectedSamplesRead: 18,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds[60s:5s]",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 12, // 1 sample per query * 12 queries (60/5).
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
			expectedSamplesRead: 12,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
		},
		{
			query:                "metricWith1SampleEvery10Seconds[60s:5s] offset 10s",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 12, // 1 sample per query * 12 queries (60/5).
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
			expectedSamplesRead: 12,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
			},
		},
		{
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s:5s])",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 36,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
			},

			expectedSamplesRead: 36,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
			},
		},
		{
			query:                "sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s]))",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 72,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 72,
			},

			expectedSamplesRead: 72,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 72,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"}`,
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 4, // 1 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"}`,
			start:                time.Unix(204, 0),
			end:                  time.Unix(223, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 4, // 1 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				204000: 1, // aligned to the step time, not the sample time
				209000: 1,
				214000: 1,
				219000: 1,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				204000: 1,
				209000: 1,
				214000: 1,
				219000: 1,
			},
		},
		{
			query:                `metricWith1HistogramEvery10Seconds`,
			start:                time.Unix(204, 0),
			end:                  time.Unix(223, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 52, // 1 histogram (size 13 HPoint) per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				204000: 13, // aligned to the step time, not the sample time
				209000: 13,
				214000: 13,
				219000: 13,
			},
			expectedSamplesRead: 52,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				204000: 13,
				209000: 13,
				214000: 13,
				219000: 13,
			},
		},
		{
			// timestamp function has a special handling
			query:                "timestamp(metricWith1SampleEvery10Seconds)",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 4, // 1 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			// timestamp function has a special handling
			query:                "timestamp(metricWith1HistogramEvery10Seconds)",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 4, // 1 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			query:                `max_over_time(metricWith3SampleEvery10Seconds{a="1"}[10s])`,
			start:                time.Unix(991, 0),
			end:                  time.Unix(1021, 0),
			interval:             10 * time.Second,
			expectedTotalSamples: 2, // 1 sample per query * 2 steps with data
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				991000:  1,
				1001000: 1,
				1011000: 0,
				1021000: 0,
			},
			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				991000:  1,
				1001000: 1,
				1011000: 0,
				1021000: 0,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds{a="1"} offset 10s`,
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 4, // 1 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
			expectedSamplesRead: 4,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 1,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30)",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 48, // @ modifier force the evaluation timestamp at 30 seconds - So it brings 4 datapoints (0, 10, 20, 30 seconds) * 3 series * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 12,
				211000: 12,
				216000: 12,
			},
			expectedSamplesRead: 12, // StepInvariantExpr: added once at step 0 only
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 0,
				211000: 0,
				216000: 0,
			},
		},
		{
			query:                `metricWith3SampleEvery10Seconds`,
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 12, // 3 sample per query * 4 steps
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				206000: 3,
				211000: 3,
				216000: 3,
			},
			expectedSamplesRead: 12,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				206000: 3,
				211000: 3,
				216000: 3,
			},
		},
		{
			query:                `max_over_time(metricWith3SampleEvery10Seconds[60s])`,
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 72, // (3 sample / 10 seconds * 60 seconds) * 4 steps = 72
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
				206000: 18,
				211000: 18,
				216000: 18,
			},
			expectedSamplesRead: 21,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 18,
				206000: 0,
				211000: 3,
				216000: 0,
			},
		},
		{
			query:                "sum_over_time(metricWith1SampleEvery10Seconds[60s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(231, 0),
			interval:             10 * time.Second,
			expectedTotalSamples: 24, // 6 samples in each 60s aggregation window * 4 steps.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
				211000: 6,
				221000: 6,
				231000: 6,
			},
			expectedSamplesRead: 9,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
				211000: 1,
				221000: 1,
				231000: 1,
			},
		},
		{
			query:                "last_over_time(sum_over_time(metricWith1SampleEvery10Seconds[60s])[10s:10s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(231, 0),
			interval:             10 * time.Second,
			expectedTotalSamples: 24,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
				211000: 6,
				221000: 6,
				231000: 6,
			},

			expectedSamplesRead: 9,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 6,
				211000: 1,
				221000: 1,
				231000: 1,
			},
		},
		{
			// Aligned counterpart of the unaligned case below: end=216 is the
			// last actual evaluation step when start=201, step=5. Both cases
			// should yield identical sample stats; subqueries inside an
			// unaligned range query must not evaluate past the parent's last
			// aligned step.
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s:5s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(216, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 144,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
				206000: 36,
				211000: 36,
				216000: 36,
			},

			expectedSamplesRead: 45,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
				206000: 3,
				211000: 3,
				216000: 3,
			},
		},
		{
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s:5s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0), // 4s past the last aligned step (216).
			interval:             5 * time.Second,
			expectedTotalSamples: 144,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
				206000: 36,
				211000: 36,
				216000: 36,
			},

			expectedSamplesRead: 45,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 36,
				206000: 3,
				211000: 3,
				216000: 3,
			},
		},
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[60s:5s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 48,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 12,
				211000: 12,
				216000: 12,
			},

			expectedSamplesRead: 15,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			query:                "sum by (b) (max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 48,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 12,
				211000: 12,
				216000: 12,
			},

			expectedSamplesRead: 15,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 12,
				206000: 1,
				211000: 1,
				216000: 1,
			},
		},
		{
			query:                "sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s]))",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 288,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 72,
				206000: 72,
				211000: 72,
				216000: 72,
			},

			expectedSamplesRead: 90,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 72,
				206000: 6,
				211000: 6,
				216000: 6,
			},
		},
		{
			// Aligned counterpart of the unaligned case below (composite
			// expression with two sibling subqueries). end=216 is the last
			// aligned step when start=201, step=5. Both cases should yield
			// identical sample stats.
			query:                "sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))",
			start:                time.Unix(201, 0),
			end:                  time.Unix(216, 0),
			interval:             5 * time.Second,
			expectedTotalSamples: 192,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 48,
				206000: 48,
				211000: 48,
				216000: 48,
			},

			expectedSamplesRead: 60,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 48,
				206000: 4,
				211000: 4,
				216000: 4,
			},
		},
		{
			query:                "sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))",
			start:                time.Unix(201, 0),
			end:                  time.Unix(220, 0), // 4s past the last aligned step (216).
			interval:             5 * time.Second,
			expectedTotalSamples: 192,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 48,
				206000: 48,
				211000: 48,
				216000: 48,
			},

			expectedSamplesRead: 60,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 48,
				206000: 4,
				211000: 4,
				216000: 4,
			},
		},

		// Subquery with @ in a range query:every step consumes the fixed window
		// (180s, 200s], so per-step stats match the instant query below.
		{
			query:                "quantile_over_time(time() / 1000, metricWith1SampleEvery10Seconds[20s:10s] @ 200)",
			start:                time.Unix(250, 0),
			end:                  time.Unix(280, 0),
			interval:             10 * time.Second,
			expectedTotalSamples: 8,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				250000: 2,
				260000: 2,
				270000: 2,
				280000: 2,
			},

			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				250000: 2,
				260000: 0,
				270000: 0,
				280000: 0,
			},
		},
		{
			query:                "quantile_over_time(time() / 1000, metricWith1SampleEvery10Seconds[20s:10s] @ 200)",
			start:                time.Unix(250, 0),
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				250000: 2,
			},

			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				250000: 2,
			},
		},

		// Instant subquery:basic SamplesRead merging.
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[20s:10s])",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 2,
			},

			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 2,
			},
		},

		// Boundary: step == range, single inner evaluation.
		{
			query:                "sum_over_time(metricWith1SampleEvery10Seconds[30s:30s])",
			start:                time.Unix(90, 0),
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				90000: 1,
			},

			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				90000: 1,
			},
		},

		// Boundary: step > range, sparse sampling.
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[30s:2m])",
			start:                time.Unix(240, 0),
			expectedTotalSamples: 1,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				240000: 1,
			},

			expectedSamplesRead: 1,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				240000: 1,
			},
		},

		// Range query + subquery, non-overlapping windows (step >= range).
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[30s:10s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(231, 0),
			interval:             30 * time.Second,
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				231000: 3,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				231000: 3,
			},
		},

		// Range query + subquery, overlapping windows (range > step):
		// SamplesRead < TotalSamples due to windowed delta attribution.
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[20s:10s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(261, 0),
			interval:             10 * time.Second,
			expectedTotalSamples: 14,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 2,
				211000: 2,
				221000: 2,
				231000: 2,
				241000: 2,
				251000: 2,
				261000: 2,
			},

			expectedSamplesRead: 8,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 2,
				211000: 1,
				221000: 1,
				231000: 1,
				241000: 1,
				251000: 1,
				261000: 1,
			},
		},

		// Range query + subquery, outer step wider than subquery range.
		// Subquery materialises 9 samples (T=180,190,...,260) but only the
		// 3 samples in each outer step's window contribute to that step's
		// output; the 3 samples in the gap (201,231] between outer windows
		// are not counted.
		{
			query:                "max_over_time(metricWith1SampleEvery10Seconds[30s:10s])",
			start:                time.Unix(201, 0),
			end:                  time.Unix(261, 0),
			interval:             1 * time.Minute,
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				261000: 3,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 3,
				261000: 3,
			},
		},

		// Histogram subquery:histogram size counting in subquery path.
		{
			query:                "histogram_count(max_over_time(metricWith1HistogramEvery10Seconds[20s:10s]))",
			start:                time.Unix(201, 0),
			expectedTotalSamples: 26,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				201000: 26,
			},

			expectedSamplesRead: 26,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				201000: 26,
			},
		},

		// Histogram range query + subquery:histogram delta attribution.
		{
			query:                "avg_over_time(metricWith1HistogramEvery10Seconds[2m:1m])",
			start:                time.Unix(120, 0),
			end:                  time.Unix(240, 0),
			interval:             60 * time.Second,
			expectedTotalSamples: 78,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				120000: 26,
				180000: 26,
				240000: 26,
			},

			expectedSamplesRead: 52,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				120000: 26,
				180000: 13,
				240000: 13,
			},
		},

		// Range query with multiple series + subquery:covers cardinality.
		{
			query:                "max_over_time(metricWith3SampleEvery10Seconds[60s:10s])",
			start:                time.Unix(200, 0),
			end:                  time.Unix(400, 0),
			interval:             30 * time.Second,
			expectedTotalSamples: 126,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				200000: 18,
				230000: 18,
				260000: 18,
				290000: 18,
				320000: 18,
				350000: 18,
				380000: 18,
			},

			expectedSamplesRead: 72,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				200000: 18,
				230000: 9,
				260000: 9,
				290000: 9,
				320000: 9,
				350000: 9,
				380000: 9,
			},
		},

		// Range query with @ modifier on a matrix selector wrapped in an
		// at-modifier-unsafe function (predict_linear), so the call is not
		// hoisted into a step-invariant expression. The @ modifier freezes
		// the evaluation window, so every parent step consumes the same
		// matrix. TotalSamples must reflect the full window at every step;
		// SamplesRead is counted only once (no new I/O after step 0).
		{
			query:                "predict_linear(metricWith1SampleEvery10Seconds[60s] @ 100, 60)",
			start:                time.Unix(100, 0),
			end:                  time.Unix(300, 0),
			interval:             100 * time.Second,
			expectedTotalSamples: 18, // 6 samples per window * 3 steps.
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				100000: 6,
				200000: 6,
				300000: 6,
			},
			expectedSamplesRead: 6, // @ modifier: single read at step 0; later steps reuse.
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				100000: 6,
				200000: 0,
				300000: 0,
			},
		},

		// Subquery with @ modifier.
		{
			query:                "sum_over_time(metricWith3SampleEvery10Seconds[20s:10s] @ 200)",
			start:                time.Unix(250, 0),
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				250000: 6,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				250000: 6,
			},
		},

		// Subquery with offset.
		{
			query:                "sum_over_time(metricWith1SampleEvery10Seconds[20s:10s] offset 1m)",
			start:                time.Unix(240, 0),
			expectedTotalSamples: 2,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				240000: 2,
			},

			expectedSamplesRead: 2,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				240000: 2,
			},
		},

		// Subquery with offset + @ modifier combined.
		{
			query:                "sum_over_time(metricWith3SampleEvery10Seconds[1m:10s] @ 200 offset 1m)",
			start:                time.Unix(300, 0),
			expectedTotalSamples: 18,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				300000: 18,
			},

			expectedSamplesRead: 18,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				300000: 18,
			},
		},

		// Nested subquery:recursive merging across two subquery levels.
		{
			query:                "sum_over_time(max_over_time(metricWith3SampleEvery10Seconds[60s] @ 300)[5m:1m] @ 600)[10m:2m]",
			start:                time.Unix(800, 0),
			expectedTotalSamples: 450,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				800000: 450,
			},

			expectedSamplesRead: 18,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				800000: 18,
			},
		},

		// Outer subquery wrapping inner range-vector (evalSubquery path):
		// TotalSamples includes the inner range-vector windows and the outer materialized samples.
		{
			query:                "rate(sum_over_time(metricWith1SampleEvery10Seconds[30s])[1m:30s])",
			start:                time.Unix(240, 0),
			expectedTotalSamples: 6,
			expectedTotalSamplesPerStep: promstats.TotalSamplesPerStep{
				240000: 6,
			},

			expectedSamplesRead: 6,
			expectedSamplesReadPerStep: promstats.TotalSamplesPerStep{
				240000: 6,
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.query, func(t *testing.T) {
			prometheusSamplesStats := runQueryAndGetSamplesStats(t, prometheusEngine, testCase.query, testCase.start, testCase.end, testCase.interval)

			require.Equalf(t, testCase.expectedTotalSamples, prometheusSamplesStats.TotalSamples, "invalid test case: expected total samples does not match value from Prometheus' engine, per-step results from Prometheus: %v", *prometheusSamplesStats.TotalSamplesPerStepMap())
			require.Equal(t, &testCase.expectedTotalSamplesPerStep, prometheusSamplesStats.TotalSamplesPerStepMap(), "invalid test case: expected total samples per step does not match value from Prometheus' engine")

			require.Equalf(t, testCase.expectedSamplesRead, prometheusSamplesStats.SamplesRead, "invalid test case: expected samples read does not match value from Prometheus' engine, per-step results from Prometheus: %v", *prometheusSamplesStats.SamplesReadPerStepMap())
			require.Equal(t, &testCase.expectedSamplesReadPerStep, prometheusSamplesStats.SamplesReadPerStepMap(), "invalid test case: expected samples read does not match value from Prometheus' engine")

			mimirSamplesStats := runQueryAndGetSamplesStats(t, mimirEngine, testCase.query, testCase.start, testCase.end, testCase.interval)
			require.Equalf(t, testCase.expectedTotalSamples, mimirSamplesStats.TotalSamples, "total samples returned by MQE does not match expected value, per-step results: %v", *mimirSamplesStats.TotalSamplesPerStepMap())
			require.Equal(t, &testCase.expectedTotalSamplesPerStep, mimirSamplesStats.TotalSamplesPerStepMap(), "total samples per step returned by MQE does not match expected value")
			require.Equalf(t, testCase.expectedSamplesRead, mimirSamplesStats.SamplesRead, "samples read returned by MQE does not match expected value, per-step results: %v", *mimirSamplesStats.SamplesReadPerStepMap())
			require.Equal(t, &testCase.expectedSamplesReadPerStep, mimirSamplesStats.SamplesReadPerStepMap(), "samples read per step returned by MQE does not match expected value")
		})
	}
}

func TestQueryStatementLookbackDelta(t *testing.T) {
	stats := stats.NewQueryMetrics(nil)

	runTest := func(t *testing.T, engine promql.QueryEngine, queryOpts promql.QueryOpts, expectedLookbackDelta time.Duration) {
		q, err := engine.NewInstantQuery(context.Background(), nil, queryOpts, "1", time.Now())
		require.NoError(t, err)

		require.Equal(t, expectedLookbackDelta, q.Statement().(*parser.EvalStmt).LookbackDelta)
	}

	t.Run("engine with no lookback delta configured", func(t *testing.T) {
		engineOpts := NewTestEngineOpts()
		planner, err := NewQueryPlanner(engineOpts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(engineOpts, stats, planner)
		require.NoError(t, err)

		t.Run("lookback delta not set in query options", func(t *testing.T) {
			queryOpts := promql.NewPrometheusQueryOpts(false, 0, nil)
			runTest(t, engine, queryOpts, DefaultLookbackDelta)
		})

		t.Run("no query options provided", func(t *testing.T) {
			runTest(t, engine, nil, DefaultLookbackDelta)
		})

		t.Run("lookback delta set in query options", func(t *testing.T) {
			queryOpts := promql.NewPrometheusQueryOpts(false, 14*time.Minute, nil)
			runTest(t, engine, queryOpts, 14*time.Minute)
		})
	})

	t.Run("engine with lookback delta configured", func(t *testing.T) {
		engineOpts := NewTestEngineOpts()
		engineOpts.CommonOpts.LookbackDelta = 12 * time.Minute
		planner, err := NewQueryPlanner(engineOpts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		engine, err := NewEngine(engineOpts, stats, planner)
		require.NoError(t, err)

		t.Run("lookback delta not set in query options", func(t *testing.T) {
			queryOpts := promql.NewPrometheusQueryOpts(false, 0, nil)
			runTest(t, engine, queryOpts, 12*time.Minute)
		})

		t.Run("no query options provided", func(t *testing.T) {
			runTest(t, engine, nil, 12*time.Minute)
		})

		t.Run("lookback delta set in query options", func(t *testing.T) {
			queryOpts := promql.NewPrometheusQueryOpts(false, 14*time.Minute, nil)
			runTest(t, engine, queryOpts, 14*time.Minute)
		})
	})
}

func TestQueryClose(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric{idx="1"} 0+1x5
			some_metric{idx="2"} 0+1x5
			some_metric{idx="3"} 0+1x5
			some_metric{idx="4"} 0+1x5
			some_metric{idx="5"} 0+1x5
			some_histogram{idx="1"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
			some_histogram{idx="2"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	start := timestamp.Time(0)
	end := start.Add(4 * time.Minute)
	step := time.Minute

	q, err := engine.NewRangeQuery(context.Background(), storage, nil, `count({__name__=~"some_.*"})`, start, end, step)
	require.NoError(t, err)

	res := q.Exec(context.Background())
	require.NoError(t, res.Err)

	q.Close()
	mqeQuery, ok := q.(*Query)
	require.True(t, ok)
	require.Equal(t, uint64(0), mqeQuery.memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())

	// Close the query a second time, to ensure that closing the query again does not cause any issues.
	q.Close()
	require.Equal(t, uint64(0), mqeQuery.memoryConsumptionTracker.CurrentEstimatedMemoryConsumptionBytes())
}

func TestEagerLoadSelectors(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric 0+1x5
			some_other_metric 0+2x5
	`)

	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	metrics := stats.NewQueryMetrics(nil)
	optsWithoutEagerLoading := NewTestEngineOpts()
	plannerWithoutEagerLoading, err := NewQueryPlanner(optsWithoutEagerLoading, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engineWithoutEagerLoading, err := NewEngine(optsWithoutEagerLoading, metrics, plannerWithoutEagerLoading)
	require.NoError(t, err)

	optsWithEagerLoading := NewTestEngineOpts()
	optsWithEagerLoading.EagerLoadSelectors = true
	plannerWithEagerLoading, err := NewQueryPlanner(optsWithEagerLoading, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engineWithEagerLoading, err := NewEngine(optsWithEagerLoading, metrics, plannerWithEagerLoading)
	require.NoError(t, err)

	testCases := []string{
		`sum(some_metric) + sum(some_other_metric)`,
		`sum(rate(some_metric[5m])) + sum(rate(some_other_metric[5m]))`,
	}

	ctx := context.Background()
	ts := timestamp.Time(0).Add(5 * time.Minute)

	for _, expr := range testCases {
		t.Run(expr, func(t *testing.T) {
			// First, run without eager loading to get expected result
			q, err := engineWithoutEagerLoading.NewInstantQuery(ctx, storage, nil, expr, ts)
			require.NoError(t, err)
			baselineResult := q.Exec(ctx)
			require.NoError(t, baselineResult.Err)
			defer q.Close()

			// Run with eager loading (as it would in query-frontends) and queryable that will return an error if both Select calls aren't run in parallel.
			synchronisingStorage := newSynchronisingQueryable(storage, 2)
			lazyStorage := lazyquery.NewLazyQueryable(synchronisingStorage)
			q, err = engineWithEagerLoading.NewInstantQuery(ctx, lazyStorage, nil, expr, ts)
			require.NoError(t, err)
			eagerLoadingResult := q.Exec(ctx)
			require.NoError(t, eagerLoadingResult.Err)
			defer q.Close()

			mqetest.RequireEqualResults(t, expr, baselineResult, eagerLoadingResult, false)
			require.True(t, synchronisingStorage.sawExpectedSelectCalls)
		})
	}
}

type synchronisingQueryable struct {
	inner                  storage.Queryable
	startGroup             *sync.WaitGroup // Incremented when each Select call is made
	releaseSelectCalls     <-chan struct{} // Closed once all expected Select calls have been made, to release Select calls
	sawExpectedSelectCalls bool
}

func newSynchronisingQueryable(inner storage.Queryable, expectedSelectCalls int) *synchronisingQueryable {
	startGroup := &sync.WaitGroup{}
	startGroup.Add(expectedSelectCalls)
	releaseSelectCalls := make(chan struct{})

	q := &synchronisingQueryable{
		inner:              inner,
		startGroup:         startGroup,
		releaseSelectCalls: releaseSelectCalls,
	}

	go func() {
		defer close(releaseSelectCalls) // Always close the channel, to ensure the test doesn't deadlock.

		err := syncutil.WaitWithTimeout(startGroup, 2*time.Second)
		if err == nil {
			q.sawExpectedSelectCalls = true
		}
	}()

	return q
}

func (s *synchronisingQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	q, err := s.inner.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}

	return &synchronisingQuerier{q, s.startGroup, s.releaseSelectCalls}, nil
}

type synchronisingQuerier struct {
	inner              storage.Querier
	startGroup         *sync.WaitGroup
	releaseSelectCalls <-chan struct{}
}

func (s *synchronisingQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	panic("not supported")
}

func (s *synchronisingQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	panic("not supported")
}

func (s *synchronisingQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	s.startGroup.Done()

	select {
	case <-s.releaseSelectCalls:
		return s.inner.Select(ctx, sortSeries, hints, matchers...)
	case <-ctx.Done():
		return storage.ErrSeriesSet(context.Cause(ctx))
	case <-time.After(time.Second):
		return storage.ErrSeriesSet(errors.New("gave up waiting for all Select calls to be running in parallel"))
	}
}

func (s *synchronisingQuerier) Close() error {
	return s.inner.Close()
}

func TestInstantQueryDurationExpression(t *testing.T) {
	// promqltest's "check an instant query works as a range query" behaviour makes it difficult to test step() in an instant query, so we do it here instead.

	storage := promqltest.LoadedStorage(t, `
		load 1ms
			some_metric 0+1x300
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	opts := NewTestEngineOpts()
	prometheusEngine := promql.NewEngine(opts.CommonOpts)
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	mimirEngine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	ctx := context.Background()
	expr := "count_over_time(some_metric[step()+1ms])"
	ts := timestamp.Time(0).Add(5 * time.Millisecond)

	prometheusQuery, err := prometheusEngine.NewInstantQuery(ctx, storage, nil, expr, ts)
	require.NoError(t, err)
	prometheusResult := prometheusQuery.Exec(ctx)
	require.NoError(t, prometheusResult.Err)
	t.Cleanup(prometheusQuery.Close)

	mimirQuery, err := mimirEngine.NewInstantQuery(ctx, storage, nil, expr, ts)
	require.NoError(t, err)
	mimirResult := mimirQuery.Exec(ctx)
	require.NoError(t, mimirResult.Err)
	t.Cleanup(mimirQuery.Close)

	mqetest.RequireEqualResults(t, expr, prometheusResult, mimirResult, false)
}

func TestEngine_RegisterNodeMaterializer(t *testing.T) {
	opts := NewTestEngineOpts()
	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	nodeType := planning.NodeType(1234)
	materializer := dummyMaterializer{}
	require.NoError(t, engine.RegisterNodeMaterializer(nodeType, materializer), "should not fail to register new node type")

	require.EqualError(t, engine.RegisterNodeMaterializer(nodeType, materializer), "materializer for node type 1234 already registered", "should fail to register materializer again if already registered")
}

// TestExtendedRangeSelectors has tests specific to the anchored and smoothed range modifiers.
// The results can have points which are not aligned to the step interval, and as such creating promql *.test scripts which inspect the raw range result is not possible.
func TestExtendedRangeSelectors(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
	load 1m
    	metric 1 2 _ 4 5
		another_metric{id="1"} 1+1x4 1+1x4
    	another_metric{id="2"} 3 2+2x9
    	another_metric{id="3"} 5+3x2 3+3x6
	`)
	t.Cleanup(func() { storage.Close() })

	tc := []struct {
		query    string
		t        time.Time
		expected promql.Matrix
	}{
		{
			// There is no values within the range of 1m-2m (left-open / right-closed).
			// Because of that no back-filling from the look-back is used
			query:    "metric[1m] anchored",
			t:        time.Unix(120, 0),
			expected: types.GetMatrix(0),
		},

		{
			// The range is 59s - 2m
			// The value of 1 (T=0) is picked up in the look-back <= 59s
			// The value of 2 (T=1m) is picked up as it's in this time range
			// The value of 2 (T=1m) is re-used for the value at the end of the range
			query: "metric[1m1s] anchored",
			t:     time.Unix(120, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: 59000}, {F: 2, T: 60000}, {F: 2, T: 120000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},

		{
			// There is no values within the range of 1m-2m (left-open / right-closed).
			// Because of that no back-filling from the look-back is used
			query:    "metric[59s] anchored",
			t:        time.Unix(120, 0),
			expected: types.GetMatrix(0),
		},

		{
			// Without the anchored modifier, these range queries only return a single point
			query: "another_metric[1m]",
			t:     time.Unix(90, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 2, T: 60000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 2, T: 60000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 8, T: 60000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},

		{
			query: "another_metric[1m] anchored",
			t:     time.Unix(90, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: 30000}, {F: 2, T: 60000}, {F: 2, T: 90000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 3, T: 30000}, {F: 2, T: 60000}, {F: 2, T: 90000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 5, T: 30000}, {F: 8, T: 60000}, {F: 8, T: 90000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},

		{
			query: "another_metric[1m] anchored",
			t:     time.Unix(60*3, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 3, T: 120000}, {F: 4, T: 180000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 4, T: 120000}, {F: 6, T: 180000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 11, T: 120000}, {F: 3, T: 180000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},

		{
			query: "another_metric[1m] anchored",
			t:     time.Unix(60*3-1, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 2, T: 119000}, {F: 3, T: 120000}, {F: 3, T: 179000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 2, T: 119000}, {F: 4, T: 120000}, {F: 4, T: 179000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 8, T: 119000}, {F: 11, T: 120000}, {F: 11, T: 179000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},

		{
			query: "another_metric[1m] anchored",
			t:     time.Unix(60*3+1, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 3, T: 121000}, {F: 4, T: 180000}, {F: 4, T: 181000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 4, T: 121000}, {F: 6, T: 180000}, {F: 6, T: 181000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 11, T: 121000}, {F: 3, T: 180000}, {F: 3, T: 181000}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},

		{
			query: "another_metric[1m] smoothed",
			t:     time.Unix(90, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1.5, T: 30000}, {T: 60000, F: 2}, {T: 90000, F: 2.5}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "1"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 2.5, T: 30000}, {T: 60000, F: 2}, {T: 90000, F: 3}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "2"),
				},
				promql.Series{
					Floats: []promql.FPoint{{F: 6.5, T: 30000}, {T: 60000, F: 8}, {T: 90000, F: 9.5}},
					Metric: labels.FromStrings("__name__", "another_metric", "id", "3"),
				},
			},
		},
	}

	for _, tc := range tc {
		t.Run(tc.query, func(t *testing.T) {

			opts := NewTestEngineOpts()
			planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			qry, err := engine.NewInstantQuery(context.Background(), storage, nil, tc.query, tc.t)
			require.NoError(t, err)
			res := qry.Exec(context.Background())
			require.NoError(t, res.Err)
			require.Equal(t, tc.expected, res.Value)
		})
	}
}

// TestExtendedRangeSelectorsIrregular has tests specific to the anchored and smoothed range modifiers.
// The results can have points which are not aligned to the step interval, and as such creating promql *.test scripts which inspect the raw range result is not possible.
// These tests also cover the anchored and smoothed errors. These errors are returned during the planning phase, rather than the execution phase so the *.test promql test harness does not handle this correctly.
func TestExtendedRangeSelectorsIrregular(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
	load 10s
		metric 1+1x10
		withreset 1+1x4 1+1x5
		notregular 0 5 100 2 8
		nans 1 2 3 NaN -NaN 4 5 6
	`)
	t.Cleanup(func() { storage.Close() })

	tc := []struct {
		query    string
		t        time.Time
		expected promql.Matrix
		error    string
	}{

		{
			query: "metric[10s] smoothed",
			t:     time.Unix(10, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: 0}, {F: 2, T: 10000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] smoothed",
			t:     time.Unix(15, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1.5, T: 5000}, {F: 2, T: 10000}, {F: 2.5, T: 15000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] smoothed",
			t:     time.Unix(5, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: -5000}, {F: 1, T: 0}, {F: 1.5, T: 5000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] smoothed",
			t:     time.Unix(105, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 10.5, T: 95000}, {F: 11, T: 100000}, {F: 11, T: 105000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "withreset[10s] smoothed",
			t:     time.Unix(45, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 4.5, T: 35000}, {F: 5, T: 40000}, {F: 3, T: 45000}},
					Metric: labels.FromStrings("__name__", "withreset"),
				},
			},
		},
		{
			query: "metric[10s] anchored",
			t:     time.Unix(10, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: 0}, {F: 2, T: 10000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] anchored",
			t:     time.Unix(15, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: 5000}, {F: 2, T: 10000}, {F: 2, T: 15000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] anchored",
			t:     time.Unix(5, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 1, T: -5000}, {F: 1, T: 0}, {F: 1, T: 5000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "metric[10s] anchored",
			t:     time.Unix(105, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 10, T: 95000}, {F: 11, T: 100000}, {F: 11, T: 105000}},
					Metric: labels.FromStrings("__name__", "metric"),
				},
			},
		},
		{
			query: "withreset[10s] anchored",
			t:     time.Unix(45, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 4, T: 35000}, {F: 5, T: 40000}, {F: 5, T: 45000}},
					Metric: labels.FromStrings("__name__", "withreset"),
				},
			},
		},
		{
			query: "notregular[20s] smoothed",
			t:     time.Unix(30, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 5, T: 10000}, {F: 100, T: 20000}, {F: 2, T: 30000}},
					Metric: labels.FromStrings("__name__", "notregular"),
				},
			},
		},
		{
			query: "notregular[20s] anchored",
			t:     time.Unix(30, 0),
			expected: promql.Matrix{
				promql.Series{
					Floats: []promql.FPoint{{F: 5, T: 10000}, {F: 100, T: 20000}, {F: 2, T: 30000}},
					Metric: labels.FromStrings("__name__", "notregular"),
				},
			},
		},

		{
			query: "deriv(notregular[20s] anchored)",
			t:     time.Unix(30, 0),
			error: "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with deriv",
		},

		{
			query: "max_over_time(notregular[20s] anchored)",
			t:     time.Unix(30, 0),
			error: "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with max_over_time",
		},

		{
			query: "predict_linear(notregular[20s] anchored, 4)",
			t:     time.Unix(30, 0),
			error: "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with predict_linear",
		},

		{
			query: "deriv(notregular[20s] smoothed)",
			t:     time.Unix(30, 0),
			error: "smoothed modifier can only be used with: delta, increase, rate - not with deriv",
		},

		{
			query: "changes(notregular[20s] smoothed)",
			t:     time.Unix(30, 0),
			error: "smoothed modifier can only be used with: delta, increase, rate - not with changes",
		},

		{
			query: "resets(notregular[20s] smoothed)",
			t:     time.Unix(30, 0),
			error: "smoothed modifier can only be used with: delta, increase, rate - not with resets",
		},
	}

	for _, tc := range tc {
		t.Run(tc.query, func(t *testing.T) {

			opts := NewTestEngineOpts()
			planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)

			engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			qry, err := engine.NewInstantQuery(context.Background(), storage, nil, tc.query, tc.t)
			if len(tc.error) > 0 {
				require.ErrorContains(t, err, tc.error)
			} else {
				require.NoError(t, err)
			}
			if err != nil {
				return
			}
			res := qry.Exec(context.Background())
			require.NoError(t, res.Err)
			require.Equal(t, tc.expected, res.Value)

		})
	}
}

func TestStepInvariantMetrics(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
	load 1m
    	metric 0 1 2 3 4 5
		nodata _ _ _ _ _ _
		histogram {{schema:3 sum:4 count:4 buckets:[1 2 1]}}+{{schema:5 sum:2 count:1 buckets:[1] offset:1}}x6
	`)
	t.Cleanup(func() { storage.Close() })

	tc := []struct {
		query    string
		start    time.Time
		end      time.Time
		interval time.Duration

		expectedNodes      int
		expectedStepsSaved int
	}{
		{
			query:              "metric @ 20",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 5,
		},
		{
			query:         "metric @ 20",
			start:         time.Unix(0, 0).Add(time.Second * 50),
			end:           time.Unix(0, 0).Add(time.Second * 50),
			interval:      time.Second * 10,
			expectedNodes: 0, // step invariant operation has been removed
		},
		{
			query:              "nodata @ 20",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 5,
		},
		{
			query:              "metric @ 20 + metric @ 30",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1, // the left and right are all wrapped into a single step invariant
			expectedStepsSaved: 5,
		},
		{
			query:              "metric @ 20 * metric + metric @ 30",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      2,
			expectedStepsSaved: 10,
		},
		{
			query:              "abs(metric @ 20 * metric + metric @ 30)",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      2,
			expectedStepsSaved: 10,
		},
		{
			query:              "scalar(metric @ 20)",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 5,
		},
		{
			query:              "histogram @ 20",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 5,
		},
		{
			query:              "(metric @ 20 or metric) or (histogram @ 20 or histogram) or (vector(scalar(metric @ 30)) or metric)",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      3,
			expectedStepsSaved: 15,
		},
		{
			query:              "timestamp(metric @ 20)",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 5,
		},
		{
			// the step invariant is relative to a sub-query. The sub-query step count is used
			query:              "avg_over_time((vector(1))[10m:1m])",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 9,
		},
		{
			// the step invariant is relative to a sub-query. The sub-query step count is used
			query:              "avg_over_time((rate(http_requests_total[5m]) + metric @ 10)[10m:1m])",
			start:              time.Unix(0, 0),
			end:                time.Unix(0, 0).Add(time.Second * 50),
			interval:           time.Second * 10,
			expectedNodes:      1,
			expectedStepsSaved: 9,
		},
	}

	for _, tc := range tc {
		t.Run(tc.query, func(t *testing.T) {

			registry := prometheus.NewRegistry()

			opts := NewTestEngineOpts()
			opts.CommonOpts.Reg = registry

			planner, err := NewQueryPlannerWithoutOptimizationPasses(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)

			engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			qry, err := engine.NewRangeQuery(context.Background(), storage, nil, tc.query, tc.start, tc.end, tc.interval)
			require.NoError(t, err)
			res := qry.Exec(context.Background())
			require.NoError(t, res.Err)

			require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(fmt.Sprintf(`
							# HELP cortex_mimir_query_engine_step_invariant_nodes_total Total number of step invariant nodes.
							# TYPE cortex_mimir_query_engine_step_invariant_nodes_total counter
							cortex_mimir_query_engine_step_invariant_nodes_total %d
						`, tc.expectedNodes)), "cortex_mimir_query_engine_step_invariant_nodes_total"))

			require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(fmt.Sprintf(`
							# HELP cortex_mimir_query_engine_step_invariant_steps_saved_total Total number of steps which were saved from being evaluated due to step invariant handling.
							# TYPE cortex_mimir_query_engine_step_invariant_steps_saved_total counter
							cortex_mimir_query_engine_step_invariant_steps_saved_total %d
						`, tc.expectedStepsSaved)), "cortex_mimir_query_engine_step_invariant_steps_saved_total"))

			// Extra assertions to ensure we do not introduce bad test data
			if tc.expectedNodes == 0 {
				// If there are no step invariant nodes, then we do not expect to have any steps saved
				require.Equal(t, 0, tc.expectedStepsSaved)
			} else {
				// If there are step invariant nodes, then we expect to have saved steps
				require.Greater(t, tc.expectedStepsSaved, 0)
			}
		})
	}
}

type dummyMaterializer struct{}

func (d dummyMaterializer) Materialize(ctx context.Context, n planning.Node, materializer *planning.Materializer, timeRange types.QueryTimeRange, params *planning.OperatorParameters, overrideRangeParams planning.RangeParams) (planning.OperatorFactory, error) {
	panic("not implemented")
}

// TestNarrowSelectorsOnEmptyGroupLeftBoundary is an end-to-end regression test for the
// narrow-binary-selectors optimization (-querier.mimir-query-engine.enable-narrow-binary-selectors).
//
// For "prediction + prediction * on() group_left threshold_margin", the optimization pushed
// matchers built from the outer "+" LHS through the inner "on()" join into the one-side
// ("threshold_margin") selector, which doesn't carry those labels, filtering it to empty. The test
// uses a disjoint one-side label set and asserts the Mimir engine (pass enabled) matches both the
// Mimir engine with the pass disabled and the Prometheus reference engine.
func TestNarrowSelectorsOnEmptyGroupLeftBoundary(t *testing.T) {
	// "prediction" has rich labels; "threshold_margin" is a single cross-metric series with a
	// disjoint label set, forcing the rule to use "on() group_left".
	data := `
		load 1m
			prediction{asserts_source="model-builder", job="asserts/latency", service="checkout"} 10+0x5
			prediction{asserts_source="model-builder", job="asserts/latency", service="cart"}     20+0x5
			threshold_margin 0.25+0x5
	`

	// The failing rule shape, plus the inner subexpression on its own (which must keep working).
	testCases := map[string]string{
		"inner on() group_left only":                    `prediction * on() group_left threshold_margin`,
		"outer binop over inner on() group_left (rule)": `prediction + prediction * on() group_left threshold_margin`,
	}

	store := promqltest.LoadedStorage(t, data)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	ctx := context.Background()
	queryTime := timestamp.Time(0).Add(5 * time.Minute)

	// newMimirEngine registers only the narrow-selectors pass (when enabled) to isolate it.
	newMimirEngine := func(t *testing.T, narrowSelectorsEnabled bool) promql.QueryEngine {
		opts := NewTestEngineOpts()
		planner, err := NewQueryPlannerWithoutOptimizationPasses(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		if narrowSelectorsEnabled {
			planner.RegisterQueryPlanOptimizationPass(plan.NewNarrowSelectorsOptimizationPass(opts.CommonOpts.Reg, opts.Logger))
		}
		engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)
		return engine
	}

	exec := func(t *testing.T, engine promql.QueryEngine, expr string) *promql.Result {
		q, err := engine.NewInstantQuery(ctx, store, nil, expr, queryTime)
		require.NoError(t, err)
		t.Cleanup(q.Close)
		res := q.Exec(ctx)
		require.NoError(t, res.Err)
		return res
	}

	prometheusEngine := promql.NewEngine(NewTestEngineOpts().CommonOpts)

	for name, expr := range testCases {
		t.Run(name, func(t *testing.T) {
			// Source of truth: the Prometheus reference engine.
			expected := exec(t, prometheusEngine, expr)
			require.NotEmpty(t, expected.String(), "test setup error: reference result should not be empty")

			// Mimir without the pass must match the reference.
			withoutPass := exec(t, newMimirEngine(t, false), expr)
			mqetest.RequireEqualResults(t, expr, expected, withoutPass, false)

			// Mimir with the pass must also match (previously dropped all series).
			withPass := exec(t, newMimirEngine(t, true), expr)
			mqetest.RequireEqualResults(t, expr, expected, withPass, false)
		})
	}
}

func TestEvaluationStatsReportsRootQueryID(t *testing.T) {
	const rootQueryID = "9c5b94b1-35ad-49bb-b118-8e8fc24abf80"

	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric 0+1x4
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	for name, withRootQueryID := range map[string]bool{
		"root query ID in context":    true,
		"no root query ID in context": false,
	} {
		t.Run(name, func(t *testing.T) {
			logs := &concurrency.SyncBuffer{}
			opts := NewTestEngineOpts()
			opts.Logger = log.NewLogfmtLogger(logs)

			planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
			require.NoError(t, err)
			engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
			require.NoError(t, err)

			ctx := context.Background()
			if withRootQueryID {
				ctx = rootqueryid.ContextWithID(ctx, rootQueryID)
			}

			q, err := engine.NewInstantQuery(ctx, storage, nil, "some_metric", timestamp.Time(0))
			require.NoError(t, err)
			defer q.Close()

			res := q.Exec(ctx)
			require.NoError(t, res.Err)

			require.Contains(t, logs.String(), `msg="evaluation stats"`)

			if withRootQueryID {
				require.Contains(t, logs.String(), "root_query_id="+rootQueryID)
			} else {
				// Absent rather than reported as an empty value.
				require.NotContains(t, logs.String(), "root_query_id")
			}
		})
	}
}

func TestEvaluationStatsLogsOriginalExpressionLast(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `
		load 1m
			some_metric 0+1x4
	`)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	logs := &concurrency.SyncBuffer{}
	opts := NewTestEngineOpts()
	opts.Logger = log.NewLogfmtLogger(logs)

	planner, err := NewQueryPlanner(opts, NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	ctx := rootqueryid.ContextWithID(t.Context(), "9c5b94b1-35ad-49bb-b118-8e8fc24abf80")
	q, err := engine.NewRangeQuery(ctx, storage, nil, "some_metric", timestamp.Time(0), timestamp.Time(0).Add(4*time.Minute), time.Minute)
	require.NoError(t, err)
	defer q.Close()

	res := q.Exec(ctx)
	require.NoError(t, res.Err)

	var statsLine string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `msg="evaluation stats"`) {
			statsLine = line
		}
	}
	require.NotEmpty(t, statsLine)
	require.True(t, strings.HasSuffix(statsLine, " status=success originalExpression=some_metric"), "unexpected log line: %s", statsLine)
}
