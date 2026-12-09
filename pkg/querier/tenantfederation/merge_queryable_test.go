// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/tenantfederation/merge_queryable_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package tenantfederation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	promtestutil "github.com/prometheus/prometheus/util/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/querier"
	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/spanlogger"
	"github.com/grafana/mimir/pkg/util/validation"
)

var (
	spanExporter = tracetest.NewInMemoryExporter()
)

func init() {
	otel.SetTracerProvider(
		tracesdk.NewTracerProvider(
			tracesdk.WithSpanProcessor(tracesdk.NewSimpleSpanProcessor(spanExporter)),
		),
	)
}

const (
	maxt, mint = 0, 10
	// mockMatchersNotImplemented is a message used to indicate that the mockTenantQueryable used in the tests does not support filtering by matchers.
	mockMatchersNotImplemented = "matchers are not implemented in the mockTenantQueryable"
	// originalDefaultTenantLabel is the default tenant label with a prefix.
	// It is used to prevent matcher clashes for timeseries that happen to have a label with the same name as the default tenant label.
	originalDefaultTenantLabel = retainExistingPrefix + defaultTenantLabel
	// seriesWithLabelNames can be used as matcher's label name in LabelNames call.
	// If it's the only matcher provided then the result label names are the pipe-split value of the matcher.
	// Matcher type is ignored.
	seriesWithLabelNames = "series_with_label_names"
)

// mockTenantQueryableWithFilter is a storage.Queryable that can be use to return specific warnings or errors by tenant.
type mockTenantQueryableWithFilter struct {
	logger log.Logger
	// extraLabels are labels added to all series for all tenants.
	extraLabels []string
	// warningsByTenant are warnings that will be returned for queries of that tenant.
	warningsByTenant map[string]annotations.Annotations
	// queryErrByTenant is an error that will be returne for queries of that tenant.
	queryErrByTenant map[string]error
}

// Querier implements the storage.Queryable interface.
func (m *mockTenantQueryableWithFilter) Querier(_, _ int64) (storage.Querier, error) {
	q := mockTenantQuerier{
		logger:           m.logger,
		extraLabels:      m.extraLabels,
		warningsByTenant: m.warningsByTenant,
		queryErrByTenant: m.queryErrByTenant,
	}
	return q, nil
}

type mockTenantQuerier struct {
	extraLabels []string

	warningsByTenant map[string]annotations.Annotations
	queryErrByTenant map[string]error
	logger           log.Logger
}

func (m mockTenantQuerier) matrix(tenantID string) model.Matrix {
	matrix := model.Matrix{
		&model.SampleStream{
			Metric: model.Metric{
				"instance":                            "host1",
				"tenant-" + model.LabelName(tenantID): "static",
			},
		},
		&model.SampleStream{
			Metric: model.Metric{
				"instance": "host2." + model.LabelValue(tenantID),
			},
		},
	}

	// Add extra labels to every sample stream in the matrix.
	for pos := range m.extraLabels {
		if pos%2 == 0 {
			continue
		}

		for mPos := range matrix {
			matrix[mPos].Metric[model.LabelName(m.extraLabels[pos-1])] = model.LabelValue(m.extraLabels[pos])
		}
	}

	return matrix

}

// metricMatches returns whether or not the selector matches the provided metric.
func metricMatches(m model.Metric, selector labels.Selector) bool {
	var labelStrings []string
	for key, value := range m {
		labelStrings = append(labelStrings, string(key), string(value))
	}

	return selector.Matches(labels.FromStrings(labelStrings...))
}

type mockSeriesSet struct {
	upstream storage.SeriesSet
	warnings annotations.Annotations
	queryErr error
}

func (m *mockSeriesSet) Next() bool {
	return m.upstream.Next()
}

// At implements the storage.SeriesSet interface. It returns full series. Returned series should be iterable even after Next is called.
func (m *mockSeriesSet) At() storage.Series {
	return m.upstream.At()
}

// Err implements the storage.SeriesSet interface. It returns the error that iteration as failed with.
// When an error occurs, set cannot continue to iterate.
func (m *mockSeriesSet) Err() error {
	return m.queryErr
}

// Warnings implements the storage.SeriesSet interface. It returns a collection of warnings for the whole set.
// Warnings could be returned even if iteration has not failed with error.
func (m *mockSeriesSet) Warnings() annotations.Annotations {
	return m.warnings
}

// Select implements the storage.Querier interface.
func (m mockTenantQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	logger, _ := spanlogger.New(ctx, m.logger, tracer, "mockTenantQuerier.select")
	defer logger.Finish()
	var matrix model.Matrix

	tenantID, err := tenant.TenantID(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}

	for _, s := range m.matrix(tenantID) {
		if metricMatches(s.Metric, matchers) {
			matrix = append(matrix, s)
		}
	}

	return &mockSeriesSet{
		upstream: series.MatrixToSeriesSet(matrix),
		warnings: m.warningsByTenant[tenantID],
		queryErr: m.queryErrByTenant[tenantID],
	}
}

// LabelValues implements the storage.LabelQuerier interface.
// The mockTenantQuerier returns all a sorted slice of all label values and does not support reducing the result set with matchers.
func (m mockTenantQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	tenantID, err := tenant.TenantID(ctx)
	if err != nil {
		return nil, nil, err
	}

	warnings := m.warningsByTenant[tenantID]
	if len(matchers) > 0 {
		warnings.Add(errors.New(mockMatchersNotImplemented))
	}

	queryErr := m.queryErrByTenant[tenantID]
	if queryErr != nil {
		return nil, nil, queryErr
	}

	labelValues := make(map[string]struct{})
	for _, s := range m.matrix(tenantID) {
		for k, v := range s.Metric {
			if k == model.LabelName(name) {
				labelValues[string(v)] = struct{}{}
			}
		}
	}
	var results []string
	for k := range labelValues {
		results = append(results, k)
	}
	slices.Sort(results)

	if hints != nil && hints.Limit > 0 && len(results) > hints.Limit {
		results = results[:hints.Limit]
	}

	return results, warnings, nil
}

// LabelNames implements the storage.LabelQuerier interface.
// It returns a sorted slice of all label names in the querier.
// If only one matcher is provided with label Name=seriesWithLabelNames then the resulting set will have the values of that matchers pipe-split appended.
// I.e. querying for {seriesWithLabelNames="foo|bar|baz"} will have as result [bar, baz, foo, <rest of label names from querier matrix> ]
func (m mockTenantQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	tenantID, err := tenant.TenantID(ctx)
	if err != nil {
		return nil, nil, err
	}

	var results []string
	warnings := m.warningsByTenant[tenantID]
	if len(matchers) == 1 && matchers[0].Name == seriesWithLabelNames {
		if matchers[0].Value == "" {
			return nil, warnings, nil
		}
		results = strings.Split(matchers[0].Value, "|")
	} else if len(matchers) > 1 {
		warnings.Add(errors.New(mockMatchersNotImplemented))
	}

	queryErr := m.queryErrByTenant[tenantID]
	if queryErr != nil {
		return nil, nil, queryErr
	}

	labelValues := make(map[string]struct{})
	for _, s := range m.matrix(tenantID) {
		for k := range s.Metric {
			labelValues[string(k)] = struct{}{}
		}
	}

	for k := range labelValues {
		results = append(results, k)
	}
	slices.Sort(results)

	if hints != nil && hints.Limit > 0 && len(results) > hints.Limit {
		results = results[:hints.Limit]
	}

	return results, warnings, nil
}

// Close implements the storage.LabelQuerier interface.
func (mockTenantQuerier) Close() error {
	return nil
}

// mergeQueryableScenario is a setup for testing a a MergeQueryable.
type mergeQueryableScenario struct {
	// name is a description of the scenario.
	name string
	// tenants are the tenants over which queries will be merged.
	tenants   []string
	queryable mockTenantQueryableWithFilter
	// doNotByPassSingleQuerier determines whether the MergeQueryable is by-passed in favor of a single querier.
	doNotByPassSingleQuerier bool
}

func (s *mergeQueryableScenario) init(t *testing.T) (context.Context, prometheus.Gatherer, storage.Querier) {
	// initialize with default tenant label
	reg := prometheus.NewPedanticRegistry()
	q := NewQueryable(&s.queryable, !s.doNotByPassSingleQuerier, defaultConcurrency, reg, log.NewNopLogger())

	// inject tenants into context
	ctx := context.Background()
	if len(s.tenants) > 0 {
		ctx = user.InjectOrgID(ctx, strings.Join(s.tenants, "|"))
	}

	// retrieve querier
	querier, err := q.Querier(mint, maxt)
	require.NoError(t, err)
	return ctx, reg, querier
}

// selectTestCase is the inputs and expected outputs of a call to Select.
type selectTestCase struct {
	// name is a description of the test case.
	name string
	// matchers is a slice of label matchers used to filter series in the test case.
	matchers []*labels.Matcher
	// expectedSeriesCount is the expected number of series returned by a Select filtered by the Matchers in selector.
	expectedSeriesCount int
	// expectedLabels is the expected label sets returned by a Select filtered by the Matchers in selector.
	expectedLabels []labels.Labels
	// expectedWarnings is a slice of annotations.Annotations messages expected when querying.
	expectedWarnings []string
	// expectedQueryErr is the error expected when querying.
	expectedQueryErr error
	// expectedMetrics is the expected metrics emitted by the merge queryable
	expectedMetrics string
}

// selectScenario tests a call to Select over a range of test cases in a specific scenario.
type selectScenario struct {
	mergeQueryableScenario
	selectTestCases []selectTestCase
}

// labelNamesTestCase is the inputs and expected outputs of a call to LabelNames.
type labelNamesTestCase struct {
	// name is a description of the test case.
	name string
	// matchers is a slice of label matchers used to filter series in the test case.
	matchers []*labels.Matcher
	// expectedLabelNames are the expected label names returned from the queryable.
	expectedLabelNames []string
	// expectedWarnings is a slice of annotations.Annotations messages expected when querying.
	expectedWarnings []string
	// expectedQueryErr is the error expected when querying.
	expectedQueryErr error
	// expectedMetrics is the expected metrics emitted by the merge queryable
	expectedMetrics string
}

// labelNamesScenario tests a call to LabelNames in a specific scenario.
type labelNamesScenario struct {
	mergeQueryableScenario
	labelNamesTestCase
}

// labeValuesTestCase is the inputs and expected outputs of a call to LabelValues.
type labelValuesTestCase struct {
	// name is a description of the test case.
	name string
	// labelName is the name of the label to query values for.
	labelName string
	// matchers is a slice of label matchers used to filter series in the test case.
	matchers []*labels.Matcher
	// expectedLabelValues are the expected label values returned from the queryable.
	expectedLabelValues []string
	// expectedWarnings is a slice of annotations.Annotations messages expected when querying.
	expectedWarnings []string
	// expectedQueryErr is the error expected when querying.
	expectedQueryErr error
	// expectedMetrics is the expected metrics emitted by the merge queryable
	expectedMetrics string
}

// labelValuesScenario tests a call to LabelValues over a range of test cases in a specific scenario.
type labelValuesScenario struct {
	mergeQueryableScenario
	labelValuesTestCases []labelValuesTestCase
}

func TestMergeQueryable_Querier(t *testing.T) {
	t.Run("querying without a tenant specified should error", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		queryable := &mockTenantQueryableWithFilter{
			logger: log.NewNopLogger(),
		}
		qable := NewQueryable(queryable, false /* bypassWithSingleID */, defaultConcurrency, reg, log.NewNopLogger())
		q, err := qable.Querier(mint, maxt)
		require.NoError(t, err)

		// No tenants specified
		ctx := context.Background()
		t.Run("select", func(t *testing.T) {
			set := q.Select(ctx, true, nil)
			require.EqualError(t, set.Err(), user.ErrNoOrgID.Error())
		})
	})
}

var (
	singleTenantScenario = mergeQueryableScenario{
		name:    "single tenant",
		tenants: []string{"team-a"},
	}

	singleTenantNoBypassScenario = mergeQueryableScenario{
		name:                     "single tenant without bypass",
		tenants:                  []string{"team-a"},
		doNotByPassSingleQuerier: true,
	}

	threeTenantsScenario = mergeQueryableScenario{
		name:    "three tenants",
		tenants: []string{"team-a", "team-b", "team-c"},
	}

	threeTenantsWithDefaultTenantIDScenario = mergeQueryableScenario{
		name:    "three tenants and the __tenant_id__ label set",
		tenants: []string{"team-a", "team-b", "team-c"},
		queryable: mockTenantQueryableWithFilter{
			extraLabels: []string{defaultTenantLabel, "original-value"},
		},
	}

	threeTenantsWithWarningsScenario = mergeQueryableScenario{
		name:    "three tenants, two with warnings",
		tenants: []string{"team-a", "team-b", "team-c"},
		queryable: mockTenantQueryableWithFilter{
			warningsByTenant: map[string]annotations.Annotations{
				"team-b": annotations.Annotations(map[string]error{"don't like them": errors.New("don't like them")}),
				"team-c": annotations.Annotations(map[string]error{"out of office": errors.New("out of office")}),
			},
		},
	}

	threeTenantsWithErrorScenario = mergeQueryableScenario{
		name:    "three tenants, one erroring",
		tenants: []string{"team-a", "team-b", "team-c"},
		queryable: mockTenantQueryableWithFilter{
			queryErrByTenant: map[string]error{
				"team-b": errors.New("failure xyz"),
			},
		},
	}

	expectSingleTenantsMetrics = `
# HELP cortex_querier_federation_tenants_queried Number of tenants queried for a single standard query.
# TYPE cortex_querier_federation_tenants_queried histogram
cortex_querier_federation_tenants_queried_bucket{le="1"} 1
cortex_querier_federation_tenants_queried_bucket{le="2"} 1
cortex_querier_federation_tenants_queried_bucket{le="4"} 1
cortex_querier_federation_tenants_queried_bucket{le="8"} 1
cortex_querier_federation_tenants_queried_bucket{le="16"} 1
cortex_querier_federation_tenants_queried_bucket{le="32"} 1
cortex_querier_federation_tenants_queried_bucket{le="+Inf"} 1
cortex_querier_federation_tenants_queried_sum 1
cortex_querier_federation_tenants_queried_count 1
`

	expectThreeTenantsMetrics = `
# HELP cortex_querier_federation_tenants_queried Number of tenants queried for a single standard query.
# TYPE cortex_querier_federation_tenants_queried histogram
cortex_querier_federation_tenants_queried_bucket{le="1"} 0
cortex_querier_federation_tenants_queried_bucket{le="2"} 0
cortex_querier_federation_tenants_queried_bucket{le="4"} 1
cortex_querier_federation_tenants_queried_bucket{le="8"} 1
cortex_querier_federation_tenants_queried_bucket{le="16"} 1
cortex_querier_federation_tenants_queried_bucket{le="32"} 1
cortex_querier_federation_tenants_queried_bucket{le="+Inf"} 1
cortex_querier_federation_tenants_queried_sum 3
cortex_querier_federation_tenants_queried_count 1
`
)

func TestMergeQueryable_Select(t *testing.T) {
	for _, scenario := range []selectScenario{
		{
			mergeQueryableScenario: threeTenantsScenario,
			selectTestCases: []selectTestCase{
				{
					name:                "should return all series when no matchers are provided",
					expectedSeriesCount: 6,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return only series for team-a and team-c tenants when there is a not-equals matcher for the team-b tenant",
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchNotEqual}},
					expectedSeriesCount: 4,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return only series for team-b when there is an equals matcher for the team-b tenant",
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual}},
					expectedSeriesCount: 2,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return one series for each tenant when there is an equals matcher for the host1 instance",
					matchers:            []*labels.Matcher{{Name: "instance", Value: "host1", Type: labels.MatchEqual}},
					expectedSeriesCount: 3,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithDefaultTenantIDScenario,
			selectTestCases: []selectTestCase{
				{
					name:                "should return all series when no matchers are provided",
					expectedSeriesCount: 6,
					expectedLabels: []labels.Labels{
						labels.FromStrings("__tenant_id__", "team-a", "instance", "host1", "original___tenant_id__", "original-value", "tenant-team-a", "static"),
						labels.FromStrings("__tenant_id__", "team-a", "instance", "host2.team-a", "original___tenant_id__", "original-value"),
						labels.FromStrings("__tenant_id__", "team-b", "instance", "host1", "original___tenant_id__", "original-value", "tenant-team-b", "static"),
						labels.FromStrings("__tenant_id__", "team-b", "instance", "host2.team-b", "original___tenant_id__", "original-value"),
						labels.FromStrings("__tenant_id__", "team-c", "instance", "host1", "original___tenant_id__", "original-value", "tenant-team-c", "static"),
						labels.FromStrings("__tenant_id__", "team-c", "instance", "host2.team-c", "original___tenant_id__", "original-value"),
					},
					expectedMetrics: expectThreeTenantsMetrics,
				},
				{
					name:                "should return only series for team-a and team-c tenants when there is with not-equals matcher for the team-b tenant",
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchNotEqual}},
					expectedSeriesCount: 4,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name: "should return no series where there are conflicting tenant matchers",
					matchers: []*labels.Matcher{
						{Name: defaultTenantLabel, Value: "team-a", Type: labels.MatchEqual}, {Name: defaultTenantLabel, Value: "team-c", Type: labels.MatchEqual}},
					expectedSeriesCount: 0,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return only series for team-b when there is an equals matcher for team-b tenant",
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual}},
					expectedSeriesCount: 2,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return all series when there is an equals matcher for the original value of __tenant_id__ using the revised tenant label",
					matchers:            []*labels.Matcher{{Name: originalDefaultTenantLabel, Value: "original-value", Type: labels.MatchEqual}},
					expectedSeriesCount: 6,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return all series when there is a regexp matcher for the original value of __tenant_id__ using the revised tenant label",
					matchers:            []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, originalDefaultTenantLabel, "original-value")},
					expectedSeriesCount: 6,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return no series when there is a not-equals matcher for the original value of __tenant_id__ using the revised tenant label",
					matchers:            []*labels.Matcher{{Name: originalDefaultTenantLabel, Value: "original-value", Type: labels.MatchNotEqual}},
					expectedSeriesCount: 0,
					expectedMetrics:     expectThreeTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			selectTestCases: []selectTestCase{{
				name: "should return warnings from all tenant queryables",
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
					`warning querying tenant_id team-c: out of office`,
				},
				expectedSeriesCount: 6,
				expectedMetrics:     expectThreeTenantsMetrics,
			},
			}},
		{
			mergeQueryableScenario: threeTenantsWithErrorScenario,
			selectTestCases: []selectTestCase{{
				name:             "should return any error encountered with any tenant",
				expectedQueryErr: errors.New("error querying tenant_id team-b: failure xyz"),
				expectedMetrics:  expectThreeTenantsMetrics,
			}},
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			for _, tc := range scenario.selectTestCases {
				t.Run(tc.name, func(t *testing.T) {
					ctx, reg, querier := scenario.init(t)
					seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint, End: maxt}, tc.matchers...)

					if tc.expectedQueryErr != nil {
						require.EqualError(t, seriesSet.Err(), tc.expectedQueryErr.Error())
					} else {
						require.NoError(t, seriesSet.Err())
						assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tc.expectedMetrics), "cortex_querier_federation_tenants_queried"))
						assertEqualWarnings(t, tc.expectedWarnings, seriesSet.Warnings())
					}

					if tc.expectedLabels != nil {
						require.Equal(t, len(tc.expectedLabels), tc.expectedSeriesCount)
					}

					count := 0
					for i := 0; seriesSet.Next(); i++ {
						count++
						if tc.expectedLabels != nil {
							promtestutil.RequireEqual(t, tc.expectedLabels[i], seriesSet.At().Labels(), fmt.Sprintf("labels index: %d", i))
						}
					}
					require.Equal(t, tc.expectedSeriesCount, count)
				})
			}
		})
	}
}

func TestMergeQueryable_LabelNames(t *testing.T) {
	for _, scenario := range []labelNamesScenario{
		{
			mergeQueryableScenario: singleTenantScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should not return the __tenant_id__ label as the MergeQueryable has been bypassed",
				expectedLabelNames: []string{"instance", "tenant-team-a"},
				expectedMetrics:    expectSingleTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: singleTenantScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should not return the __tenant_id__ label as the MergeQueryable has been bypassed with matchers",
				matchers:           []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, seriesWithLabelNames, "bar|foo")},
				expectedLabelNames: []string{"bar", "foo", "instance", "tenant-team-a"},
				expectedMetrics:    expectSingleTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: singleTenantNoBypassScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should return the __tenant_id__ label as the MergeQueryable has not been bypassed",
				expectedLabelNames: []string{defaultTenantLabel, "instance", "tenant-team-a"},
				expectedMetrics:    expectSingleTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should return the __tenant_id__ label and all tenant team labels",
				expectedLabelNames: []string{defaultTenantLabel, "instance", "tenant-team-a", "tenant-team-b", "tenant-team-c"},
				expectedMetrics:    expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithDefaultTenantIDScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should return  the __tenant_id__ label and all tenant team labels, and the __original_tenant_id__ label",
				expectedLabelNames: []string{defaultTenantLabel, "instance", originalDefaultTenantLabel, "tenant-team-a", "tenant-team-b", "tenant-team-c"},
				expectedMetrics:    expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should return warnings from all tenant queryables",
				expectedLabelNames: []string{defaultTenantLabel, "instance", "tenant-team-a", "tenant-team-b", "tenant-team-c"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
					`warning querying tenant_id team-c: out of office`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithErrorScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:             "should return any error encountered with any tenant",
				expectedQueryErr: errors.New("error querying tenant_id team-b: failure xyz"),
				expectedMetrics:  expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelNamesTestCase: labelNamesTestCase{
				name:               "should propagate non-tenant matchers to downstream queriers",
				matchers:           []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, seriesWithLabelNames, "bar|foo")},
				expectedLabelNames: []string{defaultTenantLabel, "bar", "foo", "instance", "tenant-team-a", "tenant-team-b", "tenant-team-c"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
					`warning querying tenant_id team-c: out of office`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelNamesTestCase: labelNamesTestCase{

				name: "should only query tenant-b when there is an equals matcher for team-b tenant",
				matchers: []*labels.Matcher{
					{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual},
					labels.MustNewMatcher(labels.MatchRegexp, seriesWithLabelNames, "bar|foo"),
				},
				expectedLabelNames: []string{defaultTenantLabel, "bar", "foo", "instance", "tenant-team-b"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelNamesTestCase: labelNamesTestCase{
				name: "should only query tenant-b and tenant-c when there is an regex matcher for team-b|team-c tenant",
				matchers: []*labels.Matcher{
					labels.MustNewMatcher(labels.MatchRegexp, defaultTenantLabel, "team-b|team-c"),
					labels.MustNewMatcher(labels.MatchRegexp, seriesWithLabelNames, "bar|foo"),
				},
				expectedLabelNames: []string{defaultTenantLabel, "bar", "foo", "instance", "tenant-team-b", "tenant-team-c"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
					`warning querying tenant_id team-c: out of office`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelNamesTestCase: labelNamesTestCase{
				name: "only tenant-b is selected and it already has a defaultTenantLabel which is prepended with original_ prefix",
				matchers: []*labels.Matcher{
					{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual},
					labels.MustNewMatcher(labels.MatchRegexp, seriesWithLabelNames, defaultTenantLabel),
				},
				expectedLabelNames: []string{defaultTenantLabel, "instance", originalDefaultTenantLabel, "tenant-team-b"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			},
		},
	} {
		t.Run(scenario.mergeQueryableScenario.name, func(t *testing.T) {
			t.Run(scenario.labelNamesTestCase.name, func(t *testing.T) {
				ctx, reg, querier := scenario.init(t)
				labelNames, warnings, err := querier.LabelNames(ctx, &storage.LabelHints{}, scenario.matchers...)
				if scenario.expectedQueryErr != nil {
					require.EqualError(t, err, scenario.expectedQueryErr.Error())
				} else {
					require.NoError(t, err)
					assert.Equal(t, scenario.expectedLabelNames, labelNames)
					assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(scenario.expectedMetrics), "cortex_querier_federation_tenants_queried"))
					assertEqualWarnings(t, scenario.expectedWarnings, warnings)
				}
			})
		})
	}
}

func TestMergeQueryable_LabelValues(t *testing.T) {
	for _, scenario := range []labelValuesScenario{
		{
			mergeQueryableScenario: singleTenantScenario,
			labelValuesTestCases: []labelValuesTestCase{
				{
					name:                "should return all label values for instance when no matchers are provided",
					labelName:           "instance",
					expectedLabelValues: []string{"host1", "host2.team-a"},
					expectedMetrics:     expectSingleTenantsMetrics,
				},
				{
					name:                "should return no tenant values for the __tenant_id__ label as the MergeQueryable has been bypassed",
					labelName:           defaultTenantLabel,
					expectedLabelValues: nil,
					expectedMetrics:     expectSingleTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: singleTenantNoBypassScenario,
			labelValuesTestCases: []labelValuesTestCase{
				{
					name:                "should return all label values for instance when no matchers are provided",
					labelName:           "instance",
					expectedLabelValues: []string{"host1", "host2.team-a"},
					expectedMetrics:     expectSingleTenantsMetrics,
				},
				{
					name:                "should return a tenant team value for the __tenant_id__ label as the MergeQueryable has not been bypassed",
					labelName:           defaultTenantLabel,
					expectedLabelValues: []string{"team-a"},
					expectedMetrics:     expectSingleTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: threeTenantsScenario,
			labelValuesTestCases: []labelValuesTestCase{
				{
					name:                "should return all label values for instance when no matchers are provided",
					labelName:           "instance",
					expectedLabelValues: []string{"host1", "host2.team-a", "host2.team-b", "host2.team-c"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:      "should propagate non-tenant matchers to downstream queriers",
					matchers:  []*labels.Matcher{{Name: "instance", Value: "host2.team-b", Type: labels.MatchEqual}},
					labelName: "instance",
					// All label values are returned as the downstream queryable does not implement matching.
					expectedLabelValues: []string{"host1", "host2.team-a", "host2.team-b", "host2.team-c"},
					expectedWarnings: []string{
						"warning querying tenant_id team-a: " + mockMatchersNotImplemented,
						"warning querying tenant_id team-b: " + mockMatchersNotImplemented,
						"warning querying tenant_id team-c: " + mockMatchersNotImplemented,
					},
					expectedMetrics: expectThreeTenantsMetrics,
				},
				{
					name: "should return no values for the instance label when there are conflicting tenant matchers",
					matchers: []*labels.Matcher{
						{Name: defaultTenantLabel, Value: "team-a", Type: labels.MatchEqual},
						{Name: defaultTenantLabel, Value: "team-c", Type: labels.MatchEqual},
					},
					labelName:           "instance",
					expectedLabelValues: []string{},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should only query tenant-b when there is an equals matcher for team-b tenant",
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual}},
					labelName:           "instance",
					expectedLabelValues: []string{"host1", "host2.team-b"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return all tenant team values for the __tenant_id__ label when no matchers are provided",
					labelName:           defaultTenantLabel,
					expectedLabelValues: []string{"team-a", "team-b", "team-c"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return only label values for team-a and team-c tenants when there is a not-equals matcher for team-b tenant",
					labelName:           defaultTenantLabel,
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchNotEqual}},
					expectedLabelValues: []string{"team-a", "team-c"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return only label values for team-b tenant when there is an equals matcher for team-b tenant",
					labelName:           defaultTenantLabel,
					matchers:            []*labels.Matcher{{Name: defaultTenantLabel, Value: "team-b", Type: labels.MatchEqual}},
					expectedLabelValues: []string{"team-b"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithDefaultTenantIDScenario,
			labelValuesTestCases: []labelValuesTestCase{
				{
					name:                "should return all label values for instance when no matchers are provided",
					labelName:           "instance",
					expectedLabelValues: []string{"host1", "host2.team-a", "host2.team-b", "host2.team-c"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return all tenant values for __tenant_id__ label name",
					labelName:           defaultTenantLabel,
					expectedLabelValues: []string{"team-a", "team-b", "team-c"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return the original value for the revised tenant label name when no matchers are provided",
					labelName:           originalDefaultTenantLabel,
					expectedLabelValues: []string{"original-value"},
					expectedMetrics:     expectThreeTenantsMetrics,
				},
				{
					name:                "should return the original value for the revised tenant label name with matchers",
					matchers:            []*labels.Matcher{{Name: originalDefaultTenantLabel, Value: "original-value", Type: labels.MatchEqual}},
					labelName:           originalDefaultTenantLabel,
					expectedLabelValues: []string{"original-value"},
					expectedWarnings: []string{
						"warning querying tenant_id team-a: " + mockMatchersNotImplemented,
						"warning querying tenant_id team-b: " + mockMatchersNotImplemented,
						"warning querying tenant_id team-c: " + mockMatchersNotImplemented,
					},
					expectedMetrics: expectThreeTenantsMetrics,
				},
			},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelValuesTestCases: []labelValuesTestCase{{
				name:                "should return warnings from all tenant queryables",
				labelName:           "instance",
				expectedLabelValues: []string{"host1", "host2.team-a", "host2.team-b", "host2.team-c"},
				expectedWarnings: []string{
					`warning querying tenant_id team-b: don't like them`,
					`warning querying tenant_id team-c: out of office`,
				},
				expectedMetrics: expectThreeTenantsMetrics,
			}},
		},
		{
			mergeQueryableScenario: threeTenantsWithWarningsScenario,
			labelValuesTestCases: []labelValuesTestCase{{
				name:                "should not return warnings as the underlying queryables are not queried in requests for the __tenant_id__ label",
				labelName:           defaultTenantLabel,
				expectedLabelValues: []string{"team-a", "team-b", "team-c"},
				expectedMetrics:     expectThreeTenantsMetrics,
			}},
		},
		{
			mergeQueryableScenario: threeTenantsWithErrorScenario,
			labelValuesTestCases: []labelValuesTestCase{{
				name:             "should return any error encountered with any tenant",
				labelName:        "instance",
				expectedQueryErr: errors.New("error querying tenant_id team-b: failure xyz"),
				expectedMetrics:  expectThreeTenantsMetrics,
			}},
		},
		{
			mergeQueryableScenario: threeTenantsWithErrorScenario,
			labelValuesTestCases: []labelValuesTestCase{{
				name:                "should not return errors as the underlying queryables are not queried in requests for the __tenant_id__ label",
				labelName:           defaultTenantLabel,
				expectedLabelValues: []string{"team-a", "team-b", "team-c"},
				expectedMetrics:     expectThreeTenantsMetrics,
			}},
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			for _, tc := range scenario.labelValuesTestCases {
				t.Run(tc.name, func(t *testing.T) {
					ctx, reg, querier := scenario.init(t)
					actLabelValues, warnings, err := querier.LabelValues(ctx, tc.labelName, &storage.LabelHints{}, tc.matchers...)
					if tc.expectedQueryErr != nil {
						require.EqualError(t, err, tc.expectedQueryErr.Error())
					} else {
						require.NoError(t, err)
						assert.Equal(t, tc.expectedLabelValues, actLabelValues, fmt.Sprintf("unexpected values for label '%s'", tc.labelName))
						assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tc.expectedMetrics), "cortex_querier_federation_tenants_queried"))
						assertEqualWarnings(t, tc.expectedWarnings, warnings)
					}
				})
			}
		})
	}
}

// assertEqualWarnings asserts that all the expected warning messages are present.
func assertEqualWarnings(t *testing.T, exp []string, act annotations.Annotations) {
	if len(exp) == 0 && len(act) == 0 {
		return
	}
	var actStrings = make([]string, 0, len(act))
	for s := range act {
		actStrings = append(actStrings, s)
	}
	assert.ElementsMatch(t, exp, actStrings)
}

func TestSetLabelsRetainExisting(t *testing.T) {
	for _, tc := range []struct {
		labels           labels.Labels
		additionalLabels []labels.Label
		expected         labels.Labels
	}{
		// Test adding labels at the end.
		{
			labels:           labels.FromStrings("a", "b"),
			additionalLabels: []labels.Label{{Name: "c", Value: "d"}},
			expected:         labels.FromStrings("a", "b", "c", "d"),
		},

		// Test adding labels at the beginning.
		{
			labels:           labels.FromStrings("c", "d"),
			additionalLabels: []labels.Label{{Name: "a", Value: "b"}},
			expected:         labels.FromStrings("a", "b", "c", "d"),
		},

		// Test we do override existing labels and expose the original value.
		{
			labels:           labels.FromStrings("a", "b"),
			additionalLabels: []labels.Label{{Name: "a", Value: "c"}},
			expected:         labels.FromStrings("a", "c", "original_a", "b"),
		},

		// Test we do override existing labels but don't do it recursively.
		{
			labels:           labels.FromStrings("a", "b", "original_a", "i am lost"),
			additionalLabels: []labels.Label{{Name: "a", Value: "d"}},
			expected:         labels.FromStrings("a", "d", "original_a", "b"),
		},
	} {
		promtestutil.RequireEqual(t, tc.expected, setLabelsRetainExisting(tc.labels, tc.additionalLabels...))
	}
}

func TestTracingMergeQueryable(t *testing.T) {
	spanExporter.Reset()

	reg := prometheus.NewPedanticRegistry()
	ctx := user.InjectOrgID(context.Background(), "team-a|team-b")

	filter := mockTenantQueryableWithFilter{}
	q := NewQueryable(&filter, false, defaultConcurrency, reg, log.NewNopLogger())
	// retrieve querier if set
	querier, err := q.Querier(mint, maxt)
	require.NoError(t, err)

	seriesSet := querier.Select(ctx, true, &storage.SelectHints{Start: mint,
		End: maxt})

	require.NoError(t, seriesSet.Err())

	spans := spanExporter.GetSpans()
	assertSpanExists(t, spans,
		"mergeQuerier.Select",
		attribute.StringSlice(spanlogger.TenantIDsTagName, []string{"team-a", "team-b"}),
	)
	assertSpanExists(t, spans,
		"mockTenantQuerier.select",
		attribute.StringSlice(spanlogger.TenantIDsTagName, []string{"team-a"}),
	)
	assertSpanExists(t, spans,
		"mockTenantQuerier.select",
		attribute.StringSlice(spanlogger.TenantIDsTagName, []string{"team-b"}),
	)
}

func assertSpanExists(t *testing.T,
	actualSpans tracetest.SpanStubs,
	name string,
	attr attribute.KeyValue) {
	t.Helper()

	for _, span := range actualSpans {
		if span.Name == name && containsAttribute(span, attr) {
			return
		}
	}
	require.FailNowf(t, "can not find span matching params",
		"expected span with name `%v` and with "+
			"tags %v to be present but it was not. actual spans: %+v",
		name, attr, extractNameWithAttributes(actualSpans))
}

func extractNameWithAttributes(actualSpans tracetest.SpanStubs) []spanWithAttributes {
	result := make([]spanWithAttributes, len(actualSpans))
	for i, span := range actualSpans {
		result[i] = spanWithAttributes{span.Name, span.Attributes}
	}
	return result
}

func containsAttribute(span tracetest.SpanStub, expectedTag attribute.KeyValue) bool {
	for _, tag := range span.Attributes {
		if reflect.DeepEqual(tag, expectedTag) {
			return true
		}
	}
	return false
}

type spanWithAttributes struct {
	name string
	tags []attribute.KeyValue
}

// searchableTenantQueryable returns a storage.Querier that also implements
// the local search interface declared in merge_queryable.go, letting the
// mergeQuerier's federation fan-out drive SearchLabelNames/SearchLabelValues
// through the tenant adapter and back to per-tenant test results.
type searchableTenantQueryable struct {
	resultsByTenant map[string][]storage.SearchResult
	// metadataByTenant, when set, makes the per-tenant querier satisfy the
	// metric-metadata fetcher so mergeQuerier.FetchMetricMetadata can be tested.
	metadataByTenant map[string]map[string]metadata.Metadata
	// metadataErrByTenant makes the metadata fetch of a tenant fail.
	metadataErrByTenant map[string]error

	// mu guards valueNamesObservedByTenant against concurrent updates
	// from the federation fan-out goroutines.
	mu                         sync.Mutex
	valueNamesObservedByTenant map[string][]string

	// holdFor optionally pauses each upstream Search* call for the given
	// duration before returning, so concurrency-bounded fan-out tests can
	// observe how many tenants are in flight at once. Zero disables the
	// hold.
	holdFor time.Duration

	// inFlight tracks concurrent upstream Search* calls; maxInFlight
	// stores the peak. Both are updated through atomic operations only.
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

// enterUpstream records a new in-flight upstream call and returns a
// release closure that must run before the upstream call returns.
func (s *searchableTenantQueryable) enterUpstream() func() {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	if s.holdFor > 0 {
		time.Sleep(s.holdFor)
	}
	return func() { s.inFlight.Add(-1) }
}

func (s *searchableTenantQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return &searchableTenantQuerier{src: s}, nil
}

func (s *searchableTenantQueryable) recordValueName(tenantID, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.valueNamesObservedByTenant == nil {
		s.valueNamesObservedByTenant = map[string][]string{}
	}
	s.valueNamesObservedByTenant[tenantID] = append(s.valueNamesObservedByTenant[tenantID], name)
}

func (s *searchableTenantQueryable) observedValueNames(tenantID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.valueNamesObservedByTenant[tenantID])
}

type searchableTenantQuerier struct {
	src *searchableTenantQueryable
}

func (q *searchableTenantQuerier) Select(_ context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	return storage.EmptySeriesSet()
}
func (q *searchableTenantQuerier) LabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (q *searchableTenantQuerier) LabelNames(_ context.Context, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (q *searchableTenantQuerier) Close() error { return nil }

func (q *searchableTenantQuerier) SearchLabelNames(ctx context.Context, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	release := q.src.enterUpstream()
	defer release()
	tenantID, _ := tenant.TenantID(ctx)
	return storage.NewSearchResultSetFromSlice(q.src.resultsByTenant[tenantID], nil)
}

func (q *searchableTenantQuerier) SearchLabelValues(ctx context.Context, name string, _ *streaminglabelvalues.Params, _ *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	release := q.src.enterUpstream()
	defer release()
	tenantID, _ := tenant.TenantID(ctx)
	q.src.recordValueName(tenantID, name)
	return storage.NewSearchResultSetFromSlice(q.src.resultsByTenant[tenantID], nil)
}

func (q *searchableTenantQuerier) FetchMetricMetadata(ctx context.Context, names []string, _ [][]*labels.Matcher) (map[string]metadata.Metadata, error) {
	tenantID, _ := tenant.TenantID(ctx)
	if err := q.src.metadataErrByTenant[tenantID]; err != nil {
		return nil, err
	}
	tenantMD := q.src.metadataByTenant[tenantID]
	out := make(map[string]metadata.Metadata, len(names))
	for _, n := range names {
		if md, ok := tenantMD[n]; ok {
			out[n] = md
		}
	}
	return out, nil
}

// TestMergeQueryable_SearchLabelNames_MultiTenantFanout pins the federation
// search path: a multi-tenant request must fan out per-tenant, route each
// per-tenant call to its own org-ID-scoped context, and merge the streamed
// SearchResultSets via storage.MergeSearchResultSets (dedup + ordering).
func TestMergeQueryable_SearchLabelNames_MultiTenantFanout(t *testing.T) {
	src := &searchableTenantQueryable{
		resultsByTenant: map[string][]storage.SearchResult{
			"t1": {{Value: "alpha", Score: 1.0}, {Value: "beta", Score: 1.0}},
			"t2": {{Value: "beta", Score: 1.0}, {Value: "gamma", Score: 1.0}},
		},
	}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s, ok := querier.(searcher)
	require.True(t, ok, "mergeQuerier must satisfy the local search interface")

	ctx := user.InjectOrgID(context.Background(), "t1|t2")
	rs := s.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, []string{"alpha", "beta", "gamma"}, got, "fan-out must dedup across tenants and respect value-asc ordering")
}

// TestMergeQueryable_SearchLabelNames_SingleTenantBypass pins the bypass
// path: when bypassWithSingleID=true and exactly one tenant is in scope,
// the federation layer must delegate directly to the per-tenant upstream
// without invoking the fan-out merge.
func TestMergeQueryable_SearchLabelNames_SingleTenantBypass(t *testing.T) {
	src := &searchableTenantQueryable{
		resultsByTenant: map[string][]storage.SearchResult{
			"only": {{Value: "x", Score: 1.0}, {Value: "y", Score: 1.0}},
		},
	}
	q := NewQueryable(src, true, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "only")
	rs := s.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	assert.Equal(t, []string{"x", "y"}, got)
}

// drainSearchResultSet reads every result from rs and returns the values.
// The caller still owns rs and is responsible for Close.
func drainSearchResultSet(t *testing.T, rs storage.SearchResultSet) []string {
	t.Helper()
	var got []string
	for rs.Next() {
		got = append(got, rs.At().Value)
	}
	require.NoError(t, rs.Err())
	return got
}

// TestMergeQueryable_SearchLabelNames_BoundedConcurrency pins the
// federation max-concurrency contract for the search fan-out: with N
// tenants and maxConcurrency=k, no more than k upstream SearchLabelNames
// calls may be in flight at once. Sleeps in the upstream let many calls
// pile up if the fan-out is unbounded.
func TestMergeQueryable_SearchLabelNames_BoundedConcurrency(t *testing.T) {
	const (
		tenants        = 32
		maxConcurrency = 4
	)
	results := map[string][]storage.SearchResult{}
	ids := make([]string, 0, tenants)
	for i := 0; i < tenants; i++ {
		id := fmt.Sprintf("t%02d", i)
		ids = append(ids, id)
		results[id] = []storage.SearchResult{{Value: id, Score: 1.0}}
	}
	src := &searchableTenantQueryable{
		resultsByTenant: results,
		holdFor:         10 * time.Millisecond,
	}
	q := NewQueryable(src, false, maxConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), strings.Join(ids, "|"))
	rs := s.SearchLabelNames(ctx, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	// Drain so we don't leave a partially-consumed stream behind.
	for rs.Next() { //nolint:revive // intentionally empty
	}
	require.NoError(t, rs.Err())

	peak := src.maxInFlight.Load()
	assert.LessOrEqual(t, peak, int32(maxConcurrency),
		"federation fan-out must respect maxConcurrency=%d, observed peak %d in-flight upstream calls", maxConcurrency, peak)
}

// TestMergeQueryable_SearchLabelValues_BoundedConcurrency mirrors the
// SearchLabelNames concurrency test for the label-values fan-out.
func TestMergeQueryable_SearchLabelValues_BoundedConcurrency(t *testing.T) {
	const (
		tenants        = 32
		maxConcurrency = 4
	)
	results := map[string][]storage.SearchResult{}
	ids := make([]string, 0, tenants)
	for i := 0; i < tenants; i++ {
		id := fmt.Sprintf("t%02d", i)
		ids = append(ids, id)
		results[id] = []storage.SearchResult{{Value: id, Score: 1.0}}
	}
	src := &searchableTenantQueryable{
		resultsByTenant: results,
		holdFor:         10 * time.Millisecond,
	}
	q := NewQueryable(src, false, maxConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), strings.Join(ids, "|"))
	rs := s.SearchLabelValues(ctx, "instance", nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	for rs.Next() { //nolint:revive // intentionally empty
	}
	require.NoError(t, rs.Err())

	peak := src.maxInFlight.Load()
	assert.LessOrEqual(t, peak, int32(maxConcurrency),
		"federation fan-out must respect maxConcurrency=%d, observed peak %d in-flight upstream calls", maxConcurrency, peak)
}

// TestMergeQueryable_SearchLabelValues_MultiTenantFanout mirrors the
// SearchLabelNames fan-out test for the label-values path: a multi-tenant
// request must fan out per-tenant, route each per-tenant call to its own
// org-ID-scoped context, and merge the streamed SearchResultSets.
func TestMergeQueryable_SearchLabelValues_MultiTenantFanout(t *testing.T) {
	src := &searchableTenantQueryable{
		resultsByTenant: map[string][]storage.SearchResult{
			"t1": {{Value: "alpha", Score: 1.0}, {Value: "beta", Score: 1.0}},
			"t2": {{Value: "beta", Score: 1.0}, {Value: "gamma", Score: 1.0}},
		},
	}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s, ok := querier.(searcher)
	require.True(t, ok, "mergeQuerier must satisfy the local search interface")

	ctx := user.InjectOrgID(context.Background(), "t1|t2")
	rs := s.SearchLabelValues(ctx, "instance", nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	assert.Equal(t, []string{"alpha", "beta", "gamma"}, drainSearchResultSet(t, rs),
		"fan-out must dedup across tenants and respect value-asc ordering")
}

// TestMergeQueryable_FetchMetricMetadata covers the metadata fetch across
// multiple tenants (fan out, union by name, first tenant by sorted ID wins ties)
// and the single-tenant forward.
func TestMergeQueryable_FetchMetricMetadata(t *testing.T) {
	t.Run("fans out across tenants and unions results, breaking ties in favor of the first tenant by sorted ID", func(t *testing.T) {
		src := &searchableTenantQueryable{
			metadataByTenant: map[string]map[string]metadata.Metadata{
				"t1": {"shared": {Type: model.MetricTypeCounter, Help: "from t1"}},
				"t2": {
					"shared":  {Type: model.MetricTypeGauge, Help: "from t2"},
					"only_t2": {Type: model.MetricTypeGauge, Help: "t2 only"},
				},
			},
		}
		q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

		querier, err := q.Querier(0, 1000)
		require.NoError(t, err)
		defer querier.Close()
		f, ok := querier.(querierapi.MetricMetadataFetcher)
		require.True(t, ok, "mergeQuerier must satisfy the metadata fetcher interface")

		ctx := user.InjectOrgID(t.Context(), "t1|t2")
		got, err := f.FetchMetricMetadata(ctx, []string{"shared", "only_t2"}, nil)
		require.NoError(t, err)
		assert.Equal(t, map[string]metadata.Metadata{
			"shared":  {Type: model.MetricTypeCounter, Help: "from t1"},
			"only_t2": {Type: model.MetricTypeGauge, Help: "t2 only"},
		}, got)
	})

	t.Run("returns the metadata of the other tenants and the error of a failed tenant", func(t *testing.T) {
		errT1 := errors.New("ingesters unavailable")
		src := &searchableTenantQueryable{
			metadataByTenant: map[string]map[string]metadata.Metadata{
				"t1": {"shared": {Type: model.MetricTypeCounter, Help: "from t1"}},
				"t2": {"shared": {Type: model.MetricTypeGauge, Help: "from t2"}},
			},
			metadataErrByTenant: map[string]error{"t1": errT1},
		}
		q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

		querier, err := q.Querier(0, 1000)
		require.NoError(t, err)
		defer querier.Close()
		f := querier.(querierapi.MetricMetadataFetcher)

		ctx := user.InjectOrgID(t.Context(), "t1|t2")
		got, err := f.FetchMetricMetadata(ctx, []string{"shared"}, nil)
		require.ErrorIs(t, err, errT1)
		require.EqualError(t, err, "tenant t1: ingesters unavailable")
		assert.Equal(t, map[string]metadata.Metadata{"shared": {Type: model.MetricTypeGauge, Help: "from t2"}}, got)
	})

	t.Run("forwards straight to the upstream when the request targets a single tenant", func(t *testing.T) {
		src := &searchableTenantQueryable{
			metadataByTenant: map[string]map[string]metadata.Metadata{
				"only": {"a": {Type: model.MetricTypeCounter, Help: "h"}},
			},
		}
		q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

		querier, err := q.Querier(0, 1000)
		require.NoError(t, err)
		defer querier.Close()
		f := querier.(querierapi.MetricMetadataFetcher)

		ctx := user.InjectOrgID(t.Context(), "only")
		got, err := f.FetchMetricMetadata(ctx, []string{"a", "missing"}, nil)
		require.NoError(t, err)
		assert.Equal(t, map[string]metadata.Metadata{"a": {Type: model.MetricTypeCounter, Help: "h"}}, got)
	})
}

// TestMergeQueryable_FetchMetricMetadata_HonorsTenantScope validates a specific
// multi tenant federated query edge case.
//
// The metric metadata map is indexed per tenant. It is possible that for a given metric name
// there are different metadata records between tenants.
//
// In this unit test, tenants t1, t2 and t3 each have a metric called `shared`.
// t1 has submitted it as a counter whereas t2 and t3 have submitted it as a gauge
// (with distinct help strings so they can be told apart). t4 does not own `shared`.
//
// It is technically possible for a federated search (t1|t2|t3|t4) to be issued with a matcher
// limiting the results to a specific tenant (__tenant_id__="t2"), to exclude a tenant
// (__tenant_id__!="t1"), or to the union of several tenants via repeated match[] selectors.
//
// Without specific handling of this we would return the first federated tenant's metadata record.
//
// It should be noted that no other selectors will have any effect here. If we have a metric name
// from a conflicting series foo{env="prod"} gauge, foo{env="dev"} counter this will not be
// filterable since the ingester storing the metadata stores the metadata keyed only under the metric name.
//
// It is only via tenant federation that we can differentiate between multiple metadata records keyed
// under the same name.
func TestMergeQueryable_FetchMetricMetadata_HonorsTenantScope(t *testing.T) {
	t1Metadata := metadata.Metadata{Type: model.MetricTypeCounter, Help: "from t1"}
	t2Metadata := metadata.Metadata{Type: model.MetricTypeGauge, Help: "from t2"}
	t3Metadata := metadata.Metadata{Type: model.MetricTypeGauge, Help: "from t3"}

	src := &searchableTenantQueryable{
		metadataByTenant: map[string]map[string]metadata.Metadata{
			"t1": {"shared": t1Metadata},
			"t2": {"shared": t2Metadata},
			"t3": {"shared": t3Metadata},
			"t4": {"only_t4": {Type: model.MetricTypeGauge, Help: "t4 only"}},
		},
	}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	f, ok := querier.(querierapi.MetricMetadataFetcher)
	require.True(t, ok, "mergeQuerier must satisfy the metadata fetcher interface")

	ctx := user.InjectOrgID(t.Context(), "t1|t2|t3|t4")

	eq := func(val string) *labels.Matcher {
		return labels.MustNewMatcher(labels.MatchEqual, defaultTenantLabel, val)
	}
	neq := func(val string) *labels.Matcher {
		return labels.MustNewMatcher(labels.MatchNotEqual, defaultTenantLabel, val)
	}

	tc := map[string]struct {
		matcher  [][]*labels.Matcher
		expected *metadata.Metadata
	}{
		"no tenant selector - first ordered tenant record is used": {
			matcher:  nil,
			expected: &t1Metadata,
		},
		"t1 tenant selector": {
			matcher:  [][]*labels.Matcher{{eq("t1")}},
			expected: &t1Metadata,
		},
		"t2 tenant selector": {
			matcher:  [][]*labels.Matcher{{eq("t2")}},
			expected: &t2Metadata,
		},
		// t1 sorts first and also owns "shared", but scoping to t3 must return t3's record.
		"t3 tenant selector": {
			matcher:  [][]*labels.Matcher{{eq("t3")}},
			expected: &t3Metadata,
		},
		// t4 does not own "shared", so a t4-scoped fetch returns nothing.
		"t4 tenant selector - tenant lacks the metric": {
			matcher:  [][]*labels.Matcher{{eq("t4")}},
			expected: nil,
		},
		"unknown tenant selector - no tenant metadata": {
			matcher:  [][]*labels.Matcher{{eq("t9")}},
			expected: nil,
		},
		// Excluding t1 leaves the union {t2, t3, t4}; t2 sorts first among the owners of "shared".
		"exclude t1 tenant selector": {
			matcher:  [][]*labels.Matcher{{neq("t1")}},
			expected: &t2Metadata,
		},
		// Both exclusions must live in ONE selector (AND within a set) to exclude
		// t1 and t2. As two separate match[] selectors they would be OR-ed, and
		// the union {t2,t3,t4} ∪ {t1,t3,t4} is every tenant — the exclusions cancel.
		"exclude t1 and t2 in one selector": {
			matcher:  [][]*labels.Matcher{{neq("t1"), neq("t2")}},
			expected: &t3Metadata,
		},
		// The union (t4 OR t3) must cover both tenants: t4 has no "shared" record, so it falls
		// through to t3's, and the excluded t1 (which sorts first and owns "shared") must never win.
		"union of tenant selectors falls through to the covering tenant": {
			matcher:  [][]*labels.Matcher{{eq("t4")}, {eq("t3")}},
			expected: &t3Metadata,
		},
	}

	for name, test := range tc {
		t.Run(name, func(t *testing.T) {
			got, err := f.FetchMetricMetadata(ctx, []string{"shared"}, test.matcher)
			require.NoError(t, err)
			md, ok := got["shared"]
			if test.expected != nil {
				require.True(t, ok)
				require.Equal(t, *test.expected, md)
			} else {
				require.False(t, ok)
			}
		})
	}
}

// TestMetadataTenantJobs pins the tenant-scoping logic that backs the federated
// metadata fetch: which tenants a fetch must cover given the request's OR-ed
// selector sets. The returned slice is the fan-out job list (one upstream fetch
// per entry), so asserting it also pins that there is no redundant per-selector
// fetch.
func TestMetadataTenantJobs(t *testing.T) {
	ids := []string{"t1", "t2", "t3"}
	eq := func(name, val string) *labels.Matcher { return labels.MustNewMatcher(labels.MatchEqual, name, val) }

	tests := []struct {
		name        string
		matcherSets [][]*labels.Matcher
		want        []string
	}{
		{
			name:        "no selector sets fetches all tenants",
			matcherSets: nil,
			want:        []string{"t1", "t2", "t3"},
		},
		{
			name:        "a single set without a tenant matcher fetches all tenants",
			matcherSets: [][]*labels.Matcher{{eq("job", "a")}},
			want:        []string{"t1", "t2", "t3"},
		},
		{
			name:        "a single set scoped to one tenant fetches only that tenant",
			matcherSets: [][]*labels.Matcher{{eq(defaultTenantLabel, "t2"), eq("foo", "x")}},
			want:        []string{"t2"},
		},
		{
			name: "two sets scoped to the same tenant dedupe to a single fetch",
			matcherSets: [][]*labels.Matcher{
				{eq(defaultTenantLabel, "t2"), eq("foo", "x")},
				{eq(defaultTenantLabel, "t2"), eq("bar", "y")},
			},
			want: []string{"t2"},
		},
		{
			name: "two sets scoped to distinct tenants union them",
			matcherSets: [][]*labels.Matcher{
				{eq(defaultTenantLabel, "t2")},
				{eq(defaultTenantLabel, "t3")},
			},
			want: []string{"t2", "t3"},
		},
		{
			name: "multiple sets, none with a tenant matcher, widen to all tenants",
			matcherSets: [][]*labels.Matcher{
				{eq("job", "a")},
				{eq("job", "b")},
			},
			want: []string{"t1", "t2", "t3"},
		},
		{
			name: "one unscoped set widens the union to all tenants even alongside a scoped set",
			matcherSets: [][]*labels.Matcher{
				{eq(defaultTenantLabel, "t2")},
				{eq("job", "b")},
			},
			want: []string{"t1", "t2", "t3"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := metadataTenantJobs(defaultTenantLabel, ids, tc.matcherSets)
			// The caller sorts before its first-tenant-wins union; mirror that so
			// the map-derived order in the scoped paths is deterministic here.
			slices.Sort(got)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestMergeQueryable_SearchLabelValues_SingleTenantBypass pins the bypass
// path for the label-values RPC.
func TestMergeQueryable_SearchLabelValues_SingleTenantBypass(t *testing.T) {
	src := &searchableTenantQueryable{
		resultsByTenant: map[string][]storage.SearchResult{
			"only": {{Value: "x", Score: 1.0}, {Value: "y", Score: 1.0}},
		},
	}
	q := NewQueryable(src, true, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "only")
	rs := s.SearchLabelValues(ctx, "instance", nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	assert.Equal(t, []string{"x", "y"}, drainSearchResultSet(t, rs))
}

// TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_ReturnsTenantIDs
// pins the SearchLabelValues(__tenant_id__, ...) contract: the federation
// layer must synthesise the tenant IDs themselves rather than forwarding
// to per-tenant queriers that don't carry that label. The order respects
// hints.OrderBy.
func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_ReturnsTenantIDs(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "team-c|team-a|team-b")

	t.Run("OrderByValueAsc", func(t *testing.T) {
		rs := s.SearchLabelValues(ctx, defaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
		defer rs.Close()
		assert.Equal(t, []string{"team-a", "team-b", "team-c"}, drainSearchResultSet(t, rs))
	})

	t.Run("OrderByValueDesc", func(t *testing.T) {
		rs := s.SearchLabelValues(ctx, defaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueDesc})
		defer rs.Close()
		assert.Equal(t, []string{"team-c", "team-b", "team-a"}, drainSearchResultSet(t, rs))
	})

	// No leaf SearchLabelValues call must have been made for the
	// synthetic label — the federation layer answered locally.
	for _, id := range []string{"team-a", "team-b", "team-c"} {
		assert.Empty(t, src.observedValueNames(id),
			"synthetic __tenant_id__ search must not fan out to tenant %q", id)
	}
}

// TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_FilteredByParams
// pins the params-derived filter: SearchLabelValues(__tenant_id__, ...)
// must filter the synthetic IDs through the same BuildFilter pipeline that
// per-tenant leaves use, so substring/Jaro params behave consistently
// regardless of which label is being searched.
func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_FilteredByParams(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "team-a|team-b|other")

	// FuzzAlgSubsequence (default) with term "team" should match team-a and
	// team-b but not "other".
	params, err := streaminglabelvalues.NewParams([]string{"team"}, false, streaminglabelvalues.FuzzAlgSubsequence, 0)
	require.NoError(t, err)

	rs := s.SearchLabelValues(ctx, defaultTenantLabel, params, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()
	assert.Equal(t, []string{"team-a", "team-b"}, drainSearchResultSet(t, rs))
}

// TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsTenantMatcher
// pins that a matcher on __tenant_id__ narrows the synthetic-value set in
// the same way FilterValuesByMatchers narrows the fan-out set elsewhere.
func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsTenantMatcher(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "team-a|team-b|team-c")
	matcher := labels.MustNewMatcher(labels.MatchRegexp, defaultTenantLabel, "team-(a|c)")

	rs := s.SearchLabelValues(ctx, defaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc}, matcher)
	defer rs.Close()
	assert.Equal(t, []string{"team-a", "team-c"}, drainSearchResultSet(t, rs))
}

// TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsLimit pins
// that hints.Limit truncates the synthetic-value result set after ordering,
// matching the per-leaf semantics implemented via ApplySearchHints.
func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsLimit(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "team-a|team-b|team-c|team-d")

	rs := s.SearchLabelValues(ctx, defaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: 2})
	defer rs.Close()
	assert.Equal(t, []string{"team-a", "team-b"}, drainSearchResultSet(t, rs))
}

func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsCursor(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(t.Context(), "team-a|team-b|team-c")

	tests := []struct {
		name        string
		order       storage.Ordering
		resumeAfter string
		scoreAfter  float64
		limit       int
		want        []string
	}{
		{name: "OrderByValueAsc", order: storage.OrderByValueAsc, resumeAfter: "team-a", want: []string{"team-b", "team-c"}},
		{name: "OrderByValueDesc", order: storage.OrderByValueDesc, resumeAfter: "team-c", want: []string{"team-b", "team-a"}},
		{name: "OrderByScoreDesc", order: storage.OrderByScoreDesc, resumeAfter: "team-a", scoreAfter: 1, want: []string{"team-b", "team-c"}},
		{name: "OrderByValueDesc applies the cursor before the limit", order: storage.OrderByValueDesc, resumeAfter: "team-c", limit: 1, want: []string{"team-b"}},
		{name: "OrderByScoreDesc applies the cursor before the limit", order: storage.OrderByScoreDesc, resumeAfter: "team-a", scoreAfter: 1, limit: 1, want: []string{"team-b"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			params, err := streaminglabelvalues.NewParams(nil, true, streaminglabelvalues.FuzzAlgSubsequence, 0)
			require.NoError(t, err)
			params, err = params.WithCursor(tc.resumeAfter, tc.scoreAfter)
			require.NoError(t, err)

			rs := s.SearchLabelValues(ctx, defaultTenantLabel, params, &storage.SearchHints{OrderBy: tc.order, Limit: tc.limit})
			defer rs.Close()
			assert.Equal(t, tc.want, drainSearchResultSet(t, rs))
		})
	}
}

// TestMergeQueryable_SearchLabelValuesHandler_SyntheticIDLabel_ScoreCursor
// checks the score cursor where the querier scores the tenant IDs. A walk
// with limit=2 must give the same results as one page without a limit.
func TestMergeQueryable_SearchLabelValuesHandler_SyntheticIDLabel_ScoreCursor(t *testing.T) {
	q := NewQueryable(&searchableTenantQueryable{}, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
	h := querier.SearchLabelValuesHandler(q, querier.Config{ExperimentalSearchAPIEnabled: true}, validation.MockDefaultOverrides())
	const path = "/api/v1/search/label_values"
	const orgID = "a_b|aab|ab|abab|ba|bab|xab|zz"

	walk := func(target string) ([]map[string]any, int) {
		var records []map[string]any
		for pages := 1; pages <= 10; pages++ {
			r := httptest.NewRequest(http.MethodGet, target, nil)
			r = r.WithContext(user.InjectOrgID(r.Context(), orgID))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
			for _, line := range lines[:len(lines)-1] {
				var obj map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &obj))
				for _, res := range obj["results"].([]any) {
					records = append(records, res.(map[string]any))
				}
			}
			var trailer map[string]any
			require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &trailer))
			require.Equal(t, "success", trailer["status"])
			next, ok := trailer["next_cursor"].(string)
			if !ok {
				return records, pages
			}
			target = path + "?cursor=" + url.QueryEscape(next)
		}
		require.FailNow(t, "the cursor walk did not end")
		return nil, 0
	}

	query := path + "?label=" + defaultTenantLabel + "&search_expr=ab&fuzz_alg=subsequence&sort_by=score&include_score=true"
	want, pages := walk(query + "&limit=0")
	require.Equal(t, 1, pages)
	// The page boundaries must fall both between two scores and between two
	// values of one score.
	scores := map[float64]int{}
	for _, r := range want {
		scores[r["score"].(float64)]++
	}
	require.Greater(t, len(scores), 2, "the tenant IDs must have more than two scores")
	require.Less(t, len(scores), len(want), "some tenant IDs must have the same score")

	got, pages := walk(query + "&limit=2")

	assert.Equal(t, want, got)
	assert.Equal(t, (len(want)+1)/2, pages)
}

// clampingSearchQuerier clamps each search to the per-tenant limit, as the
// querier does for each tenant.
type clampingSearchQuerier struct {
	searchableTenantQuerier
	valuesByTenant map[string][]string
	limits         *validation.Overrides

	mu sync.Mutex
	// hintsLimits records the hints limit that each tenant search got, before
	// the clamp.
	hintsLimits map[string]int
}

func (q *clampingSearchQuerier) Querier(_, _ int64) (storage.Querier, error) {
	return q, nil
}

func (q *clampingSearchQuerier) SearchLabelNames(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	return q.search(ctx, params, hints, q.limits.MaxLabelNamesLimit, validation.MaxLabelNamesLimitFlag)
}

func (q *clampingSearchQuerier) SearchLabelValues(ctx context.Context, _ string, params *streaminglabelvalues.Params, hints *storage.SearchHints, _ ...*labels.Matcher) storage.SearchResultSet {
	return q.search(ctx, params, hints, q.limits.MaxLabelValuesLimit, validation.MaxLabelValuesLimitFlag)
}

func (q *clampingSearchQuerier) search(ctx context.Context, params *streaminglabelvalues.Params, hints *storage.SearchHints, maxLimit func(string) int, flag string) storage.SearchResultSet {
	tenantID, err := tenant.TenantID(ctx)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	q.mu.Lock()
	if q.hintsLimits != nil {
		q.hintsLimits[tenantID] = hints.Limit
	}
	q.mu.Unlock()
	values, filter, err := streaminglabelvalues.BuildSortedSearch(q.valuesByTenant[tenantID], params, hints.OrderBy)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	clamped := *hints
	clamped.Filter = filter
	var warns annotations.Annotations
	if l := maxLimit(tenantID); l > 0 && (hints.Limit == 0 || hints.Limit > l) {
		clamped.Limit = l
		warns.Add(querier.NewMaxLimitError(hints.Limit, l, flag))
	}
	results, err := storage.ApplySearchHints(ctx, values, &clamped)
	if err != nil {
		return storage.ErrSearchResultSet(err)
	}
	return storage.NewSearchResultSetFromSlice(results, warns)
}

// TestMergeQueryable_SearchHandlers_SmallestTenantLimitLowersHintsLimit checks
// that a tenant with a larger limit stops after the probe record of the page.
func TestMergeQueryable_SearchHandlers_SmallestTenantLimitLowersHintsLimit(t *testing.T) {
	limits := validation.MockOverrides(func(_ *validation.Limits, tenantLimits map[string]*validation.Limits) {
		for tenantID, v := range map[string]int{"t1": 2, "t2": 5, "t3": 0} {
			l := validation.MockDefaultLimits()
			l.MaxLabelNamesLimit = v
			tenantLimits[tenantID] = l
		}
	})
	values := []string{"xa", "xb", "xc", "xd", "xe", "xf"}
	upstream := &clampingSearchQuerier{
		valuesByTenant: map[string][]string{"t1": values, "t2": values, "t3": values},
		limits:         limits,
	}
	q := NewQueryable(upstream, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
	h := querier.SearchLabelNamesHandler(q, querier.Config{ExperimentalSearchAPIEnabled: true}, limits)

	for _, limit := range []string{"0", "10"} {
		t.Run("limit="+limit, func(t *testing.T) {
			upstream.mu.Lock()
			upstream.hintsLimits = map[string]int{}
			upstream.mu.Unlock()

			r := httptest.NewRequest(http.MethodGet, "/api/v1/search/label_names?search[]=x&fuzz_alg=substring&limit="+limit, nil)
			r = r.WithContext(user.InjectOrgID(t.Context(), "t1|t2|t3"))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			upstream.mu.Lock()
			defer upstream.mu.Unlock()
			assert.Equal(t, map[string]int{"t1": 3, "t2": 3, "t3": 3}, upstream.hintsLimits)
		})
	}
}

func TestMergeQueryable_SearchHandlers_CursorWithUnequalTenantLimits(t *testing.T) {
	// t1 returns at most 2 values and t2 at most 3. A page of xa, xb, xc, xd,
	// xe from the merge would give a cursor after xe, and skip xy.
	limits := validation.MockOverrides(func(_ *validation.Limits, tenantLimits map[string]*validation.Limits) {
		for tenantID, v := range map[string]int{"t1": 2, "t2": 3} {
			l := validation.MockDefaultLimits()
			l.MaxLabelNamesLimit = v
			l.MaxLabelValuesLimit = v
			tenantLimits[tenantID] = l
		}
	})
	upstream := &clampingSearchQuerier{
		valuesByTenant: map[string][]string{"t1": {"xa", "xb", "xy"}, "t2": {"xc", "xd", "xe", "xz"}},
		limits:         limits,
	}
	q := NewQueryable(upstream, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
	cfg := querier.Config{ExperimentalSearchAPIEnabled: true}

	endpoints := []struct {
		path    string
		query   string
		key     string
		handler http.Handler
	}{
		{path: "/api/v1/search/label_names", query: "search[]=x", key: "name", handler: querier.SearchLabelNamesHandler(q, cfg, limits)},
		{path: "/api/v1/search/label_values", query: "label=job&search[]=x", key: "value", handler: querier.SearchLabelValuesHandler(q, cfg, limits)},
		{path: "/api/v1/search/metric_names", query: "search[]=x", key: "name", handler: querier.SearchMetricNamesHandler(q, cfg, limits, log.NewNopLogger())},
	}
	for _, ep := range endpoints {
		// Every substring match scores 1, so score order is value order.
		for _, order := range []string{"asc", "dsc", "score"} {
			t.Run(strings.TrimPrefix(ep.path, "/api/v1/search/")+"/"+order, func(t *testing.T) {
				want := []string{"xa", "xb", "xc", "xd", "xe", "xy", "xz"}
				if order == "dsc" {
					slices.Reverse(want)
				}
				sortParams := "&sort_by=alpha&sort_dir=" + order
				if order == "score" {
					sortParams = "&sort_by=score"
				}
				var got []string
				target := ep.path + "?" + ep.query + "&fuzz_alg=substring&limit=100" + sortParams
				for pages := 1; ; pages++ {
					require.LessOrEqual(t, pages, len(want), "the cursor walk did not end")
					r := httptest.NewRequest(http.MethodGet, target, nil)
					r = r.WithContext(user.InjectOrgID(r.Context(), "t1|t2"))
					w := httptest.NewRecorder()
					ep.handler.ServeHTTP(w, r)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())

					lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
					returned := 0
					var trailer map[string]any
					for i, line := range lines {
						var obj map[string]any
						require.NoError(t, json.Unmarshal([]byte(line), &obj))
						if i == len(lines)-1 {
							trailer = obj
							break
						}
						for _, res := range obj["results"].([]any) {
							got = append(got, res.(map[string]any)[ep.key].(string))
							returned++
						}
					}
					assert.LessOrEqual(t, returned, 2, "a page must not pass the smallest per-tenant limit")
					next, ok := trailer["next_cursor"].(string)
					if !ok {
						break
					}
					target = ep.path + "?cursor=" + url.QueryEscape(next)
				}
				assert.Equal(t, want, got)
			})
		}
	}
}

// TestMergeQueryable_SearchHandlers_ScoreCursorAcrossTenants checks the score
// cursor where the querier merges the scored results of the tenants. A walk
// with limit=2 must give the same results as one page without a limit.
func TestMergeQueryable_SearchHandlers_ScoreCursorAcrossTenants(t *testing.T) {
	limits := validation.MockDefaultOverrides()
	// Both tenants have ab, so the merge must also remove a duplicate.
	upstream := &clampingSearchQuerier{
		valuesByTenant: map[string][]string{"t1": {"a_b", "ab", "bab", "zz"}, "t2": {"aab", "ab", "abab", "xab"}},
		limits:         limits,
	}
	q := NewQueryable(upstream, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
	cfg := querier.Config{ExperimentalSearchAPIEnabled: true}

	endpoints := []struct {
		path    string
		query   string
		key     string
		handler http.Handler
	}{
		{path: "/api/v1/search/label_names", query: "search_expr=ab", key: "name", handler: querier.SearchLabelNamesHandler(q, cfg, limits)},
		{path: "/api/v1/search/label_values", query: "label=job&search_expr=ab", key: "value", handler: querier.SearchLabelValuesHandler(q, cfg, limits)},
		{path: "/api/v1/search/metric_names", query: "search_expr=ab", key: "name", handler: querier.SearchMetricNamesHandler(q, cfg, limits, log.NewNopLogger())},
	}
	for _, ep := range endpoints {
		t.Run(strings.TrimPrefix(ep.path, "/api/v1/search/"), func(t *testing.T) {
			walk := func(target string) ([]map[string]any, int) {
				var records []map[string]any
				for pages := 1; pages <= 10; pages++ {
					r := httptest.NewRequest(http.MethodGet, target, nil)
					r = r.WithContext(user.InjectOrgID(r.Context(), "t1|t2"))
					w := httptest.NewRecorder()
					ep.handler.ServeHTTP(w, r)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())

					lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
					for _, line := range lines[:len(lines)-1] {
						var obj map[string]any
						require.NoError(t, json.Unmarshal([]byte(line), &obj))
						for _, res := range obj["results"].([]any) {
							records = append(records, res.(map[string]any))
						}
					}
					var trailer map[string]any
					require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &trailer))
					require.Equal(t, "success", trailer["status"])
					next, ok := trailer["next_cursor"].(string)
					if !ok {
						return records, pages
					}
					target = ep.path + "?cursor=" + url.QueryEscape(next)
				}
				require.FailNow(t, "the cursor walk did not end")
				return nil, 0
			}

			query := ep.path + "?" + ep.query + "&fuzz_alg=subsequence&sort_by=score&include_score=true"
			want, pages := walk(query + "&limit=0")
			require.Equal(t, 1, pages)
			// The page boundaries must fall both between two scores and
			// between two values of one score.
			scores := map[float64]int{}
			values := map[string]int{}
			for _, r := range want {
				scores[r["score"].(float64)]++
				values[r[ep.key].(string)]++
			}
			require.Greater(t, len(scores), 2, "the values must have more than two scores")
			require.Less(t, len(scores), len(want), "some values must have the same score")
			require.Equal(t, 1, values["ab"], "the merge must return ab once")

			got, pages := walk(query + "&limit=2")

			assert.Equal(t, want, got)
			assert.Equal(t, (len(want)+1)/2, pages)
		})
	}
}

// TestMergeQueryable_SearchHandlers_WarnWhenSmallestTenantLimitLowersPage
// checks that the trailer explains a page that the smallest per-tenant limit
// lowers, also when no source searched that tenant.
func TestMergeQueryable_SearchHandlers_WarnWhenSmallestTenantLimitLowersPage(t *testing.T) {
	limits := validation.MockOverrides(func(_ *validation.Limits, tenantLimits map[string]*validation.Limits) {
		for tenantID, v := range map[string]int{"t1": 2, "t2": 0, "t3": 0} {
			l := validation.MockDefaultLimits()
			l.MaxLabelNamesLimit = v
			l.MaxLabelValuesLimit = v
			tenantLimits[tenantID] = l
		}
	})
	upstream := &clampingSearchQuerier{
		valuesByTenant: map[string][]string{"t1": {"xa", "xb", "xy"}, "t2": {"xc", "xd", "xe"}},
		limits:         limits,
	}
	q := NewQueryable(upstream, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
	cfg := querier.Config{ExperimentalSearchAPIEnabled: true}
	handlerWarning := querier.NewMaxLimitError(10, 2, validation.MaxLabelNamesLimitFlag).Error()

	tests := map[string]struct {
		handler      http.Handler
		target       string
		wantValues   []string
		wantWarnings []string
	}{
		"synthetic tenant ID label": {
			handler:      querier.SearchLabelValuesHandler(q, cfg, limits),
			target:       "/api/v1/search/label_values?label=" + defaultTenantLabel + "&limit=10",
			wantValues:   []string{"t1", "t2"},
			wantWarnings: []string{querier.NewMaxLimitError(10, 2, validation.MaxLabelValuesLimitFlag).Error()},
		},
		"match[] excludes the tenant with the smallest limit": {
			handler:      querier.SearchLabelNamesHandler(q, cfg, limits),
			target:       "/api/v1/search/label_names?search[]=x&fuzz_alg=substring&limit=10&match[]=" + url.QueryEscape(`{`+defaultTenantLabel+`="t2"}`),
			wantValues:   []string{"xc", "xd"},
			wantWarnings: []string{handlerWarning},
		},
		"a source reports the same limit": {
			handler:    querier.SearchLabelNamesHandler(q, cfg, limits),
			target:     "/api/v1/search/label_names?search[]=x&fuzz_alg=substring&limit=10",
			wantValues: []string{"xa", "xb"},
			// clampSearchLimit sets the hints limit to the smallest limit + 1, and t1 clamps it.
			wantWarnings: []string{querier.NewMaxLimitError(3, 2, validation.MaxLabelNamesLimitFlag).Error()},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, tc.target, nil)
			r = r.WithContext(user.InjectOrgID(r.Context(), "t1|t2|t3"))
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
			var values []string
			for _, line := range lines[:len(lines)-1] {
				var batch struct {
					Results []map[string]string `json:"results"`
				}
				require.NoError(t, json.Unmarshal([]byte(line), &batch))
				for _, res := range batch.Results {
					values = append(values, res["name"]+res["value"])
				}
			}
			var trailer struct {
				HasMore  bool     `json:"has_more"`
				Warnings []string `json:"warnings"`
			}
			require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &trailer))
			assert.Equal(t, tc.wantValues, values)
			assert.True(t, trailer.HasMore)
			assert.Equal(t, tc.wantWarnings, trailer.Warnings)
		})
	}
}

// TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_BypassNotInjected
// pins the bypass contract: with bypassWithSingleID=true and a single
// tenant, the synthetic label is NOT injected — the request is forwarded
// to the per-tenant querier, mirroring LabelValues' bypass behaviour.
func TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_BypassNotInjected(t *testing.T) {
	src := &searchableTenantQueryable{}
	q := NewQueryable(src, true, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "only")
	rs := s.SearchLabelValues(ctx, defaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	assert.Empty(t, drainSearchResultSet(t, rs),
		"bypass mode must not inject the synthetic __tenant_id__ value")
	assert.Equal(t, []string{defaultTenantLabel}, src.observedValueNames("only"),
		"bypass mode must forward the request verbatim to the per-tenant querier")
}

// TestMergeQueryable_SearchLabelValues_RetainExistingPrefix_RewritesToIDLabel
// pins the retain-prefix rewrite: when a tenant's series already carry a
// __tenant_id__ label the federation layer exposes those values under
// original___tenant_id__. A SearchLabelValues call on that prefixed name
// must rewrite to the original idLabelName before fanning out, so the
// per-tenant queriers see __tenant_id__ — otherwise they'd be asked for a
// label that doesn't exist in their storage.
func TestMergeQueryable_SearchLabelValues_RetainExistingPrefix_RewritesToIDLabel(t *testing.T) {
	src := &searchableTenantQueryable{
		resultsByTenant: map[string][]storage.SearchResult{
			"t1": {{Value: "real-1", Score: 1.0}},
			"t2": {{Value: "real-2", Score: 1.0}},
		},
	}
	q := NewQueryable(src, false, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())

	querier, err := q.Querier(0, 1000)
	require.NoError(t, err)
	defer querier.Close()
	s := querier.(searcher)

	ctx := user.InjectOrgID(context.Background(), "t1|t2")
	rs := s.SearchLabelValues(ctx, originalDefaultTenantLabel, nil, &storage.SearchHints{OrderBy: storage.OrderByValueAsc})
	defer rs.Close()

	assert.Equal(t, []string{"real-1", "real-2"}, drainSearchResultSet(t, rs))
	for _, id := range []string{"t1", "t2"} {
		assert.Equal(t, []string{defaultTenantLabel}, src.observedValueNames(id),
			"leaf %q must have been asked for %q (rewritten), not %q", id, defaultTenantLabel, originalDefaultTenantLabel)
	}
}

// buildBenchmarkFederationResults generates per-tenant SearchResult slices
// according to dedup ("disjoint", "half", "total"):
//
//   - "disjoint": tenant k holds values [k*N, (k+1)*N); zero overlap.
//   - "half":     adjacent tenants share half their values, rotating around.
//   - "total":    every tenant holds the same N values 0..N-1.
//
// Values are zero-padded so alpha order equals numeric order, matching the
// distributor benchmark fixture.
func buildBenchmarkFederationResults(numTenants, valuesPerTenant int, dedup string) (ids []string, results map[string][]storage.SearchResult) {
	ids = make([]string, 0, numTenants)
	results = make(map[string][]storage.SearchResult, numTenants)
	for k := 0; k < numTenants; k++ {
		id := fmt.Sprintf("t%03d", k)
		ids = append(ids, id)
		out := make([]storage.SearchResult, valuesPerTenant)
		switch dedup {
		case "disjoint":
			base := k * valuesPerTenant
			for i := 0; i < valuesPerTenant; i++ {
				out[i] = storage.SearchResult{Value: fmt.Sprintf("v%09d", base+i), Score: 1.0}
			}
		case "half":
			half := valuesPerTenant / 2
			base := k * half
			for i := 0; i < valuesPerTenant; i++ {
				out[i] = storage.SearchResult{Value: fmt.Sprintf("v%09d", base+i), Score: 1.0}
			}
		case "total":
			for i := 0; i < valuesPerTenant; i++ {
				out[i] = storage.SearchResult{Value: fmt.Sprintf("v%09d", i), Score: 1.0}
			}
		default:
			panic("buildBenchmarkFederationResults: unknown dedup " + dedup)
		}
		results[id] = out
	}
	return ids, results
}

// BenchmarkMergeQueryable_SearchLabelValues exercises the tenant federation
// fan-out for the streaming search label-values path. Sub-cases vary tenant
// count, per-tenant result-set size, and cross-tenant overlap. The
// bypassWithSingleID=true sub-case at tenants=1 pins the single-tenant
// fast path so its cost is visible separately from the multi-tenant merge.
func BenchmarkMergeQueryable_SearchLabelValues(b *testing.B) {
	type benchCase struct {
		tenants         int
		valuesPerTenant int
		dedup           string
		bypassSingle    bool
	}
	cases := []benchCase{
		{1, 1000, "total", true},  // single-tenant bypass fast path
		{1, 1000, "total", false}, // single-tenant via fan-out merge
		{5, 100, "disjoint", false},
		{5, 100, "half", false},
		{5, 100, "total", false},
		{5, 1000, "disjoint", false},
		{5, 1000, "half", false},
		{25, 100, "disjoint", false},
		{25, 100, "half", false},
		{100, 100, "disjoint", false},
		{100, 100, "half", false},
	}

	for _, c := range cases {
		c := c
		_, results := buildBenchmarkFederationResults(c.tenants, c.valuesPerTenant, c.dedup)
		src := &searchableTenantQueryable{resultsByTenant: results}
		q := NewQueryable(src, c.bypassSingle, defaultConcurrency, prometheus.NewRegistry(), log.NewNopLogger())
		querier, err := q.Querier(0, 1000)
		require.NoError(b, err)
		b.Cleanup(func() { _ = querier.Close() })

		s, ok := querier.(searcher)
		require.True(b, ok)

		tenantIDs := make([]string, 0, c.tenants)
		for k := 0; k < c.tenants; k++ {
			tenantIDs = append(tenantIDs, fmt.Sprintf("t%03d", k))
		}
		ctx := user.InjectOrgID(context.Background(), strings.Join(tenantIDs, "|"))
		hints := &storage.SearchHints{OrderBy: storage.OrderByValueAsc, Limit: c.tenants * c.valuesPerTenant}

		name := fmt.Sprintf("tenants=%d/values=%d/dedup=%s/bypass=%t",
			c.tenants, c.valuesPerTenant, c.dedup, c.bypassSingle)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rs := s.SearchLabelValues(ctx, "instance", nil, hints)
				for rs.Next() {
					_ = rs.At()
				}
				if err := rs.Err(); err != nil {
					b.Fatal(err)
				}
				rs.Close()
			}
		})
	}
}
