// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/api/handlers_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage"
	v1 "github.com/prometheus/prometheus/web/api/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/querier"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streaminglabelvalues"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestIndexPageContent(t *testing.T) {
	c := newIndexPageContent("")
	c.AddLinks(defaultWeight, "Some group", []IndexPageLink{
		{Desc: "Some link", Path: "store-gateway/ring"},
		{Dangerous: true, Desc: "Boom!", Path: "store-gateway/boom"},
	})

	h := indexHandler(c)

	req := httptest.NewRequest("GET", "/", nil)
	resp := httptest.NewRecorder()

	h.ServeHTTP(resp, req)

	require.Equal(t, 200, resp.Code)
	require.True(t, strings.Contains(resp.Body.String(), "Some group"))
	require.True(t, strings.Contains(resp.Body.String(), "Some link"))
	require.True(t, strings.Contains(resp.Body.String(), "Dangerous"))
	require.True(t, strings.Contains(resp.Body.String(), "Boom!"))
	require.True(t, strings.Contains(resp.Body.String(), "Dangerous"))
	require.True(t, strings.Contains(resp.Body.String(), "store-gateway/ring"))
	require.True(t, strings.Contains(resp.Body.String(), "store-gateway/boom"))
	require.False(t, strings.Contains(resp.Body.String(), "compactor/ring"))
}

func TestResolveBaseURL(t *testing.T) {
	result := resolveBaseURL("/mimir", "/config")
	require.Equal(t, "/mimir/config", result)

	result = resolveBaseURL("/mimir/", "/config")
	require.Equal(t, "/mimir/config", result)

	result = resolveBaseURL("/mimir", "runtime_config")
	require.Equal(t, "runtime_config", result)
}

type diffConfigMock struct {
	MyInt          int          `yaml:"my_int"`
	MyFloat        float64      `yaml:"my_float"`
	MySlice        []string     `yaml:"my_slice"`
	IgnoredField   func() error `yaml:"-"`
	MyNestedStruct struct {
		MyString      string   `yaml:"my_string"`
		MyBool        bool     `yaml:"my_bool"`
		MyEmptyStruct struct{} `yaml:"my_empty_struct"`
	} `yaml:"my_nested_struct"`
}

func newDefaultDiffConfigMock() *diffConfigMock {
	c := &diffConfigMock{
		MyInt:        666,
		MyFloat:      6.66,
		MySlice:      []string{"value1", "value2"},
		IgnoredField: func() error { return nil },
	}
	c.MyNestedStruct.MyString = "string1"
	return c
}

func TestConfigDiffHandler(t *testing.T) {
	for _, tc := range []struct {
		name               string
		expectedStatusCode int
		expectedBody       string
		actualConfig       func() interface{}
	}{
		{
			name:               "no config parameters overridden",
			expectedStatusCode: 200,
			expectedBody:       "{}\n",
		},
		{
			name: "slice changed",
			actualConfig: func() interface{} {
				c := newDefaultDiffConfigMock()
				c.MySlice = append(c.MySlice, "value3")
				return c
			},
			expectedStatusCode: 200,
			expectedBody: "my_slice:\n" +
				"    - value1\n" +
				"    - value2\n" +
				"    - value3\n",
		},
		{
			name: "string in nested struct changed",
			actualConfig: func() interface{} {
				c := newDefaultDiffConfigMock()
				c.MyNestedStruct.MyString = "string2"
				return c
			},
			expectedStatusCode: 200,
			expectedBody: "my_nested_struct:\n" +
				"    my_string: string2\n",
		},
		{
			name: "bool in nested struct changed",
			actualConfig: func() interface{} {
				c := newDefaultDiffConfigMock()
				c.MyNestedStruct.MyBool = true
				return c
			},
			expectedStatusCode: 200,
			expectedBody: "my_nested_struct:\n" +
				"    my_bool: true\n",
		},
		{
			name: "test invalid input",
			actualConfig: func() interface{} {
				c := "x"
				return &c
			},
			expectedStatusCode: 500,
			expectedBody: "yaml: unmarshal errors:\n" +
				"  line 1: cannot unmarshal !!str `x` into map[string]interface {}\n",
		},
	} {
		defaultCfg := newDefaultDiffConfigMock()
		t.Run(tc.name, func(t *testing.T) {

			var actualCfg interface{}
			if tc.actualConfig != nil {
				actualCfg = tc.actualConfig()
			} else {
				actualCfg = newDefaultDiffConfigMock()
			}

			req := httptest.NewRequest("GET", "http://localhost/config?mode=diff", nil)
			w := httptest.NewRecorder()

			h := DefaultConfigHandler(actualCfg, defaultCfg)
			h(w, req)
			resp := w.Result()
			assert.Equal(t, tc.expectedStatusCode, resp.StatusCode)

			body, err := io.ReadAll(resp.Body)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedBody, string(body))
		})
	}
}

func TestConfigOverrideHandler(t *testing.T) {
	cfg := &Config{
		CustomConfigHandler: func(_ interface{}, _ interface{}) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				_, err := w.Write([]byte("config"))
				assert.NoError(t, err)
			}
		},
	}

	req := httptest.NewRequest("GET", "http://localhost/config", nil)
	w := httptest.NewRecorder()

	h := cfg.configHandler(
		struct{ name string }{name: "actual"},
		struct{ name string }{name: "default"},
	)
	h(w, req)
	resp := w.Result()
	assert.Equal(t, 200, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	assert.NoError(t, err)
	assert.Equal(t, []byte("config"), body)
}

type metadataRangeTestQueryable struct {
	storage.SampleAndChunkQueryable
	called     bool
	mint, maxt int64
}

func (q *metadataRangeTestQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	q.called, q.mint, q.maxt = true, mint, maxt
	return &storage.MockQuerier{SelectMockFunction: func(bool, *storage.SelectHints, ...*labels.Matcher) storage.SeriesSet {
		return storage.EmptySeriesSet()
	}}, nil
}

func TestQuerierHandler_MetadataDefaultTimeRange(t *testing.T) {
	for _, tc := range []struct{ method, endpoint string }{
		{http.MethodGet, "labels"},
		{http.MethodPost, "labels"},
		{http.MethodGet, "label/job/values"},
		{http.MethodGet, "series"},
		{http.MethodPost, "series"},
	} {
		for _, limit := range []time.Duration{0, time.Hour} {
			t.Run(fmt.Sprintf("%s %s, limit %s", tc.method, tc.endpoint, limit), func(t *testing.T) {
				var cfg querier.Config
				flagext.DefaultValues(&cfg)
				limits := validation.MockOverrides(func(defaults *validation.Limits, _ map[string]*validation.Limits) {
					defaults.MetadataDefaultTimeRange = model.Duration(limit)
				})
				queryable := &metadataRangeTestQueryable{}
				reg := prometheus.NewRegistry()
				handler := NewQuerierHandler(Config{ServerPrefix: "/mimir", PrometheusHTTPPrefix: "/prometheus"}, cfg, queryable, nil, nil, nil, nil, querier.NewRequestMetrics(reg), reg, log.NewNopLogger(), limits, &propagation.NoopExtractor{}, nil, nil)

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, costTestRequest(t, tc.method, tc.endpoint, url.Values{"match[]": {`{__name__="up"}`}, "end": {"10800"}}))
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

				var response struct {
					Status   string   `json:"status"`
					Warnings []string `json:"warnings"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
				require.Equal(t, "success", response.Status)
				require.True(t, queryable.called)
				require.Equal(t, (3 * time.Hour).Milliseconds(), queryable.maxt)
				if limit == 0 {
					require.Equal(t, v1.MinTime.UnixMilli(), queryable.mint)
					require.Empty(t, response.Warnings)
				} else {
					require.Equal(t, (2 * time.Hour).Milliseconds(), queryable.mint)
					require.Equal(t, []string{"start or end not given, applied a default: start=1970-01-01T02:00:00Z, end=1970-01-01T03:00:00Z"}, response.Warnings)
				}
			})
		}
	}
}

type searchMetadataTestDistributor struct {
	// Distributor is nil: the test calls only the methods below.
	Distributor
	params        *streaminglabelvalues.Params
	metadataNames []string
}

func (d *searchMetadataTestDistributor) SearchMetricsMetadata(_ context.Context, params *streaminglabelvalues.Params, _ *storage.SearchHints) storage.SearchResultSet {
	d.params = params
	return storage.NewSearchResultSetFromSlice([]storage.SearchResult{{Value: "requests_total", Score: 1}}, nil)
}

func (d *searchMetadataTestDistributor) MetricsMetadata(_ context.Context, req *client.MetricsMetadataRequest) ([]scrape.MetricMetadata, error) {
	d.metadataNames = req.MetricNames
	return []scrape.MetricMetadata{{MetricFamily: "requests_total", Type: model.MetricTypeCounter, Help: "Total requests.", Unit: "requests"}}, nil
}

func TestQuerierHandler_SearchMetadataRoute(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		t.Run(method, func(t *testing.T) {
			var cfg querier.Config
			flagext.DefaultValues(&cfg)
			cfg.ExperimentalSearchAPIEnabled = true
			dist := &searchMetadataTestDistributor{}
			reg := prometheus.NewRegistry()
			handler := NewQuerierHandler(Config{ServerPrefix: "/mimir", PrometheusHTTPPrefix: "/prometheus"}, cfg, &metadataRangeTestQueryable{}, nil, nil, nil, dist, querier.NewRequestMetrics(reg), reg, log.NewNopLogger(), validation.MockDefaultOverrides(), &propagation.NoopExtractor{}, nil, nil)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, costTestRequest(t, method, "search/metadata", url.Values{"search": {"requests"}}))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.NotNil(t, dist.params)
			require.Equal(t, "requests", dist.params.Expression())
			require.Equal(t, []string{"requests_total"}, dist.metadataNames)
			require.Equal(t, `{"results":[{"name":"requests_total","type":"counter","help":"Total requests.","unit":"requests"}]}`+"\n"+
				`{"status":"success","has_more":false,"returned":1}`+"\n", rec.Body.String())
		})
	}
}

// labelsChargingQuerier returns series whose labels are charged to the memory tracker in the context
// one at a time, as each series is read, like the store-gateway client does as batches of series arrive.
type labelsChargingQuerier struct {
	storage.Querier
	series []storage.Series
}

func (q labelsChargingQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	tracker, err := limiter.MemoryConsumptionTrackerFromContext(ctx)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	return &labelsChargingSeriesSet{SeriesSet: series.NewConcreteSeriesSetFromUnsortedSeries(q.series), tracker: tracker}
}

func (q labelsChargingQuerier) Close() error { return nil }

type labelsChargingSeriesSet struct {
	storage.SeriesSet
	tracker *limiter.MemoryConsumptionTracker
	err     error
}

func (s *labelsChargingSeriesSet) Next() bool {
	if s.err != nil || !s.SeriesSet.Next() {
		return false
	}
	if err := s.tracker.IncreaseMemoryConsumptionForLabels(s.SeriesSet.At().Labels()); err != nil {
		s.err = err
		return false
	}
	return true
}

func (s *labelsChargingSeriesSet) Err() error {
	if s.err != nil {
		return s.err
	}
	return s.SeriesSet.Err()
}

type staticMemoryLimitProvider uint64

func (p staticMemoryLimitProvider) GetMaxEstimatedMemoryConsumptionPerQuery(context.Context) (uint64, error) {
	return uint64(p), nil
}

func TestQuerierHandler_MemoryConsumptionLimit(t *testing.T) {
	var inputSeries []storage.Series
	for i := 0; i < 10; i++ {
		inputSeries = append(inputSeries, series.NewConcreteSeries(labels.FromStrings(model.MetricNameLabel, "up", "instance", strconv.Itoa(i)), nil, nil))
	}
	// The limit fits the labels of two series, but not of all of them. The /series handler and sampled /read responses keep
	// every series until they respond, so the request must exceed the limit even though the series are read one at a time.
	limit := staticMemoryLimitProvider(2 * inputSeries[0].Labels().ByteSize())
	limitErr := limiter.NewMaxEstimatedMemoryConsumptionPerQueryLimitError(uint64(limit)).Error()

	endpoints := map[string]struct {
		newRequest     func(t *testing.T) *http.Request
		rejectedStatus int
		// parseResponse returns the number of series in a successful response, or the error message otherwise.
		parseResponse func(t *testing.T, recorder *httptest.ResponseRecorder) (int, string)
	}{
		"series": {
			newRequest: func(*testing.T) *http.Request {
				return httptest.NewRequest(http.MethodGet, `/api/v1/series?match[]={__name__="up"}`, nil)
			},
			rejectedStatus: http.StatusUnprocessableEntity,
			parseResponse: func(t *testing.T, recorder *httptest.ResponseRecorder) (int, string) {
				var resp struct {
					ErrorType string            `json:"errorType"`
					Error     string            `json:"error"`
					Data      []json.RawMessage `json:"data"`
				}
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &resp))
				if resp.Error != "" {
					require.Equal(t, "execution", resp.ErrorType)
				}
				return len(resp.Data), resp.Error
			},
		},
		"sampled remote read": {
			newRequest: func(t *testing.T) *http.Request {
				body, err := proto.Marshal(&prompb.ReadRequest{Queries: []*prompb.Query{{
					StartTimestampMs: 1,
					EndTimestampMs:   10,
					Matchers:         []*prompb.LabelMatcher{{Type: prompb.LabelMatcher_EQ, Name: model.MetricNameLabel, Value: "up"}},
				}}})
				require.NoError(t, err)
				return httptest.NewRequest(http.MethodPost, "/api/v1/read", bytes.NewReader(snappy.Encode(nil, body)))
			},
			rejectedStatus: http.StatusBadRequest,
			parseResponse: func(t *testing.T, recorder *httptest.ResponseRecorder) (int, string) {
				if recorder.Code != http.StatusOK {
					return 0, strings.TrimSuffix(recorder.Body.String(), "\n")
				}
				body, err := snappy.Decode(nil, recorder.Body.Bytes())
				require.NoError(t, err)
				var resp prompb.ReadResponse
				require.NoError(t, proto.Unmarshal(body, &resp))
				require.Len(t, resp.Results, 1)
				return len(resp.Results[0].Timeseries), ""
			},
		},
	}

	modes := map[string]struct {
		mode         string
		expectReject bool
	}{
		"disabled": {mode: limiter.MemoryLimitModeDisabled},
		"dry-run":  {mode: limiter.MemoryLimitModeDryRun},
		"enabled":  {mode: limiter.MemoryLimitModeEnabled, expectReject: true},
	}

	for endpointName, endpoint := range endpoints {
		for modeName, tc := range modes {
			t.Run(endpointName+"/"+modeName, func(t *testing.T) {
				reg := prometheus.NewPedanticRegistry()
				queryable := querier.NewSampleAndChunkQueryable(querier.NewMemoryTrackingQueryable(
					storage.QueryableFunc(func(int64, int64) (storage.Querier, error) {
						return labelsChargingQuerier{series: inputSeries}, nil
					}),
					reg,
				))
				querierCfg := querier.Config{MemoryConsumptionLimitForSeriesAndRemoteRead: tc.mode}
				overrides := validation.NewOverrides(validation.Limits{}, nil)

				handler := NewQuerierHandler(
					Config{}, querierCfg, queryable, nil, nil, nil, nil,
					querier.NewRequestMetrics(reg), reg, log.NewNopLogger(), overrides, &propagation.MultiExtractor{},
					limiter.NewInflightMemoryConsumptionTracker(reg, promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_rejected_total"})), limit,
				)

				req := endpoint.newRequest(t)
				req = req.WithContext(user.InjectOrgID(req.Context(), "test"))
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, req)

				seriesCount, errMsg := endpoint.parseResponse(t, recorder)
				if tc.expectReject {
					require.Equal(t, endpoint.rejectedStatus, recorder.Code, recorder.Body.String())
					require.Equal(t, limitErr, errMsg)
				} else {
					require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
					require.Empty(t, errMsg)
					require.Equal(t, len(inputSeries), seriesCount)
				}
			})
		}
	}
}
