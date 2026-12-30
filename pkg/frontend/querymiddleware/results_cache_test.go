// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/queryrange/results_cache_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package querymiddleware

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/types"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/streamingpromql/requestoptions"
)

func TestResultsCacheConfig_Validate(t *testing.T) {
	tests := map[string]struct {
		cfg      ResultsCacheConfig
		expected error
	}{
		"should pass with default config": {
			cfg: func() ResultsCacheConfig {
				cfg := ResultsCacheConfig{}
				flagext.DefaultValues(&cfg)

				return cfg
			}(),
		},
		"should pass with memcached backend": {
			cfg: func() ResultsCacheConfig {
				cfg := ResultsCacheConfig{}
				flagext.DefaultValues(&cfg)

				cfg.Backend = cache.BackendMemcached
				cfg.Memcached.Addresses = []string{"localhost"}

				return cfg
			}(),
		},
		"should fail with invalid memcached config": {
			cfg: func() ResultsCacheConfig {
				cfg := ResultsCacheConfig{}
				flagext.DefaultValues(&cfg)

				cfg.Backend = cache.BackendMemcached
				cfg.Memcached.Addresses = []string{}

				return cfg
			}(),
			expected: cache.ErrNoMemcachedAddresses,
		},
		"should fail with unsupported backend": {
			cfg: func() ResultsCacheConfig {
				cfg := ResultsCacheConfig{}
				flagext.DefaultValues(&cfg)

				cfg.Backend = "unsupported"

				return cfg
			}(),
			expected: errUnsupportedBackend,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			if testData.expected != nil {
				assert.ErrorIs(t, testData.cfg.Validate(), testData.expected)
			} else {
				assert.NoError(t, testData.cfg.Validate())
			}
		})
	}
}

func mkAPIResponse(start, end, step int64) *PrometheusResponse {
	var samples []mimirpb.FloatSample
	for i := start; i <= end; i += step {
		samples = append(samples, mimirpb.FloatSample{
			TimestampMs: i,
			Value:       float64(i),
		})
	}

	return &PrometheusResponse{
		Status: statusSuccess,
		Data: &PrometheusData{
			ResultType: matrix,
			Result: []SampleStream{
				{
					Labels: []mimirpb.LabelAdapter{
						{Name: "foo", Value: "bar"},
					},
					Samples: samples,
				},
			},
		},
	}
}

func mkExtent(start, end int64) Extent {
	return mkExtentWithStepAndQueryTime(start, end, 10, 0)
}

func mkExtentWithStepAndQueryTime(start, end, step, queryTime int64) Extent {
	res := mkAPIResponse(start, end, step)
	marshalled, err := types.MarshalAny(res)
	if err != nil {
		panic(err)
	}
	return Extent{
		Start:            start,
		End:              end,
		Response:         marshalled,
		QueryTimestampMs: queryTime,
	}
}

func TestIsRequestCachable(t *testing.T) {
	maxCacheTime := int64(150 * 1000)

	for _, tc := range []struct {
		name                      string
		request                   MetricsQueryRequest
		expected                  bool
		expectedNotCachableReason string
		cacheStepUnaligned        bool
	}{
		// @ modifier on vector selectors.
		{
			name:     "@ modifier on vector selector, before end, before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ 123"), end: 125000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on vector selector, after end, before maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ 127"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on vector selector, before end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ 151"), end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on vector selector, after end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ 151"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:     "@ modifier on vector selector with start() before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ start()"), start: 100000, end: 200000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on vector selector with end() after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric @ end()"), start: 100000, end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		// @ modifier on matrix selectors.
		{
			name:     "@ modifier on matrix selector, before end, before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ 123)"), end: 125000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on matrix selector, after end, before maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ 127)"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on matrix selector, before end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ 151)"), end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on matrix selector, after end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ 151)"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:     "@ modifier on matrix selector with start() before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ start())"), start: 100000, end: 200000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on matrix selector with end() after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "rate(metric[5m] @ end())"), start: 100000, end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		// @ modifier on subqueries.
		{
			name:     "@ modifier on subqueries, before end, before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ 123)"), end: 125000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on subqueries, after end, before maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ 127)"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on subqueries, before end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ 151)"), end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:                      "@ modifier on subqueries, after end, after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ 151)"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		{
			name:     "@ modifier on subqueries with start() before maxCacheTime",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ start())"), start: 100000, end: 200000, step: 5},
			expected: true,
		},
		{
			name:                      "@ modifier on subqueries with end() after maxCacheTime",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] @ end())"), start: 100000, end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		// offset modifier on vector selectors.
		{
			name:     "positive offset on vector selector",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric offset 1ms"), end: 200000, step: 5},
			expected: true,
		},
		{
			name:                      "negative offset on vector selector",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "metric offset -1ms"), end: 125000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		// offset modifier on subqueries.
		{
			name:     "positive offset on subqueries",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] offset 1ms)"), start: 100000, end: 200000, step: 5},
			expected: true,
		},
		{
			name:                      "negative offset on subqueries",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "sum_over_time(rate(metric[1m])[10m:1m] offset -1ms)"), start: 100000, end: 200000, step: 5},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonModifiersNotCachable,
		},
		// On step aligned and non-aligned requests
		{
			name:     "request that is step aligned",
			request:  &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "query"), start: 100000, end: 200000, step: 10},
			expected: true,
		},
		{
			name:                      "request that is NOT step aligned, with cacheStepUnaligned=false",
			request:                   &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "query"), start: 100000, end: 200000, step: 3},
			expected:                  false,
			expectedNotCachableReason: splitandcache.NotCachableReasonUnalignedTimeRange,
			cacheStepUnaligned:        false,
		},
		{
			name:               "request that is NOT step aligned",
			request:            &PrometheusRangeQueryRequest{queryExpr: parseQuery(t, "query"), start: 100000, end: 200000, step: 3},
			expected:           true,
			cacheStepUnaligned: true,
		},
	} {
		{
			t.Run(tc.name, func(t *testing.T) {
				cachable, reason := isRequestCachable(tc.request, maxCacheTime, tc.cacheStepUnaligned, log.NewNopLogger())
				require.Equal(t, tc.expected, cachable)
				if !cachable {
					require.Equal(t, tc.expectedNotCachableReason, reason)
				} else {
					require.Empty(t, reason)
				}
			})
		}
	}
}

func TestResponseHeadersAllowCaching(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response Response
		expected bool
	}{
		// Tests only for the Cache-Control header
		{
			name: "does not contain the cacheControl header",
			response: Response(&PrometheusResponse{
				Headers: []*PrometheusHeader{
					{
						Name:   "meaninglessheader",
						Values: []string{},
					},
				},
			}),
			expected: true,
		},
		{
			name: "does contain the cacheControl header which has the value",
			response: Response(&PrometheusResponse{
				Headers: []*PrometheusHeader{
					{
						Name:   requestoptions.CacheControlHeader,
						Values: []string{requestoptions.NoStoreValue},
					},
				},
			}),
			expected: false,
		},
		{
			name: "cacheControl header contains extra values but still good",
			response: Response(&PrometheusResponse{
				Headers: []*PrometheusHeader{
					{
						Name:   requestoptions.CacheControlHeader,
						Values: []string{"foo", requestoptions.NoStoreValue},
					},
				},
			}),
			expected: false,
		},
		{
			name:     "broken response",
			response: Response(&PrometheusResponse{}),
			expected: true,
		},
		{
			name: "nil headers",
			response: Response(&PrometheusResponse{
				Headers: []*PrometheusHeader{nil},
			}),
			expected: true,
		},
		{
			name: "had cacheControl header but no values",
			response: Response(&PrometheusResponse{
				Headers: []*PrometheusHeader{{Name: requestoptions.CacheControlHeader}},
			}),
			expected: true,
		},
	} {
		{
			t.Run(tc.name, func(t *testing.T) {
				ret := responseHeadersAllowCaching(tc.response)
				require.Equal(t, tc.expected, ret)
			})
		}
	}
}

func TestPartitionCacheExtents(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		input                  MetricsQueryRequest
		prevCachedResponse     []Extent
		expectedRequests       []MetricsQueryRequest
		expectedCachedResponse []Response
	}{
		{
			name: "Test a complete hit.",
			input: &PrometheusRangeQueryRequest{
				start: 0,
				end:   100,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(0, 100),
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(0, 100, 10),
			},
		},

		{
			name: "Test with a complete miss.",
			input: &PrometheusRangeQueryRequest{
				start: 0,
				end:   100,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(110, 210),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{
					start: 0,
					end:   100,
					step:  10,
					minT:  0,
					maxT:  100,
				},
			},
		},
		{
			name: "Test a partial hit.",
			input: &PrometheusRangeQueryRequest{
				start: 0,
				end:   100,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(50, 100),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{
					start: 0,
					end:   50,
					step:  10,
					minT:  0,
					maxT:  50,
				},
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(50, 100, 10),
			},
		},
		{
			name: "Test multiple partial hits.",
			input: &PrometheusRangeQueryRequest{
				start: 100,
				end:   200,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(50, 120),
				mkExtent(160, 250),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{
					start: 120,
					end:   160,
					step:  10,
					minT:  120,
					maxT:  160,
				},
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(100, 120, 10),
				mkAPIResponse(160, 200, 10),
			},
		},
		{
			name: "Partial hits with tiny gap.",
			input: &PrometheusRangeQueryRequest{
				start: 100,
				end:   160,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(50, 120),
				mkExtent(122, 130),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{
					start: 120,
					end:   160,
					step:  10,
					minT:  120,
					maxT:  160,
				},
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(100, 120, 10),
			},
		},
		{
			name: "Extent is outside the range and the request has a single step (same start and end).",
			input: &PrometheusRangeQueryRequest{
				start: 100,
				end:   100,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(50, 90),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{
					start: 100,
					end:   100,
					step:  10,
				},
			},
		},
		{
			name: "Test when hit has a large step and only a single sample extent.",
			// If there is a only a single sample in the split interval, start and end will be the same.
			input: &PrometheusRangeQueryRequest{
				start: 100,
				end:   100,
				step:  10,
			},
			prevCachedResponse: []Extent{
				mkExtent(100, 100),
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(100, 105, 10),
			},
		},

		{
			name: "Start time of all requests must have the same offset into the step.",
			input: &PrometheusRangeQueryRequest{
				start: 123, // 123 % 33 = 24
				end:   1000,
				step:  33,
			},
			prevCachedResponse: []Extent{
				// 486 is equal to input.Start + N * input.Step (for integer N)
				// 625 is not equal to input.Start + N * input.Step for any integer N.
				mkExtentWithStepAndQueryTime(486, 625, 33, time.Now().UnixMilli()),
			},
			expectedCachedResponse: []Response{
				mkAPIResponse(486, 625, 33),
			},
			expectedRequests: []MetricsQueryRequest{
				&PrometheusRangeQueryRequest{start: 123, end: 486, step: 33, minT: 123, maxT: 486},
				&PrometheusRangeQueryRequest{
					start: 651,  // next number after 625 (end of extent) such that it is equal to input.Start + N * input.Step.
					end:   1000, // until the end
					step:  33,   // unchanged
					minT:  651,
					maxT:  1000,
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			extractor := PrometheusResponseExtractor{}
			minCacheExtent := int64(10)

			reqs, resps, err := partitionCacheExtents(tc.input, tc.prevCachedResponse, minCacheExtent, extractor)
			require.Nil(t, err)
			require.Equal(t, tc.expectedRequests, reqs)
			require.Equal(t, tc.expectedCachedResponse, resps)

			for _, req := range reqs {
				assert.Equal(t, tc.input.GetStep(), req.GetStep())
				assert.Equal(t, tc.input.GetStart()%tc.input.GetStep(), req.GetStart()%req.GetStep())
			}
		})
	}
}

func TestDefaultSplitter_QueryRequest(t *testing.T) {
	t.Parallel()
	codec := newTestCodec()
	defaultLookbackDelta := 10 * time.Minute
	codec.lookbackDelta = defaultLookbackDelta

	ctx := context.Background()

	tests := []struct {
		name     string
		r        MetricsQueryRequest
		interval time.Duration
		want     string
	}{
		{"0", &PrometheusRangeQueryRequest{start: 0, step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 30 * time.Minute, "fake:foo:10:0"},
		{"<30m", &PrometheusRangeQueryRequest{start: toMs(10 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 30 * time.Minute, "fake:foo:10:0"},
		{"30m", &PrometheusRangeQueryRequest{start: toMs(30 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 30 * time.Minute, "fake:foo:10:1"},
		{"91m", &PrometheusRangeQueryRequest{start: toMs(91 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 30 * time.Minute, "fake:foo:10:3"},
		{"91m_5ms", &PrometheusRangeQueryRequest{start: toMs(91 * time.Minute), step: 5 * time.Minute.Milliseconds(), queryExpr: parseQuery(t, "foo"), lookbackDelta: defaultLookbackDelta}, 30 * time.Minute, "fake:foo:300000:3:60000"},
		{"0", &PrometheusRangeQueryRequest{start: 0, step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 24 * time.Hour, "fake:foo:10:0"},
		{"<1d", &PrometheusRangeQueryRequest{start: toMs(22 * time.Hour), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 24 * time.Hour, "fake:foo:10:0"},
		{"4d", &PrometheusRangeQueryRequest{start: toMs(4 * 24 * time.Hour), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 24 * time.Hour, "fake:foo:10:4"},
		{"3d5h", &PrometheusRangeQueryRequest{start: toMs(77 * time.Hour), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta}, 24 * time.Hour, "fake:foo:10:3"},
		{"1111m", &PrometheusRangeQueryRequest{start: 1111 * time.Minute.Milliseconds(), step: 10 * time.Minute.Milliseconds(), queryExpr: parseQuery(t, "foo"), lookbackDelta: defaultLookbackDelta}, 1 * time.Hour, "fake:foo:600000:18:60000"},
		{"30m with non-default lookback delta", &PrometheusRangeQueryRequest{start: toMs(30 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: 3 * time.Minute}, 30 * time.Minute, "fake:foo:10:1:0:3m0s"},
		{"91m_5ms with non-default lookback delta", &PrometheusRangeQueryRequest{start: toMs(91 * time.Minute), step: 5 * time.Minute.Milliseconds(), queryExpr: parseQuery(t, "foo"), lookbackDelta: 3 * time.Minute}, 30 * time.Minute, "fake:foo:300000:3:60000:3m0s"},
		// The start timestamps override changes the result, so it must be part of the key. An unset override keeps the original key.
		{"30m with start timestamps enabled", &PrometheusRangeQueryRequest{start: toMs(30 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta, useStartTimestamps: new(true)}, 30 * time.Minute, "fake:foo:10:1:st=true"},
		{"30m with start timestamps disabled", &PrometheusRangeQueryRequest{start: toMs(30 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: defaultLookbackDelta, useStartTimestamps: new(false)}, 30 * time.Minute, "fake:foo:10:1:st=false"},
		{"91m_5ms with start timestamps enabled", &PrometheusRangeQueryRequest{start: toMs(91 * time.Minute), step: 5 * time.Minute.Milliseconds(), queryExpr: parseQuery(t, "foo"), lookbackDelta: defaultLookbackDelta, useStartTimestamps: new(true)}, 30 * time.Minute, "fake:foo:300000:3:60000:st=true"},
		{"30m with non-default lookback delta and start timestamps enabled", &PrometheusRangeQueryRequest{start: toMs(30 * time.Minute), step: 10, queryExpr: parseQuery(t, "foo{}"), lookbackDelta: 3 * time.Minute, useStartTimestamps: new(true)}, 30 * time.Minute, "fake:foo:10:1:0:3m0s:st=true"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s - %s", tt.name, tt.interval), func(t *testing.T) {
			cacheKeyGenerator := NewDefaultCacheKeyGenerator(codec, tt.interval)

			if got := cacheKeyGenerator.QueryRequest(ctx, "fake", tt.r); got != tt.want {
				t.Errorf("generateKey() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDefaultCacheKeyGenerator_QueryRequestError(t *testing.T) {
	tests := map[string]struct {
		r    MetricsQueryRequest
		want string
	}{
		"range query": {&PrometheusRangeQueryRequest{start: 100, end: 200, step: 10, queryExpr: parseQuery(t, "foo")}, "EC:fake:foo:100:200:10"},
		"range query with start timestamps enabled":  {&PrometheusRangeQueryRequest{start: 100, end: 200, step: 10, queryExpr: parseQuery(t, "foo"), useStartTimestamps: new(true)}, "EC:fake:foo:100:200:10:st=true"},
		"range query with start timestamps disabled": {&PrometheusRangeQueryRequest{start: 100, end: 200, step: 10, queryExpr: parseQuery(t, "foo"), useStartTimestamps: new(false)}, "EC:fake:foo:100:200:10:st=false"},
		"instant query": {&PrometheusInstantQueryRequest{time: 100, queryExpr: parseQuery(t, "foo")}, "EC:fake:foo:0:0:0"},
		"instant query with start timestamps enabled":  {&PrometheusInstantQueryRequest{time: 100, queryExpr: parseQuery(t, "foo"), useStartTimestamps: new(true)}, "EC:fake:foo:0:0:0:st=true"},
		"instant query with start timestamps disabled": {&PrometheusInstantQueryRequest{time: 100, queryExpr: parseQuery(t, "foo"), useStartTimestamps: new(false)}, "EC:fake:foo:0:0:0:st=false"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cacheKeyGenerator := NewDefaultCacheKeyGenerator(newTestCodec(), time.Minute)
			require.Equal(t, tt.want, cacheKeyGenerator.QueryRequestError(t.Context(), "fake", tt.r))
		})
	}
}

func TestMergeCacheExtentsForRequest(t *testing.T) {
	ctx := context.Background()
	merger := &Codec{}

	tests := []struct {
		name            string
		extents         []Extent
		request         MetricsQueryRequest
		expectedExtents []Extent
	}{
		{
			name:    "Single extent - one extent returned",
			extents: []Extent{mkExtentWithStepAndQueryTime(100, 200, 10, 0)},
			request: &PrometheusRangeQueryRequest{start: 100, end: 200, step: 10},
			expectedExtents: []Extent{
				mkExtentWithStepAndQueryTime(100, 200, 10, 0),
			},
		},
		{
			name: "Two extents separated by gap - two extents returned",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(100, 200, 10, 0),
				mkExtentWithStepAndQueryTime(220, 300, 10, 0),
			},
			request: &PrometheusRangeQueryRequest{start: 100, end: 300, step: 10},
			expectedExtents: []Extent{
				mkExtentWithStepAndQueryTime(100, 200, 10, 0),
				mkExtentWithStepAndQueryTime(220, 300, 10, 0),
			},
		},
		{
			name: "Two extents with overlap - extents are merged",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(100, 250, 10, 0),
				mkExtentWithStepAndQueryTime(200, 300, 10, 0),
			},
			request: &PrometheusRangeQueryRequest{start: 100, end: 300, step: 10},
			expectedExtents: []Extent{
				mkExtentWithStepAndQueryTime(100, 300, 10, 0),
			},
		},
		{
			name: "Two extents with overlap within a step - extents are merged",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(100, 200, 10, 0),
				mkExtentWithStepAndQueryTime(210, 300, 10, 0),
			},
			request: &PrometheusRangeQueryRequest{start: 100, end: 300, step: 10},
			expectedExtents: []Extent{
				mkExtentWithStepAndQueryTime(100, 300, 10, 0),
			},
		},
		{
			name: "Zero length within a step range from base extent - merged with base extent",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(100, 200, 10, 0),
				mkExtentWithStepAndQueryTime(210, 210, 10, 0),
			},
			request: &PrometheusRangeQueryRequest{start: 100, end: 300, step: 10},
			expectedExtents: []Extent{
				mkExtentWithStepAndQueryTime(100, 210, 10, 0),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err := mergeCacheExtentsForRequest(ctx, tc.request, merger, tc.extents)
			require.NoError(t, err)

			assert.Equal(t, len(tc.expectedExtents), len(result), "got %d extents, want %d", len(result), len(tc.expectedExtents))
			for i, expected := range tc.expectedExtents {
				assert.Equal(t, expected.Start, result[i].Start, "extent %d start: got %d, want %d", i, result[i].Start, expected.Start)
				assert.Equal(t, expected.End, result[i].End, "extent %d end: got %d, want %d", i, result[i].End, expected.End)
			}
		})
	}
}

func TestFilterRecentCacheExtents(t *testing.T) {
	// step align now to avoid flaky tests, non-step aligned time ranges are not cached anyway
	now := time.Now()
	step := int64(10)
	now = time.UnixMilli((now.UnixMilli() / step) * step)

	maxFreshness := time.Minute * 30

	tests := []struct {
		name    string
		extents []Extent
		// Test behavior of truncation, not the exact time range to not to mess with the time mocking
		shouldTruncate []bool
	}{
		{
			name: "Half of the extent overlaps with max freshness period - truncated",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(now.Add(-1*time.Hour).UnixMilli(), now.UnixMilli(), 1000, 0)},
			shouldTruncate: []bool{true},
		},
		{
			name: "Extent doesn't overlap with max freshness period - unchanged",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(now.Add(-3*time.Hour).UnixMilli(), now.Add(-2*time.Hour).UnixMilli(), 1000, 0),
			},
			shouldTruncate: []bool{false},
		},
		{
			name: "Two extents, one overlapping with max freshness period - one extent truncated",
			extents: []Extent{
				mkExtentWithStepAndQueryTime(now.Add(-3*time.Hour).UnixMilli(), now.Add(-2*time.Hour).UnixMilli(), 1000, 0),
				mkExtentWithStepAndQueryTime(now.Add(-2*time.Hour).UnixMilli(), now.UnixMilli(), 1000, 0),
			},
			shouldTruncate: []bool{false, true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			extractor := PrometheusResponseExtractor{}
			req := &PrometheusRangeQueryRequest{
				start: now.Add(-24 * time.Hour).UnixMilli(),
				end:   now.UnixMilli(),
				step:  step,
			}

			// Store original end times to check truncation
			originalEnds := make([]int64, len(tc.extents))
			for i := range tc.extents {
				originalEnds[i] = tc.extents[i].End
			}

			result, err := filterRecentCacheExtents(req, maxFreshness, extractor, tc.extents)
			require.NoError(t, err)
			require.Equal(t, len(tc.shouldTruncate), len(result))

			for i := range result {
				if tc.shouldTruncate[i] {
					assert.Less(t, result[i].End, originalEnds[i], "Extent %d should be truncated", i)
				} else {
					assert.Equal(t, originalEnds[i], result[i].End, "Extent %d should not be truncated", i)
				}
			}
		})
	}
}

func toMs(t time.Duration) int64 {
	return int64(t / time.Millisecond)
}

func TestResultsCacheEnabledByOption(t *testing.T) {
	tests := []struct {
		name               string
		useStartTimestamps *bool
		cacheDisabled      bool
		expected           bool
	}{
		{name: "absent option", expected: true},
		{name: "disabled option", useStartTimestamps: new(false), expected: true},
		{name: "enabled option", useStartTimestamps: new(true), expected: true},
		{name: "caching disabled with absent option", cacheDisabled: true},
		{name: "caching disabled with disabled option", useStartTimestamps: new(false), cacheDisabled: true},
		{name: "caching disabled with enabled option", useStartTimestamps: new(true), cacheDisabled: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &PrometheusRangeQueryRequest{
				useStartTimestamps: tc.useStartTimestamps,
				options:            requestoptions.Options{CacheDisabled: tc.cacheDisabled},
			}
			require.Equal(t, tc.expected, resultsCacheEnabledByOption(req))
		})
	}
}
