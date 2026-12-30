// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/queryrange/split_by_interval.go
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/querier/queryrange/util.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package splitandcache

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	NotCachableReasonUnalignedTimeRange   = "unaligned-time-range"
	NotCachableReasonTooNew               = "too-new"
	NotCachableReasonModifiersNotCachable = "has-modifiers"
	NotCachableReasonExplainCost          = "explain-cost"
)

func NewQueryResultCacheSkippedCounter(reg prometheus.Registerer) *prometheus.CounterVec {
	counter := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_frontend_query_result_cache_skipped_total",
		Help: "Total number of times a query was not cacheable. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
	}, []string{"reason"})

	// Initialize known label values.
	for _, reason := range []string{NotCachableReasonUnalignedTimeRange, NotCachableReasonTooNew, NotCachableReasonModifiersNotCachable} {
		counter.WithLabelValues(reason)
	}

	return counter
}

func NewQueryResultCacheAttemptedCounter(reg prometheus.Registerer) prometheus.Counter {
	return promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "cortex_frontend_query_result_cache_attempted_total",
		Help: "Total number of queries that were attempted to be fetched from cache. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
	})
}

func NewSplitQueriesCounter(reg prometheus.Registerer) prometheus.Counter {
	return promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "cortex_frontend_split_queries_total",
		Help: "Total number of underlying query requests after the split by interval is applied.",
	})
}

func NewSplitRequestsCounter(reg prometheus.Registerer) prometheus.Counter {
	return promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "cortex_frontend_split_requests_total",
		Help: `Total number of query requests where splitting was applied. This metric is only tracked when time-splitting is running inside MQE. Use cortex_frontend_query_range_duration_seconds{method="split_by_interval_and_results_cache"} when not running inside MQE.`,
	})
}

type SplitAndCacheMetrics struct {
	*ResultsCacheMetrics

	SplitQueriesCount              prometheus.Counter
	QueryResultCacheAttemptedCount prometheus.Counter
	QueryResultCacheSkippedCount   *prometheus.CounterVec
}

func NewSplitAndCacheMetrics(reg prometheus.Registerer) *SplitAndCacheMetrics {
	m := &SplitAndCacheMetrics{
		ResultsCacheMetrics:            NewResultsCacheMetrics("query_range", reg),
		SplitQueriesCount:              NewSplitQueriesCounter(reg),
		QueryResultCacheAttemptedCount: NewQueryResultCacheAttemptedCounter(reg),
		QueryResultCacheSkippedCount:   NewQueryResultCacheSkippedCounter(reg),
	}

	return m
}

type ResultsCacheMetrics struct {
	CacheRequests        prometheus.Counter
	CacheHits            prometheus.Counter
	UsedExtents          prometheus.Counter
	EvaluatedExtents     prometheus.Counter
	UnconsumedSeriesRead prometheus.Histogram

	mqeLookups   *prometheus.CounterVec
	mqeWriteSize *prometheus.HistogramVec
}

func NewResultsCacheMetrics(requestType string, reg prometheus.Registerer) *ResultsCacheMetrics {
	return &ResultsCacheMetrics{
		CacheRequests: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "cortex_frontend_query_result_cache_requests_total",
			Help:        "Total number of requests (or partial requests) looked up in the results cache.",
			ConstLabels: map[string]string{"request_type": requestType},
		}),
		CacheHits: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "cortex_frontend_query_result_cache_hits_total",
			Help:        "Total number of requests (or partial requests) fetched from the results cache.",
			ConstLabels: map[string]string{"request_type": requestType},
		}),
		UsedExtents: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "cortex_frontend_query_result_cache_used_extents_total",
			Help:        "Total number of extents used from the results cache. Only emitted if running caching inside MQE is enabled.",
			ConstLabels: map[string]string{"request_type": requestType},
		}),
		EvaluatedExtents: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name:        "cortex_frontend_query_result_cache_evaluated_extents_total",
			Help:        "Total number of freshly evaluated extents. Only emitted if running caching inside MQE is enabled.",
			ConstLabels: map[string]string{"request_type": requestType},
		}),
		UnconsumedSeriesRead: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                        "cortex_frontend_query_result_cache_unconsumed_series_read",
			Help:                        "Number of series per query that were read and cached despite not being consumed by the query, because the query stopped reading before all series were read. Only emitted if running caching inside MQE is enabled.",
			ConstLabels:                 map[string]string{"request_type": requestType},
			NativeHistogramBucketFactor: 1.1,
		}),
		mqeLookups: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
			Name:        "cortex_frontend_query_result_cache_mqe_lookups_total",
			Help:        "Number of completed MQE results cache key lookups, by key kind and backend hit or miss.",
			ConstLabels: prometheus.Labels{"request_type": requestType},
		}, []string{"key_kind", "result"}),
		mqeWriteSize: promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
			Name:                            "cortex_frontend_query_result_cache_mqe_write_size_bytes",
			Help:                            "Serialized size of MQE results cache entries submitted for writing, by key kind.",
			ConstLabels:                     prometheus.Labels{"request_type": requestType},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: time.Hour,
		}, []string{"key_kind"}),
	}
}
