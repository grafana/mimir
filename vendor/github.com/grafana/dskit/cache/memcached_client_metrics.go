package cache

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/grafana/gomemcache/memcache"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	opAdd            = "add"
	opSet            = "set"
	opSetMulti       = "setmulti"
	opGetMulti       = "getmulti"
	opDelete         = "delete"
	opDecrement      = "decrement"
	opIncrement      = "increment"
	opTouch          = "touch"
	opFlush          = "flushall"
	opCompareAndSwap = "compareswap"

	reasonMaxConnections  = "max-connections"
	reasonMaxItemSize     = "max-item-size"
	reasonAsyncBufferFull = "async-buffer-full"
	reasonMalformedKey    = "malformed-key"
	reasonInvalidTTL      = "invalid-ttl"
	reasonNotStored       = "not-stored"
	reasonCASConflict     = "cas-conflict"
	reasonCacheMiss       = "cache-miss"
	reasonConnectTimeout  = "connect-timeout"
	reasonTimeout         = "request-timeout"
	reasonServerError     = "server-error"
	reasonNetworkError    = "network-error"
	reasonCanceled        = "canceled"
	reasonOther           = "other"

	labelCacheName           = "name"
	labelCacheBackend        = "backend"
	backendValueMemcached    = "memcached"
	cacheMetricNamePrefix    = "cache_"
	getMultiMetricNamePrefix = "getmulti_"
	clientInfoMetricName     = "client_info"
)

type clientMetrics struct {
	requests        prometheus.Counter
	hits            prometheus.Counter
	items           *prometheus.CounterVec
	operations      *prometheus.CounterVec
	failures        *prometheus.CounterVec
	skipped         *prometheus.CounterVec
	duration        *prometheus.HistogramVec
	dataSize        *prometheus.HistogramVec
	skippedDataSize *prometheus.HistogramVec
	serversTouched  *prometheus.HistogramVec
}

// newClientMetrics creates a new bundle of metrics about an instance of a cache client. Note
// that there may be multiple cache clients at any given time so the prometheus.Registerer passed
// to this method should include labels unique to this particular client (e.g. a name for each
// different cache being used).
func newClientMetrics(reg prometheus.Registerer) *clientMetrics {
	cm := &clientMetrics{}

	cm.requests = promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "requests_total",
		Help: "Total number of items requests to cache.",
	})
	cm.hits = promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "hits_total",
		Help: "Total number of items requests to the cache that were a hit.",
	})

	cm.items = promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "operation_items_total",
		Help: "Total number of item operations against the cache for operations that act on more than one item.",
	}, []string{"operation"})
	cm.items.WithLabelValues(opGetMulti)
	cm.items.WithLabelValues(opSetMulti)

	cm.operations = promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "operations_total",
		Help: "Total number of operations against cache.",
	}, []string{"operation"})
	cm.operations.WithLabelValues(opGetMulti)
	cm.operations.WithLabelValues(opAdd)
	cm.operations.WithLabelValues(opSetMulti)
	cm.operations.WithLabelValues(opSet)
	cm.operations.WithLabelValues(opDelete)
	cm.operations.WithLabelValues(opIncrement)
	cm.operations.WithLabelValues(opDecrement)
	cm.operations.WithLabelValues(opTouch)
	cm.operations.WithLabelValues(opCompareAndSwap)
	cm.operations.WithLabelValues(opFlush)

	cm.failures = promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "operation_failures_total",
		Help: "Total number of operations against cache that failed.",
	}, []string{"operation", "reason"})
	for _, op := range []string{opGetMulti, opAdd, opSet, opSetMulti, opDelete, opIncrement, opDecrement, opFlush, opTouch, opCompareAndSwap} {
		cm.failures.WithLabelValues(op, reasonMaxConnections)
		cm.failures.WithLabelValues(op, reasonConnectTimeout)
		cm.failures.WithLabelValues(op, reasonTimeout)
		cm.failures.WithLabelValues(op, reasonMalformedKey)
		cm.failures.WithLabelValues(op, reasonInvalidTTL)
		cm.failures.WithLabelValues(op, reasonNotStored)
		cm.failures.WithLabelValues(op, reasonServerError)
		cm.failures.WithLabelValues(op, reasonNetworkError)
		cm.failures.WithLabelValues(op, reasonCanceled)
		cm.failures.WithLabelValues(op, reasonOther)
	}
	cm.failures.WithLabelValues(opTouch, reasonCacheMiss)
	cm.failures.WithLabelValues(opCompareAndSwap, reasonCASConflict)
	cm.failures.WithLabelValues(opCompareAndSwap, reasonCacheMiss)

	cm.skipped = promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "operation_skipped_total",
		Help: "Total number of operations against cache that have been skipped.",
	}, []string{"operation", "reason"})
	cm.skipped.WithLabelValues(opAdd, reasonMaxItemSize)
	cm.skipped.WithLabelValues(opSet, reasonMaxItemSize)
	cm.skipped.WithLabelValues(opSetMulti, reasonMaxItemSize)
	cm.skipped.WithLabelValues(opSet, reasonAsyncBufferFull)
	cm.skipped.WithLabelValues(opSetMulti, reasonAsyncBufferFull)
	cm.skipped.WithLabelValues(opSetMulti, reasonInvalidTTL)

	cm.duration = promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name:    "operation_duration_seconds",
		Help:    "Duration of operations against cache.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 3, 6, 10},
		// Use defaults recommended by Prometheus for native histograms.
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"operation"})
	cm.duration.WithLabelValues(opGetMulti)
	cm.duration.WithLabelValues(opAdd)
	cm.duration.WithLabelValues(opSet)
	cm.duration.WithLabelValues(opSetMulti)
	cm.duration.WithLabelValues(opDelete)
	cm.duration.WithLabelValues(opIncrement)
	cm.duration.WithLabelValues(opDecrement)
	cm.duration.WithLabelValues(opFlush)
	cm.duration.WithLabelValues(opTouch)
	cm.duration.WithLabelValues(opCompareAndSwap)

	cm.dataSize = promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name: "operation_data_size_bytes",
		Help: "Tracks the size of the data stored in and fetched from cache.",
		Buckets: []float64{
			32, 256, 512, 1024, 32 * 1024, 256 * 1024, 512 * 1024, 1024 * 1024, 32 * 1024 * 1024, 256 * 1024 * 1024, 512 * 1024 * 1024,
		},
		NativeHistogramBucketFactor: 1.1,
	},
		[]string{"operation"},
	)
	cm.dataSize.WithLabelValues(opGetMulti)
	cm.dataSize.WithLabelValues(opAdd)
	cm.dataSize.WithLabelValues(opSet)
	cm.dataSize.WithLabelValues(opSetMulti)
	cm.dataSize.WithLabelValues(opCompareAndSwap)

	cm.skippedDataSize = promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name: "operation_skipped_data_size_bytes",
		Help: "Tracks the size of data not stored in the cache because it exceeds the maximum size limit.",
		Buckets: []float64{
			32, 256, 512, 1024, 32 * 1024, 256 * 1024, 512 * 1024, 1024 * 1024, 32 * 1024 * 1024, 256 * 1024 * 1024, 512 * 1024 * 1024,
		},
		NativeHistogramBucketFactor: 1.1,
	},
		[]string{"operation"},
	)
	cm.skippedDataSize.WithLabelValues(opAdd)
	cm.skippedDataSize.WithLabelValues(opSet)
	cm.skippedDataSize.WithLabelValues(opSetMulti)
	cm.skippedDataSize.WithLabelValues(opCompareAndSwap)

	cm.serversTouched = promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
		Name: "operation_servers_touched",
		Help: "The number of servers requests were made to during a batched operation.",
		Buckets: []float64{
			1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024,
		},
		NativeHistogramBucketFactor: 1.1,
	},
		[]string{"operation"},
	)
	cm.serversTouched.WithLabelValues(opGetMulti)

	return cm
}

func errorReason(err error) string {
	var connErr *memcache.ConnectTimeoutError
	var netErr net.Error

	switch {
	case errors.As(err, &connErr):
		return reasonConnectTimeout
	case errors.As(err, &netErr):
		if netErr.Timeout() {
			return reasonTimeout
		}

		return reasonNetworkError
	case errors.Is(err, ErrNotStored):
		return reasonNotStored
	case errors.Is(err, ErrCASConflict):
		return reasonCASConflict
	case errors.Is(err, memcache.ErrCacheMiss):
		return reasonCacheMiss
	case errors.Is(err, ErrInvalidTTL):
		return reasonInvalidTTL
	case errors.Is(err, memcache.ErrMalformedKey):
		return reasonMalformedKey
	case errors.Is(err, memcache.ErrServerError):
		return reasonServerError
	case errors.Is(err, memcache.ErrMaxConnections):
		return reasonMaxConnections
	case errors.Is(err, context.Canceled):
		return reasonCanceled
	default:
		return reasonOther
	}
}
