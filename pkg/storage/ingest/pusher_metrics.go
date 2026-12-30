// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/atomic"
)

const (
	skippedRecordReasonUnsupportedVersion = "unsupported_version"
	skippedRecordReasonInvalid            = "invalid"
)

// skippedRecordCounts counts the records that one attempt to consume a batch skipped, by reason.
type skippedRecordCounts struct {
	unsupportedVersion atomic.Int64
	invalid            atomic.Int64
}

func (s *skippedRecordCounts) add(err error) {
	if errors.As(err, &UnsupportedRecordVersionError{}) {
		s.unsupportedVersion.Inc()
	} else {
		s.invalid.Inc()
	}
}

// PusherConsumerMetrics holds the metrics for the PusherConsumer.
type PusherConsumerMetrics struct {
	processingTimeSeconds prometheus.Observer
	skippedRecords        *prometheus.CounterVec

	storagePusherMetrics *storagePusherMetrics
}

// NewPusherConsumerMetrics creates a new PusherConsumerMetrics instance.
func NewPusherConsumerMetrics(reg prometheus.Registerer) *PusherConsumerMetrics {
	skippedRecords := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_ingest_storage_reader_records_skipped_total",
		Help: "Number of records fetched from Kafka that were skipped without being ingested, so their samples are lost. The reason is 'unsupported_version' when the record was written in a version newer than this build can read, and 'invalid' when its content couldn't be parsed. In block-builders, records are counted again when a job is retried.",
	}, []string{"reason"})
	for _, reason := range []string{skippedRecordReasonUnsupportedVersion, skippedRecordReasonInvalid} {
		skippedRecords.WithLabelValues(reason)
	}

	return &PusherConsumerMetrics{
		skippedRecords:       skippedRecords,
		storagePusherMetrics: newStoragePusherMetrics(reg),
		processingTimeSeconds: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                            "cortex_ingest_storage_reader_records_processing_time_seconds",
			Help:                            "Time taken to process a batch of fetched records. Fetched records are effectively a set of WriteRequests read from Kafka. This is the latency of a single attempt and does not include retries.",
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: 1 * time.Hour,
			Buckets:                         prometheus.DefBuckets,
		}),
	}
}

func (m *PusherConsumerMetrics) addSkippedRecords(s *skippedRecordCounts) {
	m.skippedRecords.WithLabelValues(skippedRecordReasonUnsupportedVersion).Add(float64(s.unsupportedVersion.Load()))
	m.skippedRecords.WithLabelValues(skippedRecordReasonInvalid).Add(float64(s.invalid.Load()))
}

// storagePusherMetrics holds the metrics for both the sequentialStoragePusher and the parallelStoragePusher.
type storagePusherMetrics struct {
	// batchAge is not really important unless we're pushing many things at once, so it's only used as part of parallelStoragePusher.
	batchAge             prometheus.Histogram
	processingTime       *prometheus.HistogramVec
	timeSeriesPerFlush   prometheus.Histogram
	shardsPerPush        prometheus.Histogram
	pushersPerPush       prometheus.Histogram
	estimatedTimeseries  prometheus.Counter
	batchingQueueMetrics *batchingQueueMetrics
	clientErrRequests    prometheus.Counter
	serverErrRequests    prometheus.Counter
	totalRequests        prometheus.Counter
}

// newStoragePusherMetrics creates a new storagePusherMetrics instance.
func newStoragePusherMetrics(reg prometheus.Registerer) *storagePusherMetrics {
	errRequestsCounter := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_ingest_storage_reader_requests_failed_total",
		Help: "Number of write requests which caused errors while processing. Client errors are errors such as tenant limits and samples out of bounds. Server errors indicate internal recoverable errors.",
	}, []string{"cause"})

	return &storagePusherMetrics{
		batchingQueueMetrics: newBatchingQueueMetrics(reg),
		batchAge: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                        "cortex_ingest_storage_reader_pusher_batch_age_seconds",
			Help:                        "Age of the batch of samples that are being ingested by an ingestion shard. This is the time since adding the first sample to the batch. Higher values indicates that the batching queue is not processing fast enough or that the batches are not filling up fast enough.",
			NativeHistogramBucketFactor: 1.1,
		}),
		processingTime: promauto.With(reg).NewHistogramVec(prometheus.HistogramOpts{
			Name:                        "cortex_ingest_storage_reader_pusher_processing_time_seconds",
			Help:                        "Time to ingest a batch of samples for timeseries or metadata by an ingestion shard. The 'batch_contents' label indicates the contents of the batch.",
			NativeHistogramBucketFactor: 1.1,
		}, []string{"content"}),
		timeSeriesPerFlush: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                        "cortex_ingest_storage_reader_pusher_timeseries_per_flush",
			Help:                        "Number of time series pushed in each batch to an ingestion shard. A lower number than -ingest-storage.kafka.ingestion-concurrency-batch-size indicates that shards are not filling up and may not be parallelizing ingestion as efficiently.",
			NativeHistogramBucketFactor: 1.1,
		}),
		shardsPerPush: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                        "cortex_ingest_storage_reader_shards_per_push",
			Help:                        "Number of shards that are pushed to in each batch. There are one or more shards for each unique tenant and Source tuple.",
			NativeHistogramBucketFactor: 1.1,
		}),
		pushersPerPush: promauto.With(reg).NewHistogram(prometheus.HistogramOpts{
			Name:                        "cortex_ingest_storage_reader_pushers_per_push",
			Help:                        "Number of pushers that are pushed to in each batch. There is one pusher for each unique tenant and Source tuple.",
			NativeHistogramBucketFactor: 1.1,
		}),
		clientErrRequests: errRequestsCounter.WithLabelValues("client"),
		serverErrRequests: errRequestsCounter.WithLabelValues("server"),
		totalRequests: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_ingest_storage_reader_requests_total",
			Help: "Number of attempted write requests after batching records from Kafka.",
		}),
		estimatedTimeseries: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_ingest_storage_reader_pusher_estimated_timeseries_total",
			Help: "The estimated number of time series expected to be pushed to each shard. This is based on the decompressed size of records and is used to determine how many shards to use for each tenant for each batch. If the estimation is good, then it should match histogram_sum(cortex_ingest_storage_reader_pusher_timeseries_per_flush).",
		}),
	}
}

// batchingQueueMetrics holds the metrics for the batchingQueue.
type batchingQueueMetrics struct {
	flushTotal       prometheus.Counter
	flushErrorsTotal prometheus.Counter
}

// newBatchingQueueMetrics creates a new batchingQueueMetrics instance.
func newBatchingQueueMetrics(reg prometheus.Registerer) *batchingQueueMetrics {
	return &batchingQueueMetrics{
		flushTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_ingest_storage_reader_batching_queue_flush_total",
			Help: "Number of times a batch of samples is flushed to the storage.",
		}),
		flushErrorsTotal: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_ingest_storage_reader_batching_queue_flush_errors_total",
			Help: "Number of errors encountered while flushing a batch of samples to the storage.",
		}),
	}
}
