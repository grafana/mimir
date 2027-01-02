// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/mimirpb"
)

type directIngestPusherFunc struct {
	pusherFunc
	ingest func(ctx context.Context, content []byte, version int) error
}

func (p directIngestPusherFunc) IngestRecord(ctx context.Context, content []byte, version int) error {
	return p.ingest(ctx, content, version)
}

func TestPusherConsumer_DirectIngestRetriesByteLimitSerially(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := errors.New("inflight byte limit")
		var busy atomic.Bool
		var pushed []string
		p := directIngestPusherFunc{ingest: func(ctx context.Context, _ []byte, _ int) error {
			if !busy.CompareAndSwap(false, true) {
				return limit
			}
			defer busy.Store(false)
			// Fake time advances only after the other worker has tried to push.
			time.Sleep(time.Second)
			id, err := tenant.TenantID(ctx)
			pushed = append(pushed, id)
			return err
		}}
		c := NewPusherConsumer(p, KafkaConfig{IngestionConcurrencyMax: 8}, NewPusherConsumerMetrics(prometheus.NewPedanticRegistry()), log.NewNopLogger(),
			WithRecordIngester(p), WithByteLimitRetry(limit))
		records := []testRecord{{tenantID: "t1"}, {tenantID: "t2"}}
		require.NoError(t, c.Consume(t.Context(), kafkaRecordsAll(t, records)))
		require.Len(t, pushed, 3)
		require.Equal(t, []string{"t1", "t2"}, pushed[1:])
	})
}

// A pusher that accepts records gets each of them as it is, a tenant's in order and with its tenant, and the consumer
// skips those it couldn't read and those of client errors, and stops at a server error: on one goroutine all of them in
// order, on several those of the tenant with the error.
func TestPusherConsumer_DirectIngest(t *testing.T) {
	records := []testRecord{
		{version: 2, tenantID: "t1", content: []byte("first")},
		{version: 1, tenantID: "t2", content: []byte("malformed")},
		{version: 2, tenantID: "t1", content: []byte("client error")},
		{version: 2, tenantID: "t2", content: []byte("fourth")},
		{version: 2, tenantID: "t1", content: []byte("server error")},
		{version: 2, tenantID: "t1", content: []byte("never pushed")},
	}
	for _, concurrency := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("concurrency %d", concurrency), func(t *testing.T) {
			var (
				mu       sync.Mutex
				pushed   []string
				byTenant = map[string][]string{}
			)
			pusher := directIngestPusherFunc{
				pusherFunc: func(context.Context, *mimirpb.WriteRequest) error {
					t.Error("direct ingest should get raw records")
					return nil
				},
				ingest: func(ctx context.Context, content []byte, version int) error {
					tenantID, err := tenant.TenantID(ctx)
					if err != nil {
						return err
					}
					mu.Lock()
					pushed = append(pushed, fmt.Sprintf("%s/%d/%s", tenantID, version, content))
					byTenant[tenantID] = append(byTenant[tenantID], string(content))
					mu.Unlock()
					switch string(content) {
					case "malformed":
						return fmt.Errorf("%w: bad bytes", ErrMalformedRecord)
					case "client error":
						return ingesterError(mimirpb.ERROR_CAUSE_BAD_DATA, codes.InvalidArgument, "bad sample")
					case "server error":
						return errors.New("disk full")
					}
					return nil
				},
			}
			c := NewPusherConsumer(pusher, KafkaConfig{IngestionConcurrencyMax: concurrency}, NewPusherConsumerMetrics(prometheus.NewPedanticRegistry()), log.NewNopLogger(), WithRecordIngester(pusher))
			err := c.Consume(t.Context(), kafkaRecordsAll(t, records))
			require.ErrorContains(t, err, "disk full")
			require.Equal(t, []string{"first", "client error", "server error"}, byTenant["t1"])
			if concurrency <= 1 {
				require.Equal(t, []string{"t1/2/first", "t2/1/malformed", "t1/2/client error", "t2/2/fourth", "t1/2/server error"}, pushed)
			} else {
				// Another tenant's records may be pushed or not when the error stops the batch, in order.
				require.Contains(t, [][]string{nil, {"malformed"}, {"malformed", "fourth"}}, byTenant["t2"])
			}
		})
	}

	// Without a record ingester, records still use the decoded path.
	decoded := 0
	pusher := directIngestPusherFunc{
		pusherFunc: func(context.Context, *mimirpb.WriteRequest) error { decoded++; return nil },
		ingest: func(context.Context, []byte, int) error {
			t.Fatal("direct ingest is disabled")
			return nil
		},
	}
	content, err := (&mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{mockPreallocTimeseries("series_1")}}).Marshal()
	require.NoError(t, err)
	c := NewPusherConsumer(pusher, KafkaConfig{}, NewPusherConsumerMetrics(prometheus.NewPedanticRegistry()), log.NewNopLogger())
	require.NoError(t, c.Consume(t.Context(), kafkaRecordsAll(t, []testRecord{{version: 1, tenantID: "t1", content: content}})))
	require.Equal(t, 1, decoded)
}

func TestPusherConsumer_DirectIngestCountsSkippedRecords(t *testing.T) {
	records := []testRecord{
		{version: 2, tenantID: "t1", content: []byte("malformed")},
		{version: 3, tenantID: "t1", content: []byte("unsupported version")},
		{version: 2, tenantID: "t1", content: []byte("ok")},
	}
	pusher := directIngestPusherFunc{
		ingest: func(_ context.Context, content []byte, version int) error {
			switch string(content) {
			case "malformed":
				return fmt.Errorf("%w: bad bytes", ErrMalformedRecord)
			case "unsupported version":
				return fmt.Errorf("%w: %w", ErrMalformedRecord, UnsupportedRecordVersionError{Version: version})
			}
			return nil
		},
	}
	reg := prometheus.NewPedanticRegistry()
	c := NewPusherConsumer(pusher, KafkaConfig{}, NewPusherConsumerMetrics(reg), log.NewNopLogger(), WithRecordIngester(pusher))
	require.NoError(t, c.Consume(t.Context(), kafkaRecordsAll(t, records)))
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingest_storage_reader_records_skipped_total Number of records fetched from Kafka that were skipped without being ingested, so their samples are lost. The reason is 'unsupported_version' when the record was written in a version newer than this build can read, and 'invalid' when its content couldn't be parsed. In block-builders, records are counted again when a job is retried.
		# TYPE cortex_ingest_storage_reader_records_skipped_total counter
		cortex_ingest_storage_reader_records_skipped_total{reason="invalid"} 1
		cortex_ingest_storage_reader_records_skipped_total{reason="unsupported_version"} 1
	`), "cortex_ingest_storage_reader_records_skipped_total"))
}

func TestPusherConsumer_DirectIngestStopsDispatchOnFailure(t *testing.T) {
	serverErr := errors.New("disk full")
	pusher := directIngestPusherFunc{
		ingest: func(context.Context, []byte, int) error { return serverErr },
	}
	c := NewPusherConsumer(pusher, KafkaConfig{IngestionConcurrencyMax: 8}, NewPusherConsumerMetrics(prometheus.NewPedanticRegistry()), log.NewNopLogger(), WithRecordIngester(pusher))

	records := make([]testRecord, 256)
	for i := range records {
		records[i] = testRecord{version: 2, tenantID: "t1", content: []byte("data")}
	}
	base := kafkaRecordsAll(t, records)
	visited := 0
	err := c.Consume(t.Context(), func(yield func(*kgo.Record) bool) {
		for rec := range base {
			visited++
			if !yield(rec) {
				return
			}
		}
	})

	require.ErrorIs(t, err, serverErr)
	require.Less(t, visited, len(records))
}

func newDirectIngestConsumer(ingest func(context.Context, []byte, int) error, concurrency int, reg prometheus.Registerer) *PusherConsumer {
	pusher := directIngestPusherFunc{ingest: ingest}
	return NewPusherConsumer(pusher, KafkaConfig{IngestionConcurrencyMax: concurrency}, NewPusherConsumerMetrics(reg), log.NewNopLogger(), WithRecordIngester(pusher))
}

// The worker fails while the dispatcher is blocked on its full queue.
func TestPusherConsumer_DirectIngestFailureUnblocksFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		serverErr := errors.New("disk full")
		release := make(chan struct{})
		c := newDirectIngestConsumer(func(context.Context, []byte, int) error {
			<-release
			return serverErr
		}, 2, prometheus.NewPedanticRegistry())
		records := make([]testRecord, 200)
		for i := range records {
			records[i] = testRecord{version: 2, tenantID: "t1", content: []byte("data")}
		}
		go func() {
			synctest.Wait()
			close(release)
		}()
		require.ErrorIs(t, c.Consume(t.Context(), kafkaRecordsAll(t, records)), serverErr)
	})
}

// Consume returns only after every worker's IngestRecord call has returned.
func TestPusherConsumer_DirectIngestWaitsForAllWorkersOnFailure(t *testing.T) {
	require.NotEqual(t, directIngestWorker([]byte("t1"), 8), directIngestWorker([]byte("t2"), 8))
	synctest.Test(t, func(t *testing.T) {
		serverErr := errors.New("disk full")
		release := make(chan struct{})
		t2Started := make(chan struct{})
		c := newDirectIngestConsumer(func(ctx context.Context, _ []byte, _ int) error {
			tenantID, err := tenant.TenantID(ctx)
			if err != nil {
				return err
			}
			if tenantID == "t2" {
				close(t2Started)
				<-release
				return nil
			}
			<-t2Started
			return serverErr
		}, 8, prometheus.NewPedanticRegistry())
		base := kafkaRecordsAll(t, []testRecord{
			{version: 2, tenantID: "t2", content: []byte("slow")},
			{version: 2, tenantID: "t1", content: []byte("fails")},
		})
		dispatched := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Consume(t.Context(), func(yield func(*kgo.Record) bool) {
				for rec := range base {
					if !yield(rec) {
						return
					}
				}
				synctest.Wait()
				close(dispatched)
			})
		}()
		<-dispatched
		synctest.Wait()
		select {
		case err := <-done:
			t.Errorf("Consume returned %v while the t2 worker was still in IngestRecord", err)
			close(release)
			return
		default:
		}
		close(release)
		require.ErrorIs(t, <-done, serverErr)
	})
}

// Client and server errors count in the metric that the IngesterKafkaProcessingFailed alert reads.
func TestPusherConsumer_DirectIngestErrorMetrics(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	serverErr := errors.New("disk full")
	c := newDirectIngestConsumer(func(_ context.Context, content []byte, _ int) error {
		switch string(content) {
		case "client error":
			return ingesterError(mimirpb.ERROR_CAUSE_BAD_DATA, codes.InvalidArgument, "bad sample")
		case "server error":
			return serverErr
		}
		return nil
	}, 0, reg)
	err := c.Consume(t.Context(), kafkaRecordsAll(t, []testRecord{
		{version: 2, tenantID: "t1", content: []byte("ok")},
		{version: 2, tenantID: "t1", content: []byte("client error")},
		{version: 2, tenantID: "t1", content: []byte("server error")},
	}))
	require.ErrorIs(t, err, serverErr)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingest_storage_reader_requests_failed_total Number of write requests which caused errors while processing. Client errors are errors such as tenant limits and samples out of bounds. Server errors indicate internal recoverable errors.
		# TYPE cortex_ingest_storage_reader_requests_failed_total counter
		cortex_ingest_storage_reader_requests_failed_total{cause="client"} 1
		cortex_ingest_storage_reader_requests_failed_total{cause="server"} 1
	`), "cortex_ingest_storage_reader_requests_failed_total"))
}
