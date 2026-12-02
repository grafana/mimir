// SPDX-License-Identifier: AGPL-3.0-only

package scheduler

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/queue"
)

func newTestSchedulerQueueWithLimits(t *testing.T, l Limits) *schedulerQueue {
	cfg := Config{}
	flagext.DefaultValues(&cfg)
	cfg.MaxOutstandingPerTenant = 5
	return newTestSchedulerQueueWithConfig(t, cfg, l)
}

func newTestSchedulerQueueWithConfig(t *testing.T, cfg Config, l Limits) *schedulerQueue {
	sq, err := newSchedulerQueue(
		cfg,
		l,
		log.NewNopLogger(),
		promauto.With(nil).NewGaugeVec(prometheus.GaugeOpts{Name: "test_gauge"}, []string{"user"}),
		nil,
		promauto.With(nil).NewCounterVec(prometheus.CounterOpts{Name: "test_counter"}, []string{"user"}),
		promauto.With(nil).NewHistogram(prometheus.HistogramOpts{Name: "test_histogram"}),
		promauto.With(nil).NewSummaryVec(prometheus.SummaryOpts{Name: "test_summary"}, []string{"query_component"}),
		nil,
		nil,
	)
	require.NoError(t, err)
	// Go cancels t.Context() before it runs the cleanups, and the cleanups use the queue.
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), sq))
	t.Cleanup(func() {
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), sq))
	})
	return sq
}

func TestSchedulerQueue_EnqueueIntoReservation_AppliesMaxQueriersPerTenant(t *testing.T) {
	const subRequests = 10
	// One querier per tenant, out of two connected queriers.
	sq := newTestSchedulerQueueWithLimits(t, &limits{queriers: 1})

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	received := make(chan string)
	var conns []*queue.ConsumerWorkerConn
	for _, querierID := range []string{"querier-1", "querier-2"} {
		conn := queue.NewUnregisteredConsumerWorkerConn(ctx, querierID)
		require.NoError(t, sq.AwaitRegisterQuerierWorkerConn(conn))
		conns = append(conns, conn)
		wg.Add(1)
		go func() {
			defer wg.Done()
			idx := queue.FirstTenant()
			for {
				_, next, err := sq.AwaitRequestForQuerier(queue.NewConsumerWorkerDequeueRequest(conn, idx))
				if err != nil {
					return
				}
				idx = next
				select {
				case received <- querierID:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		for _, conn := range conns {
			sq.SubmitUnregisterQuerierWorkerConn(conn)
		}
	})

	receivers := map[string]int{}
	for i := 0; i < subRequests; i++ {
		key := queue.ReservationKey{Owner: "frontend-1", ID: strconv.Itoa(i)}
		require.NoError(t, sq.OpenReservation(key, "tenant-a", "", 1, time.Now()))
		require.NoError(t, sq.EnqueueIntoReservation(key, &SchedulerRequest{UserID: "tenant-a", QueryID: uint64(i)}, time.Now(), func(*queue.Reservation) {}))
		receivers[<-received]++
		_, err := sq.CompleteReservation(key)
		require.NoError(t, err)
	}
	require.Len(t, receivers, 1, "every sub-request must go to the tenant's only querier, got %v", receivers)
}

func TestSchedulerQueue_StrongReadConsistencyRequestGoesToItsOwnQueueNode(t *testing.T) {
	enqueuePaths := map[string]func(t *testing.T, sq *schedulerQueue, reqs ...*SchedulerRequest){
		"Enqueue": func(t *testing.T, sq *schedulerQueue, reqs ...*SchedulerRequest) {
			for _, req := range reqs {
				require.NoError(t, sq.Enqueue(req, func() {}))
			}
		},
		"EnqueueIntoReservation": func(t *testing.T, sq *schedulerQueue, reqs ...*SchedulerRequest) {
			key := queue.ReservationKey{Owner: "frontend-1", ID: "1"}
			require.NoError(t, sq.OpenReservation(key, "tenant-a", "", len(reqs), time.Now()))
			for _, req := range reqs {
				require.NoError(t, sq.EnqueueIntoReservation(key, req, time.Now(), func(*queue.Reservation) {}))
			}
			t.Cleanup(func() {
				_, err := sq.CompleteReservation(key)
				require.NoError(t, err)
			})
		},
	}
	for name, enqueue := range enqueuePaths {
		t.Run(name, func(t *testing.T) {
			sq := newTestSchedulerQueueWithLimits(t, &limits{queriers: 0})

			// Register two querier-worker connections. The second one has WorkerID 1.
			var conns []*queue.ConsumerWorkerConn
			for range 2 {
				conn := queue.NewUnregisteredConsumerWorkerConn(t.Context(), "querier-1")
				require.NoError(t, sq.AwaitRegisterQuerierWorkerConn(conn))
				conns = append(conns, conn)
			}
			t.Cleanup(func() {
				for _, conn := range conns {
					sq.SubmitUnregisterQuerierWorkerConn(conn)
				}
			})
			require.Equal(t, 1, conns[1].WorkerID)

			strong := &SchedulerRequest{UserID: "tenant-a", QueryID: 1, AdditionalQueueDimensions: []string{ingesterQueueDimension, strongReadConsistencyQueueDimension}}
			eventual := &SchedulerRequest{UserID: "tenant-a", QueryID: 2, AdditionalQueueDimensions: []string{ingesterQueueDimension}}
			enqueue(t, sq, strong, eventual)

			// The query component nodes take their order from their creation: strong-read-consistency, then ingester.
			// The querier-worker with WorkerID 1 starts at the ingester node, so it receives the eventual request first.
			// If both requests were in the ingester node, it would receive the strong request first.
			// Dequeue both requests before the check, so that a failed check leaves the queue empty and the queue can stop.
			idx := queue.FirstTenant()
			var received []queue.Item
			for range 2 {
				item, next, err := sq.AwaitRequestForQuerier(queue.NewConsumerWorkerDequeueRequest(conns[1], idx))
				require.NoError(t, err)
				received = append(received, item)
				idx = next
			}
			require.Same(t, eventual, received[0])
			require.Same(t, strong, received[1])
		})
	}
}

// With -query-scheduler.fixed-query-component-priority-enabled, worker 0 of a querier dequeues from the ingester queue first.
// Without it, worker 0 dequeues from the queue that the tree created first.
func TestSchedulerQueue_FixedQueryComponentPriority(t *testing.T) {
	for _, tc := range []struct {
		enabled  bool
		expected string
	}{
		{enabled: false, expected: storeGatewayQueueDimension},
		{enabled: true, expected: ingesterQueueDimension},
	} {
		t.Run(fmt.Sprintf("enabled=%t", tc.enabled), func(t *testing.T) {
			cfg := Config{}
			flagext.DefaultValues(&cfg)
			cfg.MaxOutstandingPerTenant = 5
			cfg.FixedQueryComponentPriorityEnabled = tc.enabled
			sq := newTestSchedulerQueueWithConfig(t, cfg, &limits{})

			for i, dim := range []string{storeGatewayQueueDimension, ingesterQueueDimension} {
				require.NoError(t, sq.Enqueue(&SchedulerRequest{UserID: "tenant-a", QueryID: uint64(i), AdditionalQueueDimensions: []string{dim}}, func() {}))
			}
			conn := queue.NewUnregisteredConsumerWorkerConn(t.Context(), "querier-1")
			require.NoError(t, sq.AwaitRegisterQuerierWorkerConn(conn))
			t.Cleanup(func() { sq.SubmitUnregisterQuerierWorkerConn(conn) })

			// Dequeue both requests, because the queue does not stop while it holds a request.
			var dequeued []string
			idx := queue.FirstTenant()
			for range 2 {
				item, next, err := sq.AwaitRequestForQuerier(queue.NewConsumerWorkerDequeueRequest(conn, idx))
				require.NoError(t, err)
				req, ok := item.(*SchedulerRequest)
				require.True(t, ok)
				dequeued = append(dequeued, req.ExpectedQueryComponentName())
				idx = next
			}
			require.Equal(t, tc.expected, dequeued[0])
		})
	}
}

// With -query-scheduler.fixed-query-component-priority-strong-read-consistency-enabled, worker 3 of a querier dequeues
// from the strong-read-consistency queue first, and worker 4 dequeues from the unknown queue first.
func TestSchedulerQueue_FixedQueryComponentPriority_StrongReadConsistency(t *testing.T) {
	for _, tc := range []struct {
		workerID int
		expected string
	}{
		{workerID: 3, expected: strongReadConsistencyQueueDimension},
		{workerID: 4, expected: queue.UnknownDimension},
	} {
		t.Run(fmt.Sprintf("worker=%d", tc.workerID), func(t *testing.T) {
			cfg := Config{}
			flagext.DefaultValues(&cfg)
			cfg.MaxOutstandingPerTenant = 5
			cfg.FixedQueryComponentPriorityEnabled = true
			cfg.FixedQueryComponentPriorityStrongReadConsistencyEnabled = true
			sq := newTestSchedulerQueueWithConfig(t, cfg, &limits{})

			requestDimensions := [][]string{{ingesterQueueDimension}, {ingesterQueueDimension, strongReadConsistencyQueueDimension}, nil}
			for i, dims := range requestDimensions {
				require.NoError(t, sq.Enqueue(&SchedulerRequest{UserID: "tenant-a", QueryID: uint64(i), AdditionalQueueDimensions: dims}, func() {}))
			}
			var conns []*queue.ConsumerWorkerConn
			for range tc.workerID + 1 {
				conn := queue.NewUnregisteredConsumerWorkerConn(t.Context(), "querier-1")
				require.NoError(t, sq.AwaitRegisterQuerierWorkerConn(conn))
				conns = append(conns, conn)
			}
			t.Cleanup(func() {
				for _, conn := range conns {
					sq.SubmitUnregisterQuerierWorkerConn(conn)
				}
			})
			worker := conns[tc.workerID]
			require.Equal(t, tc.workerID, worker.WorkerID)

			// Dequeue all requests, because the queue does not stop while it holds a request.
			var dequeued []string
			idx := queue.FirstTenant()
			for range requestDimensions {
				item, next, err := sq.AwaitRequestForQuerier(queue.NewConsumerWorkerDequeueRequest(worker, idx))
				require.NoError(t, err)
				req, ok := item.(*SchedulerRequest)
				require.True(t, ok)
				dequeued = append(dequeued, req.ExpectedQueryComponentName())
				idx = next
			}
			require.Equal(t, tc.expected, dequeued[0])
		})
	}
}
