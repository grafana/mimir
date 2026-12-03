// SPDX-License-Identifier: AGPL-3.0-only

package queue

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// While one query component is slow, its queue does not empty.
// Requests for the other query component arrive in bursts.
// Their queue empties between bursts.
// With and without preferred queue dimensions, the queue must dequeue every request.
// The test logs the mean queue wait of the fast query component for each algorithm.
// It does not compare the means, because they change from run to run.
func TestQueue_PreferredQueueDimensions_FastQueueWaitWhileOtherQueryComponentIsSlow(t *testing.T) {
	for _, tc := range []struct {
		name               string
		fastQueueDimension string
		slowQueueDimension string
		sparseEvery        int
	}{
		{name: "store-gateway slow", fastQueueDimension: ingesterQueueDimension, slowQueueDimension: storeGatewayQueueDimension},
		{name: "ingester slow", fastQueueDimension: storeGatewayQueueDimension, slowQueueDimension: ingesterQueueDimension},
		{name: "store-gateway slow, sparse other dimensions", fastQueueDimension: ingesterQueueDimension, slowQueueDimension: storeGatewayQueueDimension, sparseEvery: 20},
		{name: "ingester slow, sparse other dimensions", fastQueueDimension: storeGatewayQueueDimension, slowQueueDimension: ingesterQueueDimension, sparseEvery: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dynamicWaits := fastQueueWaitsWhileOtherQueryComponentIsSlow(t, nil, tc.fastQueueDimension, tc.slowQueueDimension, tc.sparseEvery)
				preferredWaits := fastQueueWaitsWhileOtherQueryComponentIsSlow(t, testPreferredQueueDimensions, tc.fastQueueDimension, tc.slowQueueDimension, tc.sparseEvery)

				t.Logf("fast queue wait mean: queue priority algorithm %.4fs, preferred node algorithm %.4fs", mean(dynamicWaits), mean(preferredWaits))
			})
		})
	}
}

// fastQueueWaitsWhileOtherQueryComponentIsSlow returns the queue wait in seconds of each request for fastQueueDimension.
func fastQueueWaitsWhileOtherQueryComponentIsSlow(t *testing.T, preferredQueueDimensions []string, fastQueueDimension, slowQueueDimension string, sparseEvery int) []float64 {
	const (
		tenantID     = "0"
		numConsumers = 4
		// numWorkersPerConsumer matches a querier with -querier.max-concurrent=8 and 2 query-schedulers.
		numWorkersPerConsumer = 4
		numWorkers            = numConsumers * numWorkersPerConsumer
		// maxConsumersPerTenant disables shuffle sharding.
		maxConsumersPerTenant = 0

		fastLatency = 1 * time.Millisecond
		slowLatency = 60 * fastLatency

		// burstSize requests every burstInterval need 5 of the 16 workers.
		burstSize     = 10
		burstInterval = 2 * time.Millisecond
		numBursts     = 150
		numSparse     = 2 * numBursts
		// slowBacklog is 2 times what all workers can complete while the bursts arrive.
		slowBacklog = 2 * numWorkers * int(numBursts*burstInterval/slowLatency)
	)

	queue, _ := newUnstartedTestQueueWith(t, slowBacklog+numBursts*burstSize+numSparse, testQueueOptions{preferredQueueDimensions: preferredQueueDimensions})
	require.NoError(t, queue.starting(t.Context()))

	fastDimension := func(string) []string { return []string{fastQueueDimension} }
	sparseDimensions := []string{ingesterAndStoreGatewayQueueDimension, UnknownDimension}
	sparseCount := 0
	slowDimension := func(string) []string { return []string{slowQueueDimension} }
	produceBurst := func() error {
		for range burstSize {
			if err := queueProduce(queue, maxConsumersPerTenant, tenantID, fastDimension); err != nil {
				return err
			}
		}
		return nil
	}
	for range slowBacklog {
		require.NoError(t, queueProduce(queue, maxConsumersPerTenant, tenantID, slowDimension))
	}
	require.NoError(t, produceBurst())

	var (
		mu        sync.Mutex
		fastWaits []float64
	)
	consume := func(request Item) error {
		req := request.(*testItem)
		if req.ExpectedQueryComponentName() != fastQueueDimension {
			time.Sleep(slowLatency)
			return nil
		}
		mu.Lock()
		fastWaits = append(fastWaits, time.Since(req.EnqueueTime).Seconds())
		mu.Unlock()
		time.Sleep(fastLatency)
		return nil
	}
	numSparseItems := 0
	if sparseEvery > 0 {
		numSparseItems = len(sparseDimensions) * ((numBursts-2)/sparseEvery + 1)
	}
	consumers, startConsumers := makeQueueConsumerGroup(t.Context(), queue, slowBacklog+numBursts*burstSize+numSparseItems, numConsumers, numWorkersPerConsumer, consume)
	close(startConsumers)

	var producers errgroup.Group
	producers.Go(func() error {
		for i := range numBursts - 1 {
			time.Sleep(burstInterval)
			if err := produceBurst(); err != nil {
				return err
			}
			if sparseEvery > 0 && i%sparseEvery == 0 {
				for _, dim := range sparseDimensions {
					if err := queueProduce(queue, maxConsumersPerTenant, tenantID, func(string) []string { return []string{dim} }); err != nil {
						return err
					}
					sparseCount++
				}
			}
		}
		return nil
	})
	require.NoError(t, producers.Wait())
	require.NoError(t, consumers.Wait())
	require.NoError(t, queue.stop(nil))

	require.Len(t, fastWaits, numBursts*burstSize)
	require.Equal(t, numSparseItems, sparseCount)
	return fastWaits
}

// The queue files a queue dimension outside the preferred list under unknown, so the list must include unknown.
func TestNew_PreferredQueueDimensionsWithoutUnknown(t *testing.T) {
	_, err := New(
		log.NewNopLogger(),
		1,
		0,
		promauto.With(nil).NewGaugeVec(prometheus.GaugeOpts{}, []string{"user"}),
		nil,
		promauto.With(nil).NewCounterVec(prometheus.CounterOpts{}, []string{"user"}),
		promauto.With(nil).NewHistogram(prometheus.HistogramOpts{}),
		nil,
		nil,
		[]string{ingesterQueueDimension, storeGatewayQueueDimension},
	)
	require.EqualError(t, err, `preferred queue dimensions [ingester store-gateway] must include "unknown"`)
}

// With preferred queue dimensions, the queue counts the connected consumer-workers by their preferred queue dimension.
func TestQueue_PreferredQueueDimensions_ConnectedConsumerWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue, _ := newTestQueueWith(t, 1, testQueueOptions{preferredQueueDimensions: testPreferredQueueDimensions})

		connected := func() map[string]float64 {
			m := map[string]float64{}
			for _, dim := range testPreferredQueueDimensions {
				m[dim] = queue.GetConnectedConsumerWorkersByPreferredQueueDimensionMetric(dim)
			}
			return m
		}

		var conns []*ConsumerWorkerConn
		for range 6 {
			conn := NewUnregisteredConsumerWorkerConn(t.Context(), "consumer-1")
			require.NoError(t, queue.AwaitRegisterConsumerWorkerConn(conn))
			conns = append(conns, conn)
		}
		require.Equal(t, map[string]float64{ingesterQueueDimension: 2, storeGatewayQueueDimension: 2, ingesterAndStoreGatewayQueueDimension: 1, UnknownDimension: 1}, connected())

		// The queue unregisters a connection asynchronously. synctest.Wait returns after the dispatcher loop removes it.
		// The closed connection has the highest worker ID, 5, so no connection moves.
		queue.SubmitUnregisterConsumerWorkerConn(conns[5])
		synctest.Wait()
		require.Equal(t, map[string]float64{ingesterQueueDimension: 2, storeGatewayQueueDimension: 1, ingesterAndStoreGatewayQueueDimension: 1, UnknownDimension: 1}, connected())

		// The queue moves the connection with the highest worker ID, 4, to the worker ID of the closed connection, 1.
		queue.SubmitUnregisterConsumerWorkerConn(conns[1])
		synctest.Wait()
		require.Equal(t, map[string]float64{ingesterQueueDimension: 1, storeGatewayQueueDimension: 1, ingesterAndStoreGatewayQueueDimension: 1, UnknownDimension: 1}, connected())
	})
}
