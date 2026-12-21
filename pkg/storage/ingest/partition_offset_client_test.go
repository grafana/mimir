// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/util/testkafka"
)

func TestPartitionOffsetClient_FetchPartitionLastProducedOffset(t *testing.T) {
	const (
		numPartitions = 1
		topicName     = "test"
		partitionID   = int32(0)
	)

	var (
		ctx    = context.Background()
		logger = log.NewNopLogger()
	)

	t.Run("should return the last produced offset, or -1 if the partition is empty", func(t *testing.T) {
		t.Parallel()

		var (
			_, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg       = createTestKafkaConfig(clusterAddr, topicName)
			client         = createTestKafkaClient(t, kafkaCfg)
			reg            = prometheus.NewPedanticRegistry()
			reader         = newPartitionOffsetClient(client, reg, logger)
		)

		offset, err := reader.FetchPartitionLastProducedOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(-1), offset)

		// Write the 1st message.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("message 1"))

		offset, err = reader.FetchPartitionLastProducedOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(0), offset)

		// Write the 2nd message.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("message 2"))

		offset, err = reader.FetchPartitionLastProducedOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), offset)

		assert.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_ingest_storage_reader_last_produced_offset_failures_total Total number of failed requests to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_failures_total counter
			cortex_ingest_storage_reader_last_produced_offset_failures_total{partition="0",topic="test"} 0

			# HELP cortex_ingest_storage_reader_last_produced_offset_requests_total Total number of requests issued to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_requests_total counter
			cortex_ingest_storage_reader_last_produced_offset_requests_total{partition="0",topic="test"} 3
		`), "cortex_ingest_storage_reader_last_produced_offset_requests_total",
			"cortex_ingest_storage_reader_last_produced_offset_failures_total"))
	})

	t.Run("should honor context deadline and not fail other in-flight requests issued while the canceled one was still running", func(t *testing.T) {
		t.Parallel()

		var (
			cluster, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg             = createTestKafkaConfig(clusterAddr, topicName)
			client               = createTestKafkaClient(t, kafkaCfg)
			reg                  = prometheus.NewPedanticRegistry()
			reader               = newPartitionOffsetClient(client, reg, logger)

			firstRequest         = atomic.NewBool(true)
			firstRequestReceived = make(chan struct{})
			firstRequestTimeout  = time.Second
		)

		// Write some messages.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("message 1"))
		produceRecord(ctx, t, client, topicName, partitionID, []byte("message 2"))
		expectedOffset := int64(1)

		// Slow down the 1st ListOffsets request.
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
			if firstRequest.CompareAndSwap(true, false) {
				close(firstRequestReceived)
				time.Sleep(2 * firstRequestTimeout)
			}
			return nil, nil, false
		})

		wg := sync.WaitGroup{}

		// Run the 1st FetchPartitionLastProducedOffset() with a timeout which is expected to expire
		// before the request will succeed.
		runAsync(&wg, func() {
			ctxWithTimeout, cancel := context.WithTimeout(ctx, firstRequestTimeout)
			defer cancel()

			_, err := reader.FetchPartitionLastProducedOffset(ctxWithTimeout, topicName, partitionID)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})

		// Run a 2nd FetchPartitionLastProducedOffset() once the 1st request is received. This request
		// is expected to succeed.
		runAsyncAfter(&wg, firstRequestReceived, func() {
			offset, err := reader.FetchPartitionLastProducedOffset(ctx, topicName, partitionID)
			require.NoError(t, err)
			assert.Equal(t, expectedOffset, offset)
		})

		wg.Wait()
	})

	t.Run("should refresh the metadata and retry the request while the partition has no leader in it", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)

		// The partition has no leader in the first metadata the client under test gets, nor in the first it refreshes.
		leaderlessResponses := respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, partitionID, 2)

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		offset, err := reader.FetchPartitionLastProducedOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(-1), offset)
		assert.Negative(t, leaderlessResponses.Load())
	})
}

func TestPartitionOffsetClient_FetchPartitionStartOffset(t *testing.T) {
	const (
		numPartitions = 1
		topicName     = "test"
		partitionID   = int32(0)
	)

	var (
		ctx    = context.Background()
		logger = log.NewNopLogger()
	)

	t.Run("should return the partition start offset", func(t *testing.T) {
		t.Parallel()

		var (
			_, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg       = createTestKafkaConfig(clusterAddr, topicName)
			client         = createTestKafkaClient(t, kafkaCfg)
			reg            = prometheus.NewPedanticRegistry()
			reader         = newPartitionOffsetClient(client, reg, logger)
		)

		offset, err := reader.FetchPartitionStartOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(0), offset)

		// Write the 1st record.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("record 1"))

		offset, err = reader.FetchPartitionStartOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(0), offset)

		// Write the 2nd record.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("record 2"))

		offset, err = reader.FetchPartitionStartOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(0), offset)

		// Delete the 1st record.
		adminClient := kadm.NewClient(client)
		advancePartitionStartTo := kadm.Offsets{}
		advancePartitionStartTo.Add(kadm.Offset{Topic: topicName, Partition: partitionID, At: 1})
		_, err = adminClient.DeleteRecords(ctx, advancePartitionStartTo)
		require.NoError(t, err)
		t.Log("advanced partition start offset to 1")

		offset, err = reader.FetchPartitionStartOffset(ctx, topicName, partitionID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), offset)

		assert.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_ingest_storage_reader_partition_start_offset_failures_total Total number of failed requests to get the partition start offset.
			# TYPE cortex_ingest_storage_reader_partition_start_offset_failures_total counter
			cortex_ingest_storage_reader_partition_start_offset_failures_total{partition="0",topic="test"} 0

			# HELP cortex_ingest_storage_reader_partition_start_offset_requests_total Total number of requests issued to get the partition start offset.
			# TYPE cortex_ingest_storage_reader_partition_start_offset_requests_total counter
			cortex_ingest_storage_reader_partition_start_offset_requests_total{partition="0",topic="test"} 4
		`), "cortex_ingest_storage_reader_partition_start_offset_requests_total",
			"cortex_ingest_storage_reader_partition_start_offset_failures_total"))
	})

	t.Run("should honor context deadline and not fail other in-flight requests issued while the canceled one was still running", func(t *testing.T) {
		t.Parallel()

		var (
			cluster, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg             = createTestKafkaConfig(clusterAddr, topicName)
			client               = createTestKafkaClient(t, kafkaCfg)
			reg                  = prometheus.NewPedanticRegistry()
			reader               = newPartitionOffsetClient(client, reg, logger)

			firstRequest         = atomic.NewBool(true)
			firstRequestReceived = make(chan struct{})
			firstRequestTimeout  = time.Second
		)

		// Write 2 records.
		produceRecord(ctx, t, client, topicName, partitionID, []byte("record 1"))
		produceRecord(ctx, t, client, topicName, partitionID, []byte("record 2"))
		t.Log("produced 2 records")

		// Delete the 1st record.
		adminClient := kadm.NewClient(client)
		advancePartitionStartTo := kadm.Offsets{}
		advancePartitionStartTo.Add(kadm.Offset{Topic: topicName, Partition: partitionID, At: 1})
		_, err := adminClient.DeleteRecords(ctx, advancePartitionStartTo)
		require.NoError(t, err)
		t.Log("advanced partition start offset to 1")

		expectedStartOffset := int64(1)

		// Slow down the 1st ListOffsets request.
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
			if firstRequest.CompareAndSwap(true, false) {
				close(firstRequestReceived)
				time.Sleep(2 * firstRequestTimeout)
			}
			return nil, nil, false
		})

		wg := sync.WaitGroup{}

		// Run the 1st FetchPartitionStartOffset() with a timeout which is expected to expire
		// before the request will succeed.
		runAsync(&wg, func() {
			ctxWithTimeout, cancel := context.WithTimeout(ctx, firstRequestTimeout)
			defer cancel()

			_, err := reader.FetchPartitionStartOffset(ctxWithTimeout, topicName, partitionID)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})

		// Run a 2nd FetchPartitionStartOffset() once the 1st request is received. This request
		// is expected to succeed.
		runAsyncAfter(&wg, firstRequestReceived, func() {
			offset, err := reader.FetchPartitionStartOffset(ctx, topicName, partitionID)
			require.NoError(t, err)
			assert.Equal(t, expectedStartOffset, offset)
		})

		wg.Wait()
	})
}

func TestPartitionOffsetClient_FetchPartitionsLastProducedOffsets(t *testing.T) {
	const (
		numPartitions = 3
		topicName     = "test"
	)

	var (
		ctx             = context.Background()
		logger          = log.NewNopLogger()
		allPartitionIDs = []int32{0, 1, 2}
	)

	t.Run("should return the last produced offsets, or -1 if the partition is empty", func(t *testing.T) {
		t.Parallel()

		var (
			_, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg       = createTestKafkaConfig(clusterAddr, topicName)
			client         = createTestKafkaClient(t, kafkaCfg)
			reg            = prometheus.NewPedanticRegistry()
			reader         = newPartitionOffsetClient(client, reg, logger)
		)

		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: -1, 1: -1, 2: -1}, offsets[topicName])

		// Write some records.
		produceRecord(ctx, t, client, topicName, 0, []byte("message 1"))
		produceRecord(ctx, t, client, topicName, 0, []byte("message 2"))
		produceRecord(ctx, t, client, topicName, 1, []byte("message 3"))

		offsets, err = reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: 1, 1: 0, 2: -1}, offsets[topicName])

		// Write more records.
		produceRecord(ctx, t, client, topicName, 0, []byte("message 4"))
		produceRecord(ctx, t, client, topicName, 1, []byte("message 5"))
		produceRecord(ctx, t, client, topicName, 2, []byte("message 6"))

		offsets, err = reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: 2, 1: 1, 2: 0}, offsets[topicName])

		// Fetch offsets for a subset of partitions.
		offsets, err = reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: {0, 2}})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: 2, 2: 0}, offsets[topicName])

		// A single topic was requested, so the "topic" label tracks its actual name.
		assert.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_ingest_storage_reader_last_produced_offset_failures_total Total number of failed requests to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_failures_total counter
			cortex_ingest_storage_reader_last_produced_offset_failures_total{partition="mixed",topic="test"} 0

			# HELP cortex_ingest_storage_reader_last_produced_offset_requests_total Total number of requests issued to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_requests_total counter
			cortex_ingest_storage_reader_last_produced_offset_requests_total{partition="mixed",topic="test"} 4
		`), "cortex_ingest_storage_reader_last_produced_offset_requests_total",
			"cortex_ingest_storage_reader_last_produced_offset_failures_total"))
	})

	t.Run("should not track any metric if no partition was requested", func(t *testing.T) {
		t.Parallel()

		var (
			_, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg       = createTestKafkaConfig(clusterAddr, topicName)
			client         = createTestKafkaClient(t, kafkaCfg)
			reg            = prometheus.NewPedanticRegistry()
			reader         = newPartitionOffsetClient(client, reg, logger)
		)

		// Write some records.
		produceRecord(ctx, t, client, topicName, 0, []byte("message 1"))
		produceRecord(ctx, t, client, topicName, 0, []byte("message 2"))
		produceRecord(ctx, t, client, topicName, 1, []byte("message 3"))

		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: {}})
		require.NoError(t, err)
		assert.Empty(t, offsets)

		assert.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(""),
			"cortex_ingest_storage_reader_last_produced_offset_requests_total",
			"cortex_ingest_storage_reader_last_produced_offset_failures_total"))
	})

	t.Run("should honor context deadline and not fail other in-flight requests issued while the canceled one was still running", func(t *testing.T) {
		t.Parallel()

		var (
			cluster, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg             = createTestKafkaConfig(clusterAddr, topicName)
			client               = createTestKafkaClient(t, kafkaCfg)
			reg                  = prometheus.NewPedanticRegistry()
			reader               = newPartitionOffsetClient(client, reg, logger)

			firstRequest         = atomic.NewBool(true)
			firstRequestReceived = make(chan struct{})
			firstRequestTimeout  = time.Second
		)

		// Write some records.
		produceRecord(ctx, t, client, topicName, 0, []byte("message 1"))
		produceRecord(ctx, t, client, topicName, 1, []byte("message 2"))
		expectedOffsets := map[int32]int64{0: 0, 1: 0, 2: -1}

		// Slow down the 1st ListOffsets request.
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
			if firstRequest.CompareAndSwap(true, false) {
				close(firstRequestReceived)
				time.Sleep(2 * firstRequestTimeout)
			}
			return nil, nil, false
		})

		wg := sync.WaitGroup{}

		// Run the 1st FetchPartitionsLastProducedOffsets() with a timeout which is expected to expire
		// before the request will succeed.
		runAsync(&wg, func() {
			ctxWithTimeout, cancel := context.WithTimeout(ctx, firstRequestTimeout)
			defer cancel()

			_, err := reader.FetchPartitionsLastProducedOffsets(ctxWithTimeout, map[string][]int32{topicName: allPartitionIDs})
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})

		// Run a 2nd FetchPartitionsLastProducedOffsets() once the 1st request is received. This request
		// is expected to succeed.
		runAsyncAfter(&wg, firstRequestReceived, func() {
			offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
			require.NoError(t, err)
			assert.Equal(t, expectedOffsets, offsets[topicName])
		})

		wg.Wait()
	})

	t.Run("should return error if response contains an unexpected topic", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		// Configure a short retry timeout.
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = time.Second

		client := createTestKafkaClient(t, kafkaCfg)
		reg := prometheus.NewPedanticRegistry()
		reader := newPartitionOffsetClient(client, reg, logger)

		cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()

			req := kreq.(*kmsg.ListOffsetsRequest)
			res := req.ResponseKind().(*kmsg.ListOffsetsResponse)
			res.Default()
			res.Topics = []kmsg.ListOffsetsResponseTopic{
				{Topic: topicName},
				{Topic: "another-unknown-topic"},
			}

			return res, nil, true
		})

		_, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.Error(t, err)
		require.ErrorContains(t, err, "unexpected topic in the response")
	})

	t.Run("should return error if response contains a 1 topic but it's not the expected one", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		// Configure a short retry timeout.
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = time.Second

		client := createTestKafkaClient(t, kafkaCfg)
		reg := prometheus.NewPedanticRegistry()
		reader := newPartitionOffsetClient(client, reg, logger)

		cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()

			req := kreq.(*kmsg.ListOffsetsRequest)
			res := req.ResponseKind().(*kmsg.ListOffsetsResponse)
			res.Default()
			res.Topics = []kmsg.ListOffsetsResponseTopic{
				{Topic: "another-unknown-topic"},
			}

			return res, nil, true
		})

		_, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.Error(t, err)
		require.ErrorContains(t, err, "unexpected topic in the response")
	})

	t.Run("should return error if response contains an error for a partition", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		// Configure a short retry timeout.
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = time.Second

		client := createTestKafkaClient(t, kafkaCfg)
		reg := prometheus.NewPedanticRegistry()
		reader := newPartitionOffsetClient(client, reg, logger)

		cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()

			req := kreq.(*kmsg.ListOffsetsRequest)
			res := req.ResponseKind().(*kmsg.ListOffsetsResponse)
			res.Default()
			res.Topics = []kmsg.ListOffsetsResponseTopic{
				{
					Topic: topicName,
					Partitions: []kmsg.ListOffsetsResponseTopicPartition{
						{
							Partition: 0,
							Offset:    1,
						}, {
							Partition: 0,
							ErrorCode: kerr.NotLeaderForPartition.Code,
						},
					},
				},
			}

			return res, nil, true
		})

		_, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.ErrorIs(t, err, kerr.NotLeaderForPartition)
	})

	t.Run("should fetch the offsets of multiple topics in a single request", func(t *testing.T) {
		t.Parallel()

		const (
			topic0 = "topic-0"
			topic1 = "topic-1"
		)

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topic0)

		// Create the second topic on the already-running cluster (testkafka.CreateCluster only seeds one topic).
		topic1Client := createTestKafkaClient(t, createTestKafkaConfig(clusterAddr, topic1))
		_, err := kadm.NewClient(topic1Client).CreateTopic(context.Background(), numPartitions, 1, nil, topic1)
		require.NoError(t, err)

		reg := prometheus.NewPedanticRegistry()
		client := createTestKafkaClient(t, createTestKafkaConfig(clusterAddr, topic0))
		reader := newPartitionOffsetClient(client, reg, logger)

		// topic0: partition 0 → 2 records (last offset 1), partition 1 → 1 record (last offset 0).
		// topic1: partition 0 → 1 record (last offset 0), partition 1 → empty (-1).
		produceRecord(ctx, t, client, topic0, 0, []byte("a"))
		produceRecord(ctx, t, client, topic0, 0, []byte("b"))
		produceRecord(ctx, t, client, topic0, 1, []byte("c"))
		produceRecord(ctx, t, client, topic1, 0, []byte("d"))

		// Count the ListOffsets requests issued to the cluster (set after producing, so only the offset fetch counts).
		listOffsetsRequests := atomic.NewInt64(0)
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			listOffsetsRequests.Inc()
			return nil, nil, false
		})

		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{
			topic0: {0, 1},
			topic1: {0, 1},
		})
		require.NoError(t, err)
		assert.Equal(t, map[string]map[int32]int64{
			topic0: {0: 1, 1: 0},
			topic1: {0: 0, 1: -1},
		}, offsets)

		// All topics and partitions are fetched in a single ListOffsets request (the fake cluster has one broker).
		assert.Equal(t, int64(1), listOffsetsRequests.Load())

		// Multiple topics were requested, so the "topic" label is tracked as "mixed".
		assert.NoError(t, promtest.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_ingest_storage_reader_last_produced_offset_failures_total Total number of failed requests to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_failures_total counter
			cortex_ingest_storage_reader_last_produced_offset_failures_total{partition="mixed",topic="mixed"} 0

			# HELP cortex_ingest_storage_reader_last_produced_offset_requests_total Total number of requests issued to get the last produced offset.
			# TYPE cortex_ingest_storage_reader_last_produced_offset_requests_total counter
			cortex_ingest_storage_reader_last_produced_offset_requests_total{partition="mixed",topic="mixed"} 1
		`), "cortex_ingest_storage_reader_last_produced_offset_requests_total",
			"cortex_ingest_storage_reader_last_produced_offset_failures_total"))
	})

	t.Run("should return error if the response is missing a requested topic-partition", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)
		client := createTestKafkaClient(t, createTestKafkaConfig(clusterAddr, topicName))
		reader := newPartitionOffsetClient(client, prometheus.NewPedanticRegistry(), logger)

		// Return a successful response that only includes partition 0, omitting the other requested partitions.
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()

			req := kreq.(*kmsg.ListOffsetsRequest)
			res := req.ResponseKind().(*kmsg.ListOffsetsResponse)
			res.Default()
			res.Topics = []kmsg.ListOffsetsResponseTopic{
				{
					Topic:      topicName,
					Partitions: []kmsg.ListOffsetsResponseTopicPartition{{Partition: 0, Offset: 1}},
				},
			}

			return res, nil, true
		})

		_, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.ErrorContains(t, err, "missing in the response")
	})

	t.Run("should refresh the metadata and retry the request while a partition has no leader in it", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)

		// Partition 0 has no leader in the first metadata the client under test gets, nor in the first it refreshes.
		leaderlessResponses := respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, 0, 2)

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: -1, 1: -1, 2: -1}, offsets[topicName])
		assert.Negative(t, leaderlessResponses.Load())
	})

	t.Run("should return the error if a partition has no leader for longer than the retry timeout", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = time.Second

		leaderlessResponses := respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, 0, math.MaxInt64)

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		startTime := time.Now()
		_, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.ErrorIs(t, err, kerr.LeaderNotAvailable)
		assert.GreaterOrEqual(t, time.Since(startTime), kafkaCfg.LastProducedOffsetRetryTimeout)

		// The client under test got the metadata more than once.
		assert.Less(t, leaderlessResponses.Load(), int64(math.MaxInt64-1))
	})

	t.Run("should retry the request with no time limit if the retry timeout is 0", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = 0

		leaderlessResponses := respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, 0, 2)

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: allPartitionIDs})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: -1, 1: -1, 2: -1}, offsets[topicName])
		assert.Negative(t, leaderlessResponses.Load())
	})

	t.Run("should return the context error if the context is done while a partition has no leader", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)
		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)

		respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, 0, math.MaxInt64)

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		// The context is done before the retry timeout elapses.
		reqCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()

		_, err := reader.FetchPartitionsLastProducedOffsets(reqCtx, map[string][]int32{topicName: allPartitionIDs})
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("should not interrupt a retried request when the retry timeout elapses", func(t *testing.T) {
		t.Parallel()

		cluster, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName)

		kafkaCfg := createTestKafkaConfig(clusterAddr, topicName)
		kafkaCfg.LastProducedOffsetRetryTimeout = time.Second

		leaderlessResponses := respondWithLeaderlessMetadata(ctx, t, cluster, kafkaCfg, topicName, 0, 2)

		// Once the partition has a leader, the response to the request takes as long as the retry timeout.
		cluster.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()
			time.Sleep(kafkaCfg.LastProducedOffsetRetryTimeout)
			return nil, nil, false
		})

		reader := newPartitionOffsetClient(createTestKafkaClient(t, kafkaCfg), prometheus.NewPedanticRegistry(), logger)

		// Only the partition with no leader is requested, so that no request is sent until it has a leader.
		offsets, err := reader.FetchPartitionsLastProducedOffsets(ctx, map[string][]int32{topicName: {0}})
		require.NoError(t, err)
		assert.Equal(t, map[int32]int64{0: -1}, offsets[topicName])
		assert.Negative(t, leaderlessResponses.Load())
	})
}

// respondWithLeaderlessMetadata makes cluster respond to the next numResponses Metadata requests for topicName
// with partitionID having no leader. It returns the number of such responses left, which is negative once
// cluster has responded with the actual metadata.
func respondWithLeaderlessMetadata(ctx context.Context, t *testing.T, cluster *kfake.Cluster, kafkaCfg KafkaConfig, topicName string, partitionID int32, numResponses int64) *atomic.Int64 {
	t.Helper()

	metadataTopic := kmsg.NewMetadataRequestTopic()
	metadataTopic.Topic = kmsg.StringPtr(topicName)
	metadataReq := kmsg.NewPtrMetadataRequest()
	metadataReq.Topics = []kmsg.MetadataRequestTopic{metadataTopic}
	metadataRes, err := metadataReq.RequestWith(ctx, createTestKafkaClient(t, kafkaCfg))
	require.NoError(t, err)
	require.Len(t, metadataRes.Topics, 1)

	leaderlessMetadata := *metadataRes
	leaderlessMetadata.Topics = slices.Clone(metadataRes.Topics)
	leaderlessMetadata.Topics[0].Partitions = slices.Clone(metadataRes.Topics[0].Partitions)
	for idx, partition := range leaderlessMetadata.Topics[0].Partitions {
		if partition.Partition == partitionID {
			leaderlessMetadata.Topics[0].Partitions[idx].Leader = -1
			leaderlessMetadata.Topics[0].Partitions[idx].ErrorCode = kerr.LeaderNotAvailable.Code
		}
	}

	leaderlessResponses := atomic.NewInt64(numResponses)
	cluster.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()

		req := kreq.(*kmsg.MetadataRequest)
		if len(req.Topics) != 1 || req.Topics[0].Topic == nil || *req.Topics[0].Topic != topicName {
			return nil, nil, false
		}
		if leaderlessResponses.Dec() < 0 {
			return nil, nil, false
		}

		res := leaderlessMetadata
		res.SetVersion(req.GetVersion())
		return &res, nil, true
	})

	return leaderlessResponses
}

func TestPartitionOffsetClient_ListTopicPartitionIDs(t *testing.T) {
	const (
		numPartitions = 3
		topicName     = "test"
	)

	var (
		ctx    = context.Background()
		logger = log.NewNopLogger()
	)

	t.Run("should return a list of partition IDs", func(t *testing.T) {
		t.Parallel()

		var (
			_, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg       = createTestKafkaConfig(clusterAddr, topicName)
			client         = createTestKafkaClient(t, kafkaCfg)
			reader         = newPartitionOffsetClient(client, nil, logger)
		)

		actualIDs, actualErr := reader.ListTopicPartitionIDs(ctx, topicName)
		require.NoError(t, actualErr)
		assert.Equal(t, []int32{0, 1, 2}, actualIDs)
	})

	t.Run("should return an error if Kafka request succeeds but the response contains an error for the topic", func(t *testing.T) {
		t.Parallel()

		const numPartitions = 3

		var (
			cluster, clusterAddr = testkafka.CreateCluster(t, numPartitions, topicName)
			kafkaCfg             = createTestKafkaConfig(clusterAddr, topicName)
			client               = createTestKafkaClient(t, kafkaCfg)
			reader               = newPartitionOffsetClient(client, nil, logger)
		)

		cluster.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			cluster.KeepControl()

			req := kreq.(*kmsg.MetadataRequest)
			res := req.ResponseKind().(*kmsg.MetadataResponse)
			res.Default()
			res.Topics = []kmsg.MetadataResponseTopic{
				{
					ErrorCode: kerr.UnknownServerError.Code,
					Topic:     pointerOf[string](topicName),
				},
			}

			return res, nil, true
		})

		_, actualErr := reader.ListTopicPartitionIDs(ctx, topicName)
		require.ErrorIs(t, actualErr, kerr.UnknownServerError)
	})
}

func pointerOf[T any](v T) *T {
	return &v
}

func TestNewListOffsetsRequest(t *testing.T) {
	req := newListOffsetsRequest()
	assert.Equal(t, int8(0), req.IsolationLevel)
	assert.Equal(t, int32(0), req.TimeoutMillis)
}
