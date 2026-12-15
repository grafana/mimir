// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
)

func TestDistributor_CompartmentsReleaseDecodedRequestBeforeAcknowledgement(t *testing.T) {
	d, cluster, topics := prepareCompartmentsTestDistributor(t, 3)
	acknowledge := make(chan struct{})
	unblockAcks := sync.OnceFunc(func() { close(acknowledge) })
	t.Cleanup(unblockAcks)
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.SleepControl(func() { <-acknowledge })
		return nil, nil, false
	})

	source := &mimirpb.WriteRequest{}
	var expectedNames []string
	expectedSamples := map[string][]mimirpb.Sample{}
	for i := 0; i < 64; i++ {
		name := fmt.Sprintf("release_metric_%d", i)
		expectedNames = append(expectedNames, name)
		source.Timeseries = append(source.Timeseries, mockWriteRequest([]mimirpb.LabelAdapter{{Name: "__name__", Value: name}}, float64(i), time.Now().UnixMilli()).Timeseries...)
		expectedSamples[name] = source.Timeseries[len(source.Timeseries)-1].Samples
	}
	wire, err := source.Marshal()
	require.NoError(t, err)
	var decoded mimirpb.PreallocWriteRequest
	require.NoError(t, decoded.Unmarshal(wire))
	cts, _ := getCompartmentTokensForWriteRequest(d.compartmentRouter, d.compartmentRouters(), "user", &decoded.WriteRequest)
	require.Len(t, cts, 3)

	var releaseCount atomic.Int32
	released := make(chan struct{})
	inputSize := decoded.Size()
	request := newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
		return &decoded.WriteRequest, func() {
			releaseCount.Add(1)
			mimirpb.ReuseSlice(decoded.Timeseries)
			decoded = mimirpb.PreallocWriteRequest{}
			for i := range wire {
				wire[i] = 0xff
			}
			close(released)
		}, inputSize, nil
	})
	done := make(chan error, 1)
	go func() { done <- d.PushWithMiddlewares(user.InjectOrgID(t.Context(), "user"), request) }()

	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("decoded input was not released before acknowledgements")
	}
	require.Equal(t, int64(1), d.inflightPushRequests.Load())
	select {
	case err := <-done:
		t.Fatalf("push completed before acknowledgement: %v", err)
	default:
	}

	unblockAcks()
	require.NoError(t, <-done)
	records := readAllRecordsFromKafkaTopics(t, cluster.ListenAddrs(), topics, 3, time.Second)
	require.ElementsMatch(t, expectedNames, metricNamesFromRecords(t, records))
	seen := map[string]bool{}
	for _, record := range records {
		seen[record.Topic] = true
		var stored mimirpb.PreallocWriteRequest
		require.NoError(t, ingest.DeserializeRecordContent(record.Value, &stored, ingest.ParseRecordVersion(record)))
		for _, series := range stored.Timeseries {
			require.Len(t, series.Labels, 1)
			require.Equal(t, expectedSamples[series.Labels[0].Value], series.Samples)
		}
	}
	require.Len(t, seen, 3)
	require.Equal(t, int32(1), releaseCount.Load())
	require.Zero(t, d.inflightPushRequests.Load())
}

func TestDistributor_CompartmentsReleaseDecodedRequestWithSplitSeriesBeforeAcknowledgement(t *testing.T) {
	const (
		userID          = "user"
		numCompartments = 3
		numSeries       = 16
	)
	d, cluster, topics := prepareCompartmentsTestDistributor(t, numCompartments)

	// The compartment epoch with 3 read compartments starts at the last full hour, so it contains the
	// current time.
	migrationTo2Start := time.Now().Truncate(time.Hour).Add(-3 * time.Hour)
	routers := compartmentsTestEpochRouters(migrationTo2Start)
	d.compartmentRouters = func() *compartments.EpochRouters { return routers }

	acknowledge := make(chan struct{})
	unblockAcks := sync.OnceFunc(func() { close(acknowledge) })
	t.Cleanup(unblockAcks)
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.SleepControl(func() { <-acknowledge })
		return nil, nil, false
	})

	// Each series has one sample in each read compartment, so the distributor splits it into three parts.
	metricName := compartmentsTestMetricName(t, userID, 1, 2)
	timestampsByCompartment := []int64{
		migrationTo2Start.Add(-time.Minute).UnixMilli(),
		migrationTo2Start.Add(time.Hour).UnixMilli(),
		migrationTo2Start.Add(3 * time.Hour).UnixMilli(),
	}
	source := &mimirpb.WriteRequest{}
	expectedSamplesByCompartment := make([]map[string][]mimirpb.Sample, numCompartments)
	for compartment := range expectedSamplesByCompartment {
		expectedSamplesByCompartment[compartment] = map[string][]mimirpb.Sample{}
	}
	for i := 0; i < numSeries; i++ {
		series := &mimirpb.TimeSeries{Labels: []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: metricName}, {Name: "series", Value: strconv.Itoa(i)}}}
		for compartment, timestamp := range timestampsByCompartment {
			sample := mimirpb.Sample{TimestampMs: timestamp, Value: float64(i*numCompartments + compartment)}
			series.Samples = append(series.Samples, sample)
			expectedSamplesByCompartment[compartment][mimirpb.FromLabelAdaptersToString(series.Labels)] = []mimirpb.Sample{sample}
		}
		source.Timeseries = append(source.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: series})
	}
	wire, err := source.Marshal()
	require.NoError(t, err)
	var decoded mimirpb.PreallocWriteRequest
	require.NoError(t, decoded.Unmarshal(wire))

	// garbage has labels and samples of the same size as the series, but different values.
	garbage := mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
		Labels:  []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: strings.Repeat("x", len(metricName))}, {Name: "series", Value: "xx"}},
		Samples: []mimirpb.Sample{{TimestampMs: 1, Value: -1}},
	}}

	var releaseCount atomic.Int32
	released := make(chan struct{})
	inputSize := decoded.Size()
	request := newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
		return &decoded.WriteRequest, func() {
			releaseCount.Add(1)
			// The split appended the parts of the series to decoded.Timeseries, so they are released too.
			mimirpb.ReuseSlice(decoded.Timeseries)
			decoded = mimirpb.PreallocWriteRequest{}
			for i := range wire {
				wire[i] = 0xff
			}
			// Get the released series from the pools again and overwrite them with garbage. If the
			// distributor still uses a part of a split series after the release, the Kafka records change.
			for range numSeries * numCompartments {
				mimirpb.DeepCopyTimeseries(mimirpb.PreallocTimeseries{}, garbage, true, true)
			}
			close(released)
		}, inputSize, nil
	})
	done := make(chan error, 1)
	go func() { done <- d.PushWithMiddlewares(user.InjectOrgID(t.Context(), userID), request) }()

	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("decoded input was not released before acknowledgements")
	}
	select {
	case err := <-done:
		t.Fatalf("push completed before acknowledgement: %v", err)
	default:
	}

	unblockAcks()
	require.NoError(t, <-done)
	for compartment, topic := range topics {
		actualSamples := map[string][]mimirpb.Sample{}
		for _, record := range readAllRecordsFromKafkaTopics(t, cluster.ListenAddrs(), []string{topic}, numCompartments, time.Second) {
			var stored mimirpb.PreallocWriteRequest
			require.NoError(t, ingest.DeserializeRecordContent(record.Value, &stored, ingest.ParseRecordVersion(record)))
			for _, series := range stored.Timeseries {
				actualSamples[mimirpb.FromLabelAdaptersToString(series.Labels)] = series.Samples
			}
		}
		require.Equal(t, expectedSamplesByCompartment[compartment], actualSamples, "read compartment %d", compartment)
	}
	require.Equal(t, int32(1), releaseCount.Load())
	require.Zero(t, d.inflightPushRequests.Load())
}

func TestDistributor_CompartmentsPreparationFailureProducesNothing(t *testing.T) {
	const numCompartments = 3

	// The last compartment has no active partition, so preparing it fails after the earlier
	// compartments have been serialized.
	d, cluster, topics, reg := prepareCompartmentsTestDistributorWithActivePartitions(t, numCompartments, map[int][]int32{0: {0}, 1: {1}})

	body := &mimirpb.WriteRequest{}
	for i := 0; i < 64; i++ {
		body.Timeseries = append(body.Timeseries, mockWriteRequest([]mimirpb.LabelAdapter{{Name: "__name__", Value: fmt.Sprintf("release_metric_%d", i)}}, float64(i), time.Now().UnixMilli()).Timeseries...)
	}
	cts, _ := getCompartmentTokensForWriteRequest(d.compartmentRouter, d.compartmentRouters(), "user", body)
	require.Len(t, cts, numCompartments)

	var releaseCount atomic.Int32
	request := newRequest(func() (*mimirpb.WriteRequest, func(), int, error) {
		return body, func() { releaseCount.Add(1) }, body.Size(), nil
	})

	err := d.PushWithMiddlewares(user.InjectOrgID(t.Context(), "user"), request)
	require.ErrorIs(t, err, ring.ErrNoActivePartitionFound)

	metrics, err := reg.Gather()
	require.NoError(t, err)
	var serializedCompartments uint64
	for _, metric := range metrics {
		if metric.GetName() == "cortex_ingest_storage_writer_serialize_duration_seconds" {
			serializedCompartments = metric.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	require.Equal(t, uint64(numCompartments-1), serializedCompartments)

	require.Equal(t, int32(1), releaseCount.Load())
	require.Zero(t, d.inflightPushRequests.Load())
	require.Zero(t, d.inflightPushRequestsBytes.Load())
	require.Empty(t, readAllRecordsFromKafkaTopics(t, cluster.ListenAddrs(), topics, numCompartments, time.Second))
}
