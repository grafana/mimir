// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/atomic"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/costattribution/costattributionmodel"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/util/extract"
	util_test "github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/testkafka"
	"github.com/grafana/mimir/pkg/util/validation"
)

const compartmentsTestTopicFormat = "compartment-<read-compartment-id>"

func TestDistributor_Push_ShouldSupportCompartments(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "user")
	now := time.Now()

	const numCompartments = 3
	d, kafkaCluster, compartmentTopics := prepareCompartmentsTestDistributor(t, numCompartments)

	res, err := d.Push(ctx, &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "metric_a"}, makeSamples(now.UnixMilli(), 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_b"}, makeSamples(now.UnixMilli(), 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_c"}, makeSamples(now.UnixMilli(), 3), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_d"}, makeSamples(now.UnixMilli(), 4), nil, nil),
		},
		Metadata: []*mimirpb.MetricMetadata{
			{MetricFamilyName: "metric_a", Type: mimirpb.COUNTER},
			{MetricFamilyName: "metric_b", Type: mimirpb.GAUGE},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, emptyResponse, res)

	router := compartmentsTestRouter(numCompartments)

	// Collect records per topic and assert each compartment's records land only on its ring's single
	// active partition.
	metricsByTopic := map[string][]string{}
	for compartmentID, topic := range compartmentTopics {
		records := readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{topic}, numCompartments, time.Second)
		for _, record := range records {
			assert.Equal(t, int32(compartmentID), record.Partition, "topic %s records must land on partition %d (its ring's only active partition)", topic, compartmentID)
		}
		metricsByTopic[topic] = metricNamesFromRecords(t, records)
	}

	// All 4 metrics are present exactly once across all compartment topics.
	var allMetrics []string
	for _, metrics := range metricsByTopic {
		allMetrics = append(allMetrics, metrics...)
	}
	assert.ElementsMatch(t, []string{"metric_a", "metric_b", "metric_c", "metric_d"}, allMetrics)

	// Each metric (and its metadata) landed in the topic the router assigns it to.
	for _, metricName := range []string{"metric_a", "metric_b", "metric_c", "metric_d"} {
		expectedTopic := router.TopicForMetric("user", metricName)
		assert.Contains(t, metricsByTopic[expectedTopic], metricName, "metric %s should be in topic %s", metricName, expectedTopic)
	}

	// No records land on the default topic when compartments are enabled.
	assert.Empty(t, readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{kafkaTopic}, numCompartments, time.Second))
}

func TestDistributor_Push_Compartments_ShouldSplitSeriesByCompartmentEpochs(t *testing.T) {
	const userID = "user"
	ctx := user.InjectOrgID(context.Background(), userID)

	const numCompartments = 3
	d, kafkaCluster, compartmentTopics := prepareCompartmentsTestDistributor(t, numCompartments)

	// The compartment epoch with 3 read compartments starts at the last full hour, so it contains the
	// current time.
	migrationTo2Start := time.Now().Truncate(time.Hour).Add(-3 * time.Hour)
	routers := compartmentsTestEpochRouters(migrationTo2Start)
	d.compartmentRouters = func() *compartments.EpochRouters { return routers }

	metricName := compartmentsTestMetricName(t, userID, 1, 2)
	with1ReadCompartment := migrationTo2Start.Add(-time.Minute).UnixMilli()
	with2ReadCompartments := migrationTo2Start.Add(time.Hour).UnixMilli()
	with3ReadCompartments := migrationTo2Start.Add(3 * time.Hour).UnixMilli()

	_, err := d.Push(ctx, &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			seriesItems{metricName: metricName, sampleTimestamps: []int64{with1ReadCompartment, with2ReadCompartments, with3ReadCompartments}}.timeseries(),
			// A series without samples, histograms and exemplars is not written.
			seriesItems{metricName: "metric_without_timestamps"}.timeseries(),
		},
		Metadata: []*mimirpb.MetricMetadata{{MetricFamilyName: metricName, Type: mimirpb.COUNTER}},
	})
	require.NoError(t, err)

	// Each sample is in the read compartment of the compartment epoch of its timestamp. The metadata is
	// in the read compartment of the compartment epoch of the current time.
	expectedSeries := [][]seriesItems{
		{{metricName: metricName, sampleTimestamps: []int64{with1ReadCompartment}}},
		{{metricName: metricName, sampleTimestamps: []int64{with2ReadCompartments}}},
		{{metricName: metricName, sampleTimestamps: []int64{with3ReadCompartments}}},
	}
	expectedMetadata := [][]string{nil, nil, {metricName}}
	for compartment, topic := range compartmentTopics {
		series, metadata := seriesAndMetadataFromRecords(t, readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{topic}, numCompartments, time.Second))
		assert.Equal(t, expectedSeries[compartment], series, "read compartment %d", compartment)
		assert.Equal(t, expectedMetadata[compartment], metadata, "read compartment %d", compartment)
	}

	// The series is split once, into 3 parts.
	assert.Equal(t, 1, int(testutil.ToFloat64(d.compartmentSplitSeries)))
}

func TestDistributor_Push_Compartments_ShouldNotWriteToEmptyCompartments(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "user")

	const numCompartments = 3
	d, kafkaCluster, _ := prepareCompartmentsTestDistributor(t, numCompartments)
	router := compartmentsTestRouter(numCompartments)

	// Track which partitions receive a Produce request. Each compartment's only active partition equals
	// its compartment ID, so the partition uniquely identifies the compartment (the produce request
	// itself carries the topic by ID, not name).
	var mu sync.Mutex
	producedPartitions := map[int32]struct{}{}
	kafkaCluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		kafkaCluster.KeepControl()
		mu.Lock()
		for _, topic := range req.(*kmsg.ProduceRequest).Topics {
			for _, partition := range topic.Partitions {
				producedPartitions[partition.Partition] = struct{}{}
			}
		}
		mu.Unlock()
		return nil, nil, false
	})

	// A single series maps to exactly one read compartment; the others are empty and must not be written.
	_, err := d.Push(ctx, &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseries([]string{model.MetricNameLabel, "metric_a"}, makeSamples(time.Now().UnixMilli(), 1), nil, nil),
	}})
	require.NoError(t, err)

	expectedCompartment := router.CompartmentForMetric("user", "metric_a")

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, map[int32]struct{}{int32(expectedCompartment): {}}, producedPartitions,
		"only the non-empty compartment should receive a Produce request")
}

func TestDistributor_Push_Compartments_SoftErrorInOneCompartmentDoesNotCancelOthers(t *testing.T) {
	ctx := user.InjectOrgID(context.Background(), "user")
	now := time.Now()

	const numCompartments = 3
	d, kafkaCluster, compartmentTopics := prepareCompartmentsTestDistributor(t, numCompartments)
	router := compartmentsTestRouter(numCompartments)

	// metric_a and metric_d shard to two different read compartments (asserted below as a precondition),
	// so one compartment can fail while the other succeeds.
	const failMetric, okMetric = "metric_a", "metric_d"
	failCompartment := router.CompartmentForMetric("user", failMetric)
	okCompartment := router.CompartmentForMetric("user", okMetric)
	require.NotEqual(t, failCompartment, okCompartment, "test precondition: the two metrics must shard to different compartments")

	// Fail the failing compartment's Produce with a soft (bad-data) error: MessageTooLarge maps to
	// ErrWriteRequestDataItemTooLarge, a client error. A soft error must not cancel the other
	// compartments.
	//
	// In this test, each compartment's only active partition equals its compartment ID, and the produce
	// request carries the topic by ID (not name), so we match on the partition.
	kafkaCluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		kafkaCluster.KeepControl()
		for _, topic := range req.(*kmsg.ProduceRequest).Topics {
			for _, partition := range topic.Partitions {
				if partition.Partition == int32(failCompartment) {
					return testkafka.CreateProduceResponseError(req.GetVersion(), topic.Topic, partition.Partition, kerr.MessageTooLarge), nil, true
				}
			}
		}
		return nil, nil, false
	})

	// Inject a cleanup function so we can assert it's called exactly once.
	cleanupCount := atomic.NewInt64(0)
	origPush := d.PushWithMiddlewares
	d.PushWithMiddlewares = func(ctx context.Context, req *Request) error {
		req.AddCleanup(func() { cleanupCount.Inc() })
		return origPush(ctx, req)
	}

	_, err := d.Push(ctx, &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseries([]string{model.MetricNameLabel, failMetric}, makeSamples(now.UnixMilli(), 1), nil, nil),
		makeTimeseries([]string{model.MetricNameLabel, okMetric}, makeSamples(now.UnixMilli(), 2), nil, nil),
	}})

	// The soft error makes the whole request fail with a client (4xx / bad-data) error.
	requirePushErrorWithCause(t, err, codes.InvalidArgument, mimirpb.ERROR_CAUSE_BAD_DATA)

	// Cleanup ran exactly once even though one compartment failed.
	assert.Equal(t, int64(1), cleanupCount.Load())

	// The soft error did not cancel the other compartment: its record landed.
	okRecords := readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{compartmentTopics[okCompartment]}, numCompartments, time.Second)
	assert.Contains(t, metricNamesFromRecords(t, okRecords), okMetric)

	// The failing compartment stored nothing.
	assert.Empty(t, readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{compartmentTopics[failCompartment]}, numCompartments, time.Second))
}

func TestDistributor_Push_Compartments_HardErrorCancelsOtherCompartments(t *testing.T) {
	const (
		userID          = "user"
		numCompartments = 3
	)
	now := time.Now()

	d, kafkaCluster, _ := prepareCompartmentsTestDistributor(t, numCompartments)
	router := compartmentsTestRouter(numCompartments)

	// metric_a and metric_d shard to two different read compartments (asserted below as a precondition).
	const failMetric, slowMetric = "metric_a", "metric_d"
	failCompartment := router.CompartmentForMetric(userID, failMetric)
	slowCompartment := router.CompartmentForMetric(userID, slowMetric)
	require.NotEqual(t, failCompartment, slowCompartment, "test precondition: the two metrics must shard to different compartments")

	// The write of the failing compartment returns a hard error.
	kafkaCluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		kafkaCluster.KeepControl()
		topic := req.(*kmsg.ProduceRequest).Topics[0]
		return testkafka.CreateProduceResponseError(req.GetVersion(), topic.Topic, topic.Partitions[0].Partition, kerr.TopicAuthorizationFailed), nil, true
	})

	// The max series limit check of the slow compartment blocks until its context is done.
	var slowCtx context.Context
	usageTracker := &usageTrackerClientMock{}
	usageTracker.On("CanTrackAsync", mock.Anything).Return(false)
	usageTracker.On("TrackSeries", mock.Anything, compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, failCompartment), mock.Anything).Return([]uint64(nil), nil)
	usageTracker.On("TrackSeries", mock.Anything, compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, slowCompartment), mock.Anything).Run(func(args mock.Arguments) {
		slowCtx = args.Get(0).(context.Context)
		<-slowCtx.Done()
	}).Return([]uint64(nil), context.Canceled)
	d.cfg.UsageTrackerEnabled = true
	d.usageTrackerClient = usageTracker

	// The timeout only stops the test if the hard error doesn't cancel the slow compartment.
	ctx, cancel := context.WithTimeout(user.InjectOrgID(context.Background(), userID), 10*time.Second)
	defer cancel()

	_, err := d.Push(ctx, &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseries([]string{model.MetricNameLabel, failMetric}, makeSamples(now.UnixMilli(), 1), nil, nil),
		makeTimeseries([]string{model.MetricNameLabel, slowMetric}, makeSamples(now.UnixMilli(), 2), nil, nil),
	}})
	requirePushErrorWithCause(t, err, codes.Internal, mimirpb.ERROR_CAUSE_UNKNOWN)
	require.ErrorContains(t, err, "TOPIC_AUTHORIZATION_FAILED")
	require.ErrorContains(t, context.Cause(slowCtx), "the write of another read compartment failed")
}

func TestDistributor_Push_Compartments_ReceivedMetrics(t *testing.T) {
	const (
		userID          = "user"
		numCompartments = 3
		// Different from the size of the decoded request, to check that the received bytes use the body size.
		bodySize = 12345
	)

	// metric_a and metric_d shard to two different read compartments (asserted below as a precondition).
	const metricA, metricD = "metric_a", "metric_d"
	router := compartmentsTestRouter(numCompartments)
	compartmentA := router.CompartmentForMetric(userID, metricA)
	compartmentD := router.CompartmentForMetric(userID, metricD)
	require.NotEqual(t, compartmentA, compartmentD)

	now := time.Now().UnixMilli()
	source := &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, metricA, "team", "one"}, makeSamples(now, 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricA, "team", "two"}, makeSamples(now, 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricD, "team", "one"}, makeSamples(now, 3), nil, makeExemplars([]string{"trace_id", "xxx"}, now, 1)),
			makeTimeseries([]string{model.MetricNameLabel, metricD, "team", "two"}, nil, makeHistograms(now, util_test.GenerateTestHistogram(1)), nil),
			makeTimeseries([]string{model.MetricNameLabel, metricD, "team", "three"}, makeSamples(now, 4), nil, nil),
		},
		Metadata: []*mimirpb.MetricMetadata{{MetricFamilyName: metricD, Type: mimirpb.GAUGE}},
	}
	histogramBuckets := source.Timeseries[3].Histograms[0].BucketCount()
	var hashes []uint64
	for _, ts := range source.Timeseries {
		hashes = append(hashes, labels.StableHash(mimirpb.FromLabelAdaptersToLabels(ts.Labels)))
	}
	hashesA, hashesD := hashes[:2], hashes[2:]

	type receivedMetrics struct {
		samples, histograms, histogramBuckets, exemplars, metadata, bytes int
		samplesByTeam                                                     map[string]int
	}
	allReceived := receivedMetrics{
		samples: 5, histograms: 1, histogramBuckets: histogramBuckets, exemplars: 1, metadata: 1, bytes: bodySize,
		samplesByTeam: map[string]int{"one": 2, "two": 2, "three": 1},
	}

	testCases := map[string]struct {
		rejectedHashesA []uint64
		rejectedHashesD []uint64
		trackErrA       error
		trackErrD       error
		writeFailsInA   bool
		expectedErr     string
		expected        receivedMetrics
	}{
		"counts everything when all the read compartments accept all their series": {
			expected: allReceived,
		},
		"doesn't count the rejected series, but counts the whole body size": {
			rejectedHashesD: hashesD[:1],
			expectedErr:     "1 series were rejected",
			expected: receivedMetrics{
				samples: 4, histograms: 1, histogramBuckets: histogramBuckets, metadata: 1, bytes: bodySize,
				samplesByTeam: map[string]int{"one": 1, "two": 2, "three": 1},
			},
		},
		"counts the metadata and the whole body size when one read compartment rejects all its series": {
			rejectedHashesD: hashesD,
			expectedErr:     "3 series were rejected",
			expected: receivedMetrics{
				samples: 2, metadata: 1, bytes: bodySize,
				samplesByTeam: map[string]int{"one": 1, "two": 1},
			},
		},
		"counts only the metadata and the whole body size when all the read compartments reject all their series": {
			rejectedHashesA: hashesA,
			rejectedHashesD: hashesD,
			expectedErr:     "5 series were rejected",
			expected:        receivedMetrics{metadata: 1, bytes: bodySize},
		},
		"counts the other read compartment when the limit check of one read compartment fails": {
			trackErrA:   errors.New("usage-tracker service is unavailable"),
			expectedErr: "failed to enforce max series limit",
			expected: receivedMetrics{
				samples: 3, histograms: 1, histogramBuckets: histogramBuckets, exemplars: 1, metadata: 1, bytes: bodySize,
				samplesByTeam: map[string]int{"one": 1, "two": 1, "three": 1},
			},
		},
		"counts only the whole body size when the limit checks of all the read compartments fail": {
			trackErrA:   errors.New("usage-tracker service is unavailable"),
			trackErrD:   errors.New("usage-tracker service is unavailable"),
			expectedErr: "failed to enforce max series limit",
			expected:    receivedMetrics{bytes: bodySize},
		},
		"counts everything when the write of one read compartment fails": {
			writeFailsInA: true,
			expectedErr:   ring.ErrNoActivePartitionFound.Error(),
			expected:      allReceived,
		},
	}

	for testName, testData := range testCases {
		t.Run(testName, func(t *testing.T) {
			activePartitions := map[int][]int32{}
			for c := 0; c < numCompartments; c++ {
				// The write to a read compartment without an active partition fails.
				if c != compartmentA || !testData.writeFailsInA {
					activePartitions[c] = []int32{int32(c)}
				}
			}
			d, _, _ := prepareCompartmentsTestDistributorWithActivePartitions(t, numCompartments, activePartitions)

			limits := prepareDefaultLimits()
			limits.MaxGlobalExemplarsPerUser = 10
			limits.MaxCostAttributionCardinality = 10
			limits.CostAttributionBaseTrackers = costattributionmodel.TrackerConfigs{
				costattributionmodel.DefaultTrackerName: {Labels: costattributionmodel.Labels{{Input: "team"}}},
			}
			d.limits = validation.NewOverrides(*limits, nil)
			attributionReg := prometheus.NewRegistry()
			var err error
			d.costAttributionMgr, err = costattribution.NewManager(5*time.Second, 10*time.Second, log.NewNopLogger(), d.limits, prometheus.NewRegistry(), attributionReg)
			require.NoError(t, err)

			trackerUserA := compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, compartmentA)
			trackerUserD := compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, compartmentD)
			usageTracker := &usageTrackerClientMock{}
			usageTracker.On("CanTrackAsync", mock.Anything).Return(false)
			usageTracker.On("TrackSeries", mock.Anything, trackerUserA, hashesA).Return(testData.rejectedHashesA, testData.trackErrA)
			usageTracker.On("TrackSeries", mock.Anything, trackerUserD, hashesD).Return(testData.rejectedHashesD, testData.trackErrD)
			d.cfg.UsageTrackerEnabled = true
			d.usageTrackerClient = usageTracker

			// The push changes the request, so each test case decodes its own copy.
			wire, err := source.Marshal()
			require.NoError(t, err)
			var decoded mimirpb.PreallocWriteRequest
			require.NoError(t, decoded.Unmarshal(wire))
			request := NewParsedRequest(&decoded.WriteRequest, bodySize)

			err = d.PushWithMiddlewares(user.InjectOrgID(t.Context(), userID), request)
			if testData.expectedErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testData.expectedErr)
			}

			value := func(counter *prometheus.CounterVec) int {
				return int(testutil.ToFloat64(counter.WithLabelValues(userID)))
			}
			actual := receivedMetrics{
				samples:          value(d.receivedSamples),
				histograms:       value(d.receivedNativeHistogramSamples),
				histogramBuckets: value(d.receivedNativeHistogramBuckets),
				exemplars:        value(d.receivedExemplars),
				metadata:         value(d.receivedMetadata),
				bytes:            value(d.receivedBytes),
			}
			families, err := attributionReg.Gather()
			require.NoError(t, err)
			for _, family := range families {
				if family.GetName() != "cortex_distributor_received_attributed_samples_total" {
					continue
				}
				actual.samplesByTeam = map[string]int{}
				for _, metric := range family.GetMetric() {
					for _, label := range metric.GetLabel() {
						if label.GetName() == "team" {
							actual.samplesByTeam[label.GetValue()] = int(metric.GetCounter().GetValue())
						}
					}
				}
			}
			require.Equal(t, testData.expected, actual)
		})
	}
}

// requirePushErrorWithCause asserts that err is a gRPC status error with the given code and cause detail.
func requirePushErrorWithCause(t *testing.T, err error, expectedCode codes.Code, expectedCause mimirpb.ErrorCause) {
	t.Helper()

	require.Error(t, err)
	stat, ok := grpcutil.ErrorToStatus(err)
	require.True(t, ok, "expected a gRPC status error, got %T: %v", err, err)
	require.Equal(t, expectedCode, stat.Code())

	details := stat.Details()
	require.Len(t, details, 1)
	errDetails, ok := details[0].(*mimirpb.ErrorDetails)
	require.True(t, ok)
	require.Equal(t, expectedCause, errDetails.Cause)
}

// metricNamesFromRecords deserializes the given Kafka records and returns the metric names of all
// timeseries they contain.
func metricNamesFromRecords(t testing.TB, records []*kgo.Record) []string {
	t.Helper()

	var names []string
	for _, record := range records {
		parsed := mimirpb.PreallocWriteRequest{}
		require.NoError(t, ingest.DeserializeRecordContent(record.Value, &parsed, ingest.ParseRecordVersion(record)))
		for _, ts := range parsed.Timeseries {
			name, err := extract.UnsafeMetricNameFromLabelAdapters(ts.Labels)
			require.NoError(t, err)
			names = append(names, string(name))
		}
	}
	return names
}

// seriesAndMetadataFromRecords deserializes the given Kafka records and returns the items of their
// series and the metric names of their metadata.
func seriesAndMetadataFromRecords(t testing.TB, records []*kgo.Record) ([]seriesItems, []string) {
	t.Helper()

	var (
		series   []seriesItems
		metadata []string
	)
	for _, record := range records {
		parsed := mimirpb.PreallocWriteRequest{}
		require.NoError(t, ingest.DeserializeRecordContent(record.Value, &parsed, ingest.ParseRecordVersion(record)))
		for _, ts := range parsed.Timeseries {
			series = append(series, seriesItemsOf(t, ts.TimeSeries))
		}
		for _, m := range parsed.Metadata {
			metadata = append(metadata, m.MetricFamilyName)
		}
	}
	return series, metadata
}

func readAllRecordsFromKafkaTopics(t testing.TB, kafkaAddresses []string, topics []string, numPartitions int32, timeout time.Duration) []*kgo.Record {
	topicOffsets := make(map[string]map[int32]kgo.Offset, len(topics))
	for _, topic := range topics {
		offsets := make(map[int32]kgo.Offset, numPartitions)
		for partitionID := int32(0); partitionID < numPartitions; partitionID++ {
			offsets[partitionID] = kgo.NewOffset().AtStart()
		}
		topicOffsets[topic] = offsets
	}

	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaAddresses...),
		kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
		kgo.FetchMaxWait(timeout/4),
		kgo.ConsumePartitions(topicOffsets))
	require.NoError(t, err)
	t.Cleanup(kafkaClient.Close)

	var records []*kgo.Record
	for {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		fetches := kafkaClient.PollFetches(ctx)
		cancel()

		if err := fetches.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			t.Fatal(err)
		}

		fetches.EachRecord(func(record *kgo.Record) {
			records = append(records, record)
		})
	}

	return records
}

// prepareCompartmentsTestDistributor sets up a distributor with compartments enabled and a Kafka
// cluster seeded with the default topic plus one topic per read compartment. Each compartment ring has
// a single active partition equal to its compartment ID, so the topic a record lands on identifies the
// compartment and the partition confirms its own ring was used. It returns the distributor, the Kafka
// cluster, and the per-compartment topic names.
func prepareCompartmentsTestDistributor(t *testing.T, numCompartments int) (*Distributor, *kfake.Cluster, []string) {
	t.Helper()

	activePartitions := make(map[int][]int32, numCompartments)
	for c := 0; c < numCompartments; c++ {
		activePartitions[c] = []int32{int32(c)}
	}

	return prepareCompartmentsTestDistributorWithActivePartitions(t, numCompartments, activePartitions)
}

// prepareCompartmentsTestDistributorWithActivePartitions is like prepareCompartmentsTestDistributor but
// lets the caller choose each compartment ring's active partitions.
func prepareCompartmentsTestDistributorWithActivePartitions(t *testing.T, numCompartments int, activePartitions map[int][]int32) (*Distributor, *kfake.Cluster, []string) {
	t.Helper()

	router := compartmentsTestRouter(numCompartments)
	compartmentTopics := make([]string, numCompartments)
	for i := range compartmentTopics {
		compartmentTopics[i] = router.TopicForCompartment(i)
	}

	// Run one broker per read compartment and pin each compartment's active partition (== its ID) to its
	// own broker, so each compartment's Produce request is sent independently rather than batched with
	// the others. This lets tests fail one compartment's write without disturbing the others.
	kafkaCluster, _ := testkafka.CreateCluster(t, int32(numCompartments), kafkaTopic,
		func() []kfake.Opt { return []kfake.Opt{kfake.SeedTopics(int32(numCompartments), compartmentTopics...)} },
		testkafka.WithNumBrokers(numCompartments),
	)
	for c := 0; c < numCompartments; c++ {
		require.NoError(t, kafkaCluster.MoveTopicPartition(compartmentTopics[c], int32(c), int32(c)))
	}

	distributors, _, _, _ := prepare(t, prepConfig{
		numDistributors:             1,
		ingestStorageEnabled:        true,
		ingestStoragePartitions:     int32(numCompartments),
		ingestStorageKafka:          kafkaCluster,
		numCompartments:             numCompartments,
		compartmentActivePartitions: activePartitions,
		limits:                      prepareDefaultLimits(),
		configure: func(cfg *Config) {
			cfg.Compartments.Enabled = true
			cfg.Compartments.Read.NumCompartments = numCompartments
			cfg.IngestStorageConfig.KafkaConfig.Topic = compartmentsTestTopicFormat
		},
	})
	require.Len(t, distributors, 1)

	return distributors[0], kafkaCluster, compartmentTopics
}

func compartmentsTestRouter(numCompartments int) *compartments.TopicRouter {
	return compartments.NewTopicRouter(numCompartments, func(readCompartmentID int) string {
		return compartments.ReplaceReadCompartment(compartmentsTestTopicFormat, readCompartmentID)
	})
}

// compartmentsTestStaticRouters returns the routers of one static compartment epoch with
// numCompartments read compartments.
func compartmentsTestStaticRouters(numCompartments int) *compartments.EpochRouters {
	return compartments.NewEpochRouters(compartments.Epochs{{Type: compartments.EpochTypeStatic, ReadCompartments: numCompartments}})
}

// compartmentsTestEpochRouters returns the routers of these compartment epochs: 1 read compartment, a
// migration to 2 read compartments from migrationTo2Start, 2 read compartments one hour later, a
// migration to 3 read compartments two hours later, and 3 read compartments three hours later. The
// migrations route all the series with the larger number of read compartments.
func compartmentsTestEpochRouters(migrationTo2Start time.Time) *compartments.EpochRouters {
	return compartments.NewEpochRouters(compartments.Epochs{
		{Type: compartments.EpochTypeStatic, ReadCompartments: 1},
		{Type: compartments.EpochTypeMigration, Start: migrationTo2Start, FromReadCompartments: 1, ToReadCompartments: 2, MigratedPercent: 100},
		{Type: compartments.EpochTypeStatic, Start: migrationTo2Start.Add(time.Hour), ReadCompartments: 2},
		{Type: compartments.EpochTypeMigration, Start: migrationTo2Start.Add(2 * time.Hour), FromReadCompartments: 2, ToReadCompartments: 3, MigratedPercent: 100},
		{Type: compartments.EpochTypeStatic, Start: migrationTo2Start.Add(3 * time.Hour), ReadCompartments: 3},
	})
}

// compartmentsTestMetricName returns a metric name that is in the read compartment
// compartmentWith2ReadCompartments when there are 2 read compartments, and in the read compartment
// compartmentWith3ReadCompartments when there are 3 read compartments.
func compartmentsTestMetricName(t *testing.T, userID string, compartmentWith2ReadCompartments, compartmentWith3ReadCompartments int) string {
	t.Helper()

	with2ReadCompartments, with3ReadCompartments := compartments.NewRouter(2), compartments.NewRouter(3)
	for i := 0; i < 1000; i++ {
		metricName := "metric_" + strconv.Itoa(i)
		if with2ReadCompartments.CompartmentForMetric(userID, metricName) == compartmentWith2ReadCompartments &&
			with3ReadCompartments.CompartmentForMetric(userID, metricName) == compartmentWith3ReadCompartments {
			return metricName
		}
	}
	require.FailNow(t, "no metric name found", "read compartment %d with 2 read compartments and %d with 3 read compartments", compartmentWith2ReadCompartments, compartmentWith3ReadCompartments)
	return ""
}
