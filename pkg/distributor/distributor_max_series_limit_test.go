// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/tenant"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/util/testkafka"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestDistributor_Push_ShouldEnforceMaxSeriesLimits(t *testing.T) {
	const (
		userID = "user-1"
	)

	now := time.Now()

	// To keep this test simpler, every test case creates the same write request.
	createWriteRequest := func() *mimirpb.WriteRequest {
		return &mimirpb.WriteRequest{
			Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{model.MetricNameLabel, "series_1"}, makeSamples(now.UnixMilli(), 1), nil, makeExemplars([]string{"trace_id", "xxx"}, now.UnixMilli(), 1)),
				makeTimeseries([]string{model.MetricNameLabel, "series_2"}, makeSamples(now.UnixMilli(), 2), nil, nil),
				makeTimeseries([]string{model.MetricNameLabel, "series_3"}, makeSamples(now.UnixMilli(), 3), nil, nil),
				makeTimeseries([]string{model.MetricNameLabel, "series_4"}, makeSamples(now.UnixMilli(), 4), nil, nil),
				makeTimeseries([]string{model.MetricNameLabel, "series_5"}, makeSamples(now.UnixMilli(), 5), nil, nil),
			},
		}
	}

	// Pre-compute the series hashes.
	sampleReq := createWriteRequest()
	series1Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(sampleReq.Timeseries[0].Labels))
	series2Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(sampleReq.Timeseries[1].Labels))
	series3Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(sampleReq.Timeseries[2].Labels))
	series4Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(sampleReq.Timeseries[3].Labels))
	series5Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(sampleReq.Timeseries[4].Labels))

	testCases := map[string]struct {
		orgID                                 string
		expectedTrackedUserID                 string
		expectedMetricUserID                  string
		trackSeriesRejectedHashes             []uint64
		trackSeriesErr                        error
		expectedAcceptedSeries                []string
		expectedResourceExhaustedErrorCode    bool
		expectedFailedToEnforceSeriesLimitErr bool
		canTrackAsync                         bool
		activeSeriesLimitResponseCode         int
	}{
		"no series rejected": {
			expectedAcceptedSeries:             []string{"series_1", "series_2", "series_3", "series_4", "series_5"},
			expectedResourceExhaustedErrorCode: false,
			canTrackAsync:                      false,
		},
		"some series rejected": {
			trackSeriesRejectedHashes:          []uint64{series4Hash, series2Hash}, // Rejected hashes in different order than series in the request.
			expectedAcceptedSeries:             []string{"series_1", "series_3", "series_5"},
			expectedResourceExhaustedErrorCode: true,
			canTrackAsync:                      false,
		},
		"all series rejected": {
			trackSeriesRejectedHashes:          []uint64{series1Hash, series2Hash, series3Hash, series4Hash, series5Hash},
			expectedAcceptedSeries:             []string{},
			expectedResourceExhaustedErrorCode: true,
			canTrackAsync:                      false,
		},
		"some series rejected with 400 response code": {
			trackSeriesRejectedHashes:          []uint64{series4Hash, series2Hash},
			expectedAcceptedSeries:             []string{"series_1", "series_3", "series_5"},
			expectedResourceExhaustedErrorCode: true,
			canTrackAsync:                      false,
			activeSeriesLimitResponseCode:      400,
		},
		"all series rejected with 400 response code": {
			trackSeriesRejectedHashes:          []uint64{series1Hash, series2Hash, series3Hash, series4Hash, series5Hash},
			expectedAcceptedSeries:             []string{},
			expectedResourceExhaustedErrorCode: true,
			canTrackAsync:                      false,
			activeSeriesLimitResponseCode:      400,
		},
		"failed to track series via usage-tracker": {
			trackSeriesErr:                        errors.New("usage-tracker service is unavailable"),
			expectedFailedToEnforceSeriesLimitErr: true,
			canTrackAsync:                         false,
		},

		"async: series tracked": {
			expectedAcceptedSeries:             []string{"series_1", "series_2", "series_3", "series_4", "series_5"},
			expectedResourceExhaustedErrorCode: false,
			canTrackAsync:                      true,
		},
		"async: series tracked with tenant metadata": {
			orgID:                              "user-1:source=test-run",
			expectedTrackedUserID:              "user-1:source=test-run",
			expectedMetricUserID:               userID,
			expectedAcceptedSeries:             []string{"series_1", "series_2", "series_3", "series_4", "series_5"},
			expectedResourceExhaustedErrorCode: false,
			canTrackAsync:                      true,
		},
		"async: failed to track series via usage-tracker": {
			expectedTrackedUserID:                 userID,
			expectedMetricUserID:                  userID,
			trackSeriesErr:                        errors.New("usage-tracker service is unavailable"), // Failed asynchronously, so series are still ingested.
			expectedAcceptedSeries:                []string{"series_1", "series_2", "series_3", "series_4", "series_5"},
			expectedResourceExhaustedErrorCode:    false,
			expectedFailedToEnforceSeriesLimitErr: false,
			canTrackAsync:                         true,
		},
	}

	for testName, testData := range testCases {
		testData := testData

		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			orgID := testData.orgID
			if orgID == "" {
				orgID = userID
			}
			trackedUserID := testData.expectedTrackedUserID
			if trackedUserID == "" {
				trackedUserID = userID
			}
			metricUserID := testData.expectedMetricUserID
			if metricUserID == "" {
				metricUserID = userID
			}

			limits := prepareDefaultLimits()
			if testData.activeSeriesLimitResponseCode > 0 {
				limits.ActiveSeriesLimitResponseCode = testData.activeSeriesLimitResponseCode
			}

			testConfig := prepConfig{
				numDistributors:         1,
				ingestStorageEnabled:    true,
				ingestStoragePartitions: 1,
				limits:                  limits,
			}

			distributors, _, regs, kafkaCluster := prepare(t, testConfig)
			require.Len(t, distributors, 1)
			require.Len(t, regs, 1)

			// Enable the usage-tracker using a client mock.
			usageTracker := &usageTrackerClientMock{}
			usageTracker.On("CanTrackAsync", trackedUserID).Return(testData.canTrackAsync)
			usageTracker.On("TrackSeries", mock.Anything, trackedUserID, mock.Anything).Return(testData.trackSeriesRejectedHashes, testData.trackSeriesErr)
			usageTracker.On("TrackSeriesAsync", mock.Anything, trackedUserID, mock.Anything).Return(testData.trackSeriesErr)

			distributors[0].cfg.UsageTrackerEnabled = true
			distributors[0].usageTrackerClient = usageTracker

			// Send write request.
			ctx := user.InjectOrgID(context.Background(), orgID)
			res, err := distributors[0].Push(ctx, createWriteRequest())
			if testData.expectedFailedToEnforceSeriesLimitErr {
				require.ErrorContains(t, err, "failed to enforce max series limit")
				require.Nil(t, res)
			} else {
				if testData.expectedResourceExhaustedErrorCode {
					require.NotNil(t, err)
					st, ok := grpcutil.ErrorToStatus(err)
					require.True(t, ok, "Expected error to be a gRPC status error")
					require.Equal(t, codes.ResourceExhausted, st.Code())
				} else {
					require.NoError(t, err)
					require.NotNil(t, res)
				}
			}

			// We expect the series to be tracked once with all input series hashes, in the same order.
			expectedTrackMethod, unexpectedTrackMethod := "TrackSeries", "TrackSeriesAsync"
			if testData.canTrackAsync {
				expectedTrackMethod, unexpectedTrackMethod = unexpectedTrackMethod, expectedTrackMethod
			}
			usageTracker.AssertNumberOfCalls(t, expectedTrackMethod, 1)
			usageTracker.AssertCalled(t, expectedTrackMethod, mock.Anything, trackedUserID, []uint64{series1Hash, series2Hash, series3Hash, series4Hash, series5Hash})
			usageTracker.AssertNotCalled(t, unexpectedTrackMethod, mock.Anything, mock.Anything, mock.Anything)

			// Ensure the expected series has been correctly written to partitions.
			actualSeriesByPartition := readAllMetricNamesByPartitionFromKafka(t, kafkaCluster.ListenAddrs(), testConfig.ingestStoragePartitions, time.Second)
			if len(testData.expectedAcceptedSeries) == 0 {
				require.Empty(t, actualSeriesByPartition)
			} else {
				require.Equal(t, map[int32][]string{0: testData.expectedAcceptedSeries}, actualSeriesByPartition)
			}

			// The received bytes include the requests that the max series limit rejects.
			require.Equal(t, float64(createWriteRequest().Size()), testutil.ToFloat64(distributors[0].receivedBytes.WithLabelValues(metricUserID)))

			// Ensure the number of discarded samples has been correctly tracked.
			if testData.expectedResourceExhaustedErrorCode {
				require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(fmt.Sprintf(`
					# HELP cortex_discarded_samples_total The total number of samples that were discarded.
					# TYPE cortex_discarded_samples_total counter
					cortex_discarded_samples_total{group="",reason="per_user_active_series_limit",user="user-1"} %d
				`, len(testData.trackSeriesRejectedHashes))), "cortex_discarded_samples_total"))
			} else {
				require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(""), "cortex_discarded_samples_total"))
			}

			if testData.canTrackAsync {
				require.NoError(t, testutil.GatherAndCompare(regs[0], strings.NewReader(fmt.Sprintf(`
					# HELP cortex_distributor_async_usage_tracker_calls_total The total number of asynchronous usage-tracker calls performed per user.
					# TYPE cortex_distributor_async_usage_tracker_calls_total counter
					cortex_distributor_async_usage_tracker_calls_total{user="%s"} 1
				`, metricUserID)), "cortex_distributor_async_usage_tracker_calls_total"))
			} else {
				require.NoError(t, testutil.GatherAndCompare(regs[0], &bytes.Buffer{},
					"cortex_distributor_async_usage_tracker_calls_total",
					"cortex_distributor_async_usage_tracker_calls_with_rejected_series_total",
				))
			}
		})
	}
}

func TestDistributor_Push_Compartments_ShouldEnforceMaxSeriesLimitsPerCompartment(t *testing.T) {
	t.Parallel()

	const (
		userID          = "user"
		numCompartments = 3
		userLimit       = 40000
	)

	now := time.Now()
	router := compartmentsTestRouter(numCompartments)

	const metricA, metricC = "metric_a", "metric_d"
	compartmentA := int32(router.CompartmentForMetric(userID, metricA))
	compartmentC := int32(router.CompartmentForMetric(userID, metricC))
	require.NotEqual(t, compartmentA, compartmentC)

	createTimeseries := func() []mimirpb.PreallocTimeseries {
		return []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, metricA, "instance", "1"}, makeSamples(now.UnixMilli(), 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricC, "instance", "1"}, makeSamples(now.UnixMilli(), 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricA, "instance", "2"}, makeSamples(now.UnixMilli(), 3), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricC, "instance", "2"}, makeSamples(now.UnixMilli(), 4), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, metricC, "instance", "3"}, makeSamples(now.UnixMilli(), 5), nil, nil),
		}
	}
	var hashes []uint64
	for _, ts := range createTimeseries() {
		hashes = append(hashes, labels.StableHash(mimirpb.FromLabelAdaptersToLabels(ts.Labels)))
	}
	hashA1, hashA2 := hashes[0], hashes[2]
	hashC1, hashC2, hashC3 := hashes[1], hashes[3], hashes[4]

	userA := compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, int(compartmentA))
	userC := compartments.TenantIDWithReadCompartment(userID, tenant.Metadata{}, int(compartmentC))
	hashesA := []uint64{hashA1, hashA2}
	hashesC := []uint64{hashC1, hashC2, hashC3}

	// splitSeries has a sample in the compartment epoch with 2 read compartments, where it is in the read
	// compartment of metricA, and a sample at now, where it is in the read compartment of metricC. The
	// compartment epoch with 3 read compartments starts at the last full hour, so it contains now. Both
	// parts of the split series have the same hash.
	require.Less(t, compartmentA, int32(2), "test precondition: the read compartment of metricA must exist with 2 read compartments")
	migrationTo2Start := now.Truncate(time.Hour).Add(-3 * time.Hour)
	routers := compartmentsTestEpochRouters(migrationTo2Start)
	with2ReadCompartments := migrationTo2Start.Add(time.Hour).UnixMilli()
	splitMetric := compartmentsTestMetricName(t, userID, int(compartmentA), int(compartmentC))
	splitSeries := seriesItems{metricName: splitMetric, sampleTimestamps: []int64{with2ReadCompartments, now.UnixMilli()}}
	splitHash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(splitSeries.timeseries().Labels))

	testCases := map[string]struct {
		pushSplitSeries          bool
		canTrackAsyncA           bool
		canTrackAsyncC           bool
		rejectedHashesA          []uint64
		rejectedHashesC          []uint64
		expectedErrorMessage     string
		expectedAcceptedMetricsA []string
		expectedAcceptedMetricsC []string
		expectedDiscardedSamples int
	}{
		"series rejected in one compartment": {
			rejectedHashesC:          []uint64{hashC3},
			expectedErrorMessage:     "exceeded the active series limit in one or more read compartments. 1 series were rejected",
			expectedAcceptedMetricsA: []string{metricA, metricA},
			expectedAcceptedMetricsC: []string{metricC, metricC},
			expectedDiscardedSamples: 1,
		},
		"series rejected in many compartments": {
			rejectedHashesA:          []uint64{hashA1},
			rejectedHashesC:          []uint64{hashC1, hashC2},
			expectedErrorMessage:     "exceeded the active series limit in one or more read compartments. 3 series were rejected",
			expectedAcceptedMetricsA: []string{metricA},
			expectedAcceptedMetricsC: []string{metricC},
			expectedDiscardedSamples: 3,
		},
		"async when every compartment is far from its limit": {
			canTrackAsyncA:           true,
			canTrackAsyncC:           true,
			expectedAcceptedMetricsA: []string{metricA, metricA},
			expectedAcceptedMetricsC: []string{metricC, metricC, metricC},
		},
		"sync only in the compartment that is close to its limit": {
			canTrackAsyncA:           true,
			canTrackAsyncC:           false,
			rejectedHashesC:          []uint64{hashC3},
			expectedErrorMessage:     "exceeded the active series limit in one or more read compartments. 1 series were rejected",
			expectedAcceptedMetricsA: []string{metricA, metricA},
			expectedAcceptedMetricsC: []string{metricC, metricC},
			expectedDiscardedSamples: 1,
		},
		"only the rejected part of a split series is dropped": {
			pushSplitSeries:          true,
			rejectedHashesC:          []uint64{splitHash},
			expectedErrorMessage:     "exceeded the active series limit in one or more read compartments. 1 series were rejected",
			expectedAcceptedMetricsA: []string{metricA, metricA, splitMetric},
			expectedAcceptedMetricsC: []string{metricC, metricC, metricC},
			expectedDiscardedSamples: 1,
		},
	}

	for testName, testData := range testCases {
		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			d, kafkaCluster, compartmentTopics := prepareCompartmentsTestDistributor(t, numCompartments)

			defaults := prepareDefaultLimits()
			defaults.MaxActiveSeriesPerUser = userLimit
			d.limits = validation.NewOverrides(*defaults, nil)

			timeseries := createTimeseries()
			hashesA, hashesC := hashesA, hashesC
			if testData.pushSplitSeries {
				d.compartmentRouters = func() *compartments.EpochRouters { return routers }
				timeseries = append(timeseries, splitSeries.timeseries())
				hashesA = append(slices.Clone(hashesA), splitHash)
				hashesC = append(slices.Clone(hashesC), splitHash)
			}

			usageTracker := &usageTrackerClientMock{}
			usageTracker.On("CanTrackAsync", userA).Return(testData.canTrackAsyncA)
			usageTracker.On("CanTrackAsync", userC).Return(testData.canTrackAsyncC)
			usageTracker.On("TrackSeries", mock.Anything, userA, hashesA).Return(testData.rejectedHashesA, nil)
			usageTracker.On("TrackSeries", mock.Anything, userC, hashesC).Return(testData.rejectedHashesC, nil)
			usageTracker.On("TrackSeriesAsync", mock.Anything, userA, mock.Anything).Return(nil)
			usageTracker.On("TrackSeriesAsync", mock.Anything, userC, mock.Anything).Return(nil)

			d.cfg.UsageTrackerEnabled = true
			d.usageTrackerClient = usageTracker

			ctx := user.InjectOrgID(context.Background(), userID)
			res, err := d.Push(ctx, &mimirpb.WriteRequest{Timeseries: timeseries})
			if testData.expectedErrorMessage != "" {
				require.ErrorContains(t, err, testData.expectedErrorMessage)
			} else {
				require.NoError(t, err)
				require.NotNil(t, res)
			}

			// Each compartment decides on its own whether it tracks its series asynchronously.
			for _, compartment := range []struct {
				user          string
				hashes        []uint64
				canTrackAsync bool
			}{
				{user: userA, hashes: hashesA, canTrackAsync: testData.canTrackAsyncA},
				{user: userC, hashes: hashesC, canTrackAsync: testData.canTrackAsyncC},
			} {
				if compartment.canTrackAsync {
					usageTracker.AssertCalled(t, "TrackSeriesAsync", mock.Anything, compartment.user, compartment.hashes)
					usageTracker.AssertNotCalled(t, "TrackSeries", mock.Anything, compartment.user, mock.Anything)
				} else {
					usageTracker.AssertCalled(t, "TrackSeries", mock.Anything, compartment.user, compartment.hashes)
					usageTracker.AssertNotCalled(t, "TrackSeriesAsync", mock.Anything, compartment.user, mock.Anything)
				}
			}

			recordsA := readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{compartmentTopics[compartmentA]}, numCompartments, time.Second)
			recordsC := readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), []string{compartmentTopics[compartmentC]}, numCompartments, time.Second)
			require.Equal(t, testData.expectedAcceptedMetricsA, metricNamesFromRecords(t, recordsA))
			require.Equal(t, testData.expectedAcceptedMetricsC, metricNamesFromRecords(t, recordsC))
			if testData.pushSplitSeries {
				// The part of the split series in the read compartment of metricA has the sample in the
				// compartment epoch with 2 read compartments.
				seriesA, _ := seriesAndMetadataFromRecords(t, recordsA)
				require.Contains(t, seriesA, seriesItems{metricName: splitMetric, sampleTimestamps: []int64{with2ReadCompartments}})
			}
			require.Equal(t, testData.expectedDiscardedSamples, int(testutil.ToFloat64(d.discardedSamplesPerUserSeriesLimit.WithLabelValues(userID, ""))))
		})
	}
}

func TestDistributor_Push_ShouldWriteMetadataWhenAllSeriesAreRejected(t *testing.T) {
	const (
		userID          = "user"
		metricName      = "metric_a"
		numCompartments = 3
	)

	for _, compartmentsEnabled := range []bool{false, true} {
		for _, writeFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("compartments enabled: %t, write fails: %t", compartmentsEnabled, writeFails), func(t *testing.T) {
				t.Parallel()

				var (
					d             *Distributor
					kafkaCluster  *kfake.Cluster
					topics        = []string{kafkaTopic}
					numPartitions = int32(1)
				)
				if compartmentsEnabled {
					d, kafkaCluster, topics = prepareCompartmentsTestDistributor(t, numCompartments)
					numPartitions = numCompartments
				} else {
					var distributors []*Distributor
					distributors, _, _, kafkaCluster = prepare(t, prepConfig{
						numDistributors:         1,
						ingestStorageEnabled:    true,
						ingestStoragePartitions: numPartitions,
						limits:                  prepareDefaultLimits(),
					})
					d = distributors[0]
				}

				if writeFails {
					kafkaCluster.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
						kafkaCluster.KeepControl()
						topic := req.(*kmsg.ProduceRequest).Topics[0]
						return testkafka.CreateProduceResponseError(req.GetVersion(), topic.Topic, topic.Partitions[0].Partition, kerr.TopicAuthorizationFailed), nil, true
					})
				}

				series := makeTimeseries([]string{model.MetricNameLabel, metricName}, makeSamples(time.Now().UnixMilli(), 1), nil, nil)
				seriesHash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(series.Labels))
				usageTracker := &usageTrackerClientMock{}
				usageTracker.On("CanTrackAsync", mock.Anything).Return(false)
				usageTracker.On("TrackSeries", mock.Anything, mock.Anything, mock.Anything).Return([]uint64{seriesHash}, nil)
				d.cfg.UsageTrackerEnabled = true
				d.usageTrackerClient = usageTracker

				_, err := d.Push(user.InjectOrgID(context.Background(), userID), &mimirpb.WriteRequest{
					Timeseries: []mimirpb.PreallocTimeseries{series},
					Metadata:   []*mimirpb.MetricMetadata{{MetricFamilyName: metricName, Type: mimirpb.COUNTER, Help: "help"}},
				})
				if writeFails {
					// The client must retry, so the write error takes precedence over the rejection of the series.
					requirePushErrorWithCause(t, err, codes.Internal, mimirpb.ERROR_CAUSE_UNKNOWN)
					return
				}
				requirePushErrorWithCause(t, err, codes.ResourceExhausted, mimirpb.ERROR_CAUSE_ACTIVE_SERIES_LIMITED)

				var writtenMetadata []string
				for _, record := range readAllRecordsFromKafkaTopics(t, kafkaCluster.ListenAddrs(), topics, numPartitions, time.Second) {
					var written mimirpb.PreallocWriteRequest
					require.NoError(t, ingest.DeserializeRecordContent(record.Value, &written, ingest.ParseRecordVersion(record)))
					for _, metadata := range written.Metadata {
						writtenMetadata = append(writtenMetadata, metadata.MetricFamilyName)
					}
					for _, ts := range written.Timeseries {
						require.Empty(t, ts.Samples)
					}
				}
				require.Equal(t, []string{metricName}, writtenMetadata)
			})
		}
	}
}

func TestDistributor_ObserveAsyncUsageTrackerRejection(t *testing.T) {
	tests := map[string]struct {
		userID             string
		expectedMetricUser string
	}{
		"plain tenant ID": {
			userID:             "user-1",
			expectedMetricUser: "user-1",
		},
		"tenant metadata uses main tenant ID": {
			userID:             "user-1:source=test-run",
			expectedMetricUser: "user-1",
		},
		"read compartment uses main tenant ID": {
			userID:             "user-1:rc=2",
			expectedMetricUser: "user-1",
		},
		"read compartment with metadata uses main tenant ID": {
			userID:             "user-1:rc=2:source=test-run",
			expectedMetricUser: "user-1",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			d := &Distributor{
				asyncUsageTrackerCallsWithRejectedSeries: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
					Name: "cortex_distributor_async_usage_tracker_calls_with_rejected_series_total",
					Help: "The total number of asynchronous usage-tracker calls that rejected series per user.",
				}, []string{"user"}),
			}

			d.ObserveAsyncUsageTrackerRejection(tc.userID)

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
				# HELP cortex_distributor_async_usage_tracker_calls_with_rejected_series_total The total number of asynchronous usage-tracker calls that rejected series per user.
				# TYPE cortex_distributor_async_usage_tracker_calls_with_rejected_series_total counter
				cortex_distributor_async_usage_tracker_calls_with_rejected_series_total{user="%s"} 1
			`, tc.expectedMetricUser)), "cortex_distributor_async_usage_tracker_calls_with_rejected_series_total"))
		})
	}
}

func TestPrePushMaxSeriesLimitMiddleware_CombinesRejectedSamplesFromPreFilterAndIngester(t *testing.T) {
	const userID = "user-1"
	now := time.Now()

	// Create a write request with 3 series, each with 1 sample.
	writeReq := &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "series_1"}, makeSamples(now.UnixMilli(), 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "series_2"}, makeSamples(now.UnixMilli(), 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "series_3"}, makeSamples(now.UnixMilli(), 3), nil, nil),
		},
	}

	// Pre-compute the hash for series_1 so the usage tracker can reject it.
	series1Hash := labels.StableHash(mimirpb.FromLabelAdaptersToLabels(writeReq.Timeseries[0].Labels))

	// Set up usage tracker mock to reject series_1 (1 sample pre-filtered).
	usageTracker := &usageTrackerClientMock{}
	usageTracker.On("CanTrackAsync", userID).Return(false)
	usageTracker.On("TrackSeries", mock.Anything, userID, mock.Anything).Return([]uint64{series1Hash}, nil)

	// Build a minimal distributor with just the fields the middleware needs.
	limits := prepareDefaultLimits()
	reg := prometheus.NewRegistry()
	d := &Distributor{
		limits:                             validation.NewOverrides(*limits, nil),
		usageTrackerClient:                 usageTracker,
		discardedSamplesPerUserSeriesLimit: validation.DiscardedSamplesCounter(reg, reasonPerUserActiveSeriesLimit),
	}

	// The "next" function simulates the ingester returning a soft error with 2 rejected samples.
	const ingesterRejectedSamples int64 = 2
	next := func(_ context.Context, _ *Request) error {
		return ingesterPushError{
			message:         "per-user series limit reached",
			cause:           mimirpb.ERROR_CAUSE_TENANT_LIMIT,
			soft:            true,
			rejectedSamples: ingesterRejectedSamples,
		}
	}

	// Call the middleware.
	ctx := user.InjectOrgID(t.Context(), userID)
	pushReq := NewParsedRequest(writeReq, 0)
	middleware := d.prePushMaxSeriesLimitMiddleware(next)
	err := middleware(ctx, pushReq)
	require.Error(t, err)

	// The returned error should be an ingesterPushError with combined rejected samples:
	// 1 sample from pre-filtering + 2 from the ingester = 3 total.
	var ingErr ingesterPushError
	require.True(t, errors.As(err, &ingErr), "expected ingesterPushError, got %T", err)
	require.Equal(t, int64(3), ingErr.rejectedSamples,
		"expected combined rejected samples from pre-filter (1) and ingester (2)")
}

func BenchmarkDistributor_prePushMaxSeriesLimitMiddleware(b *testing.B) {
	var (
		now                 = time.Now()
		userID              = "user-1"
		ctx                 = user.InjectOrgID(context.Background(), userID)
		numSeriesPerRequest = 1000

		testConfig = prepConfig{
			numDistributors:         1,
			ingestStorageEnabled:    true,
			ingestStoragePartitions: 1,
			limits:                  prepareDefaultLimits(),
		}
	)

	testCases := map[string]struct {
		rejectedSeriesPercentage float64
	}{
		"no series rejected": {
			rejectedSeriesPercentage: 0,
		},
		"10% series rejected": {
			rejectedSeriesPercentage: 0.1,
		},
		"50% series rejected": {
			rejectedSeriesPercentage: 0.5,
		},
		"all series rejected": {
			rejectedSeriesPercentage: 1,
		},
	}

	for testName, testData := range testCases {
		b.Run(testName, func(b *testing.B) {
			// Pre-generate all write requests that will be used in this test.
			reqs := make([]*mimirpb.WriteRequest, 0, b.N)
			for r := 0; r < b.N; r++ {
				req := &mimirpb.WriteRequest{
					Timeseries: make([]mimirpb.PreallocTimeseries, 0, numSeriesPerRequest),
				}

				for s := 0; s < numSeriesPerRequest; s++ {
					req.Timeseries = append(req.Timeseries, makeTimeseries([]string{model.MetricNameLabel, fmt.Sprintf("series_%d", s)}, makeSamples(now.UnixMilli(), float64(s)), nil, nil))
				}

				reqs = append(reqs, req)
			}

			// Create a distributor.
			distributors, _, _, _ := prepare(b, testConfig)
			require.Len(b, distributors, 1)

			// Enable the usage-tracker using a mock.
			usageTracker := &usageTrackerClientRejectionMock{rejectedSeriesPercentage: testData.rejectedSeriesPercentage}

			distributors[0].cfg.UsageTrackerEnabled = true
			distributors[0].usageTrackerClient = usageTracker

			// Get the middleware function.
			noop := func(_ context.Context, _ *Request) error { return nil }
			fn := distributors[0].prePushMaxSeriesLimitMiddleware(noop)

			b.ResetTimer()

			for n := 0; n < b.N; n++ {
				err := fn(ctx, newRequest(func() (req *mimirpb.WriteRequest, cleanup func(), uncompressedBodySize int, err error) {
					return reqs[n], func() {}, 0, nil
				}))
				if (err != nil) != (testData.rejectedSeriesPercentage > 0) {
					if testData.rejectedSeriesPercentage > 0 {
						require.Error(b, err)
					} else {
						require.NoError(b, err)
					}
				}
			}
		})
	}
}

type usageTrackerClientMock struct {
	mock.Mock
	services.Service
}

func (m *usageTrackerClientMock) TrackSeries(ctx context.Context, userID string, series []uint64) ([]uint64, error) {
	args := m.Called(ctx, userID, series)
	return args.Get(0).([]uint64), args.Error(1)
}

func (m *usageTrackerClientMock) TrackSeriesAsync(ctx context.Context, userID string, series []uint64) error {
	args := m.Called(ctx, userID, series)
	return args.Error(0)
}

func (m *usageTrackerClientMock) CanTrackAsync(userID string) bool {
	args := m.Called(userID)
	return args.Bool(0)
}

type usageTrackerClientRejectionMock struct {
	services.Service

	// The percentage (0,1) of series to reject.
	rejectedSeriesPercentage float64
}

func (m *usageTrackerClientRejectionMock) TrackSeries(_ context.Context, _ string, series []uint64) ([]uint64, error) {
	return m.rejectSeries(series), nil
}

func (m *usageTrackerClientRejectionMock) rejectSeries(series []uint64) []uint64 {
	if m.rejectedSeriesPercentage <= 0 {
		return nil
	}
	if m.rejectedSeriesPercentage >= 1 {
		return slices.Clone(series)
	}

	rejected := make([]uint64, int(float64(len(series))*m.rejectedSeriesPercentage))
	copy(rejected, series[len(series)-len(rejected):])

	return rejected
}

func (m *usageTrackerClientRejectionMock) TrackSeriesAsync(ctx context.Context, userID string, series []uint64) error {
	return nil
}

func (m *usageTrackerClientRejectionMock) CanTrackAsync(_ string) bool {
	// For testing purposes, we force all users to be tracked synchronously.
	return false
}
