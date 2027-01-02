// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"errors"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/extract"
	util_test "github.com/grafana/mimir/pkg/util/test"
)

func TestIndexesByReadCompartment(t *testing.T) {
	userID := "user-1"

	req := &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "metric_a"}, makeSamples(1000, 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_b"}, makeSamples(1000, 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_c"}, makeSamples(1000, 3), nil, nil),
		},
		Metadata: []*mimirpb.MetricMetadata{
			{MetricFamilyName: "metric_a", Type: mimirpb.COUNTER},
			{MetricFamilyName: "metric_b", Type: mimirpb.GAUGE},
		},
	}

	t.Run("groups items by compartment, keeping series+metadata of a metric together", func(t *testing.T) {
		router := compartmentsTestRouter(3)

		indexes, initialMetadataIndex := indexesByReadCompartment(compartmentsTestStaticRouters(3), userID, req)
		assert.Equal(t, 3, initialMetadataIndex)
		require.Len(t, indexes, 3)

		// metric_a: series index 0, metadata index 3. metric_b: series index 1, metadata index 4.
		itemMetricNames := []string{"metric_a", "metric_b", "metric_c", "metric_a", "metric_b"}
		expectedIndexes := make([][]int, 3)
		for idx, metricName := range itemMetricNames {
			compartment := router.CompartmentForMetric(userID, metricName)
			expectedIndexes[compartment] = append(expectedIndexes[compartment], idx)
		}
		assert.Equal(t, expectedIndexes, indexes)

		for _, compartmentIndexes := range indexes {
			assert.Equal(t, slices.Contains(compartmentIndexes, 0), slices.Contains(compartmentIndexes, 3), "metric_a series and metadata must share a compartment")
			assert.Equal(t, slices.Contains(compartmentIndexes, 1), slices.Contains(compartmentIndexes, 4), "metric_b series and metadata must share a compartment")
		}
	})

	t.Run("series without __name__ are assigned a deterministic compartment", func(t *testing.T) {
		noNameReq := &mimirpb.WriteRequest{
			Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"foo", "bar"}, makeSamples(1000, 1), nil, nil),
			},
		}

		indexes, _ := indexesByReadCompartment(compartmentsTestStaticRouters(3), userID, noNameReq)

		total := 0
		for _, compartmentIndexes := range indexes {
			total += len(compartmentIndexes)
		}
		assert.Equal(t, 1, total)
	})
	t.Run("series use the compartment epoch of their timestamps and metadata uses the compartment epoch of the current time", func(t *testing.T) {
		// The compartment epoch with 3 read compartments starts at the last full hour, so it contains the
		// current time.
		migrationTo2Start := time.Now().Truncate(time.Hour).Add(-3 * time.Hour)
		metricName := compartmentsTestMetricName(t, userID, 1, 2)
		epochsReq := &mimirpb.WriteRequest{
			Timeseries: []mimirpb.PreallocTimeseries{
				seriesItems{metricName: metricName, sampleTimestamps: []int64{migrationTo2Start.Add(-time.Minute).UnixMilli()}}.timeseries(),
				seriesItems{metricName: metricName, sampleTimestamps: []int64{migrationTo2Start.UnixMilli()}}.timeseries(),
			},
			Metadata: []*mimirpb.MetricMetadata{{MetricFamilyName: metricName, Type: mimirpb.COUNTER}},
		}

		indexes, initialMetadataIndex := indexesByReadCompartment(compartmentsTestEpochRouters(migrationTo2Start), userID, epochsReq)
		assert.Equal(t, 2, initialMetadataIndex)
		assert.Equal(t, [][]int{0: {0}, 1: {1}, 2: {2}}, indexes)
	})
}

func TestRemoveSeriesWithoutTimestamps(t *testing.T) {
	series := []seriesItems{
		{metricName: "metric_empty_1"},
		{metricName: "metric_samples", sampleTimestamps: []int64{1}},
		{metricName: "metric_empty_2", createdTimestamp: 1},
		{metricName: "metric_histograms", histogramTimestamps: []int64{1}},
		{metricName: "metric_exemplars", exemplarTimestamps: []int64{1}},
		{metricName: "metric_empty_3"},
	}
	req := &mimirpb.WriteRequest{}
	for _, s := range series {
		req.Timeseries = append(req.Timeseries, s.timeseries())
	}

	removeSeriesWithoutTimestamps(req)

	var actualSeries []seriesItems
	for _, ts := range req.Timeseries {
		actualSeries = append(actualSeries, seriesItemsOf(t, ts.TimeSeries))
	}
	assert.Equal(t, []seriesItems{series[1], series[3], series[4]}, actualSeries)
}

func TestSplitSeriesByReadCompartment(t *testing.T) {
	const userID = "user-1"
	migrationTo2Start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	routers := compartmentsTestEpochRouters(migrationTo2Start)

	// movingMetric moves to the new read compartment at each migration. stayingMetric is always in read
	// compartment 0.
	movingMetric := compartmentsTestMetricName(t, userID, 1, 2)
	stayingMetric := compartmentsTestMetricName(t, userID, 0, 0)

	var (
		with1ReadCompartment  = migrationTo2Start.Add(-time.Minute).UnixMilli()
		migrationTo2          = migrationTo2Start.UnixMilli()
		with2ReadCompartments = migrationTo2Start.Add(time.Hour).UnixMilli()
		migrationTo3          = migrationTo2Start.Add(2 * time.Hour).UnixMilli()
		with3ReadCompartments = migrationTo2Start.Add(3 * time.Hour).UnixMilli()
	)

	testCases := map[string]struct {
		series []seriesItems
		// expectedSeries is series when it is nil.
		expectedSeries       []seriesItems
		expectedCompartments []int
		expectedSplitSeries  int
	}{
		"a series with all its timestamps in one compartment epoch is not split": {
			series:               []seriesItems{{metricName: movingMetric, sampleTimestamps: []int64{with2ReadCompartments, with2ReadCompartments + 1}}},
			expectedCompartments: []int{1},
		},
		"a series is not split when its compartment epochs route it to the same read compartment": {
			series:               []seriesItems{{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2, with2ReadCompartments}}},
			expectedCompartments: []int{1},
		},
		"series in different compartment epochs are not split when each series has all its timestamps in one compartment epoch": {
			series: []seriesItems{
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{with2ReadCompartments}, exemplarTimestamps: []int64{with2ReadCompartments + 1}},
				{metricName: movingMetric, histogramTimestamps: []int64{with3ReadCompartments}},
			},
			expectedCompartments: []int{0, 1, 2},
		},
		"a series of a metric name that does not move is not split": {
			series:               []seriesItems{{metricName: stayingMetric, sampleTimestamps: []int64{with1ReadCompartment, with2ReadCompartments, with3ReadCompartments}}},
			expectedCompartments: []int{0},
		},
		"a series without samples, histograms and exemplars is not split": {
			series: []seriesItems{{metricName: movingMetric}},
		},
		"a series is split into the read compartments of the compartment epochs of its timestamps": {
			series: []seriesItems{{
				metricName:          movingMetric,
				createdTimestamp:    with1ReadCompartment - 1000,
				sampleTimestamps:    []int64{with1ReadCompartment, migrationTo2, migrationTo3},
				histogramTimestamps: []int64{with1ReadCompartment, migrationTo2 + 1},
				exemplarTimestamps:  []int64{migrationTo2, migrationTo3 + 1},
			}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, sampleTimestamps: []int64{with1ReadCompartment}, histogramTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2}, histogramTimestamps: []int64{migrationTo2 + 1}, exemplarTimestamps: []int64{migrationTo2}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo3}, exemplarTimestamps: []int64{migrationTo3 + 1}},
			},
			expectedCompartments: []int{0, 1, 2},
			expectedSplitSeries:  1,
		},
		"the part with the earliest sample keeps the created timestamp": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, sampleTimestamps: []int64{migrationTo2, with1ReadCompartment}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2}},
			},
			expectedCompartments: []int{0, 1},
			expectedSplitSeries:  1,
		},
		"an exemplar does not take the created timestamp from the samples": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, sampleTimestamps: []int64{migrationTo2}, exemplarTimestamps: []int64{with1ReadCompartment}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, sampleTimestamps: []int64{migrationTo2}},
				{metricName: movingMetric, exemplarTimestamps: []int64{with1ReadCompartment}},
			},
			expectedCompartments: []int{1, 0},
			expectedSplitSeries:  1,
		},
		"an exemplar does not take the created timestamp from the histograms": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, histogramTimestamps: []int64{migrationTo2}, exemplarTimestamps: []int64{with1ReadCompartment}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, histogramTimestamps: []int64{migrationTo2}},
				{metricName: movingMetric, exemplarTimestamps: []int64{with1ReadCompartment}},
			},
			expectedCompartments: []int{1, 0},
			expectedSplitSeries:  1,
		},
		"a sample that is older than the created timestamp does not keep the created timestamp": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment + 1000, sampleTimestamps: []int64{with1ReadCompartment, migrationTo2}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment + 1000, sampleTimestamps: []int64{migrationTo2}},
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
			},
			expectedCompartments: []int{1, 0},
			expectedSplitSeries:  1,
		},
		"a sample at the created timestamp keeps the created timestamp": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment, sampleTimestamps: []int64{with1ReadCompartment, migrationTo2}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2}},
			},
			expectedCompartments: []int{0, 1},
			expectedSplitSeries:  1,
		},
		"a series with only exemplars is split": {
			series: []seriesItems{{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, exemplarTimestamps: []int64{with1ReadCompartment, migrationTo2}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, createdTimestamp: with1ReadCompartment - 1000, exemplarTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, exemplarTimestamps: []int64{migrationTo2}},
			},
			expectedCompartments: []int{0, 1},
			expectedSplitSeries:  1,
		},
		"a part of a series can have only exemplars": {
			series: []seriesItems{{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}, exemplarTimestamps: []int64{migrationTo2}}},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, exemplarTimestamps: []int64{migrationTo2}},
			},
			expectedCompartments: []int{0, 1},
			expectedSplitSeries:  1,
		},
		"each series is split into the read compartments of its own timestamps": {
			series: []seriesItems{
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment, migrationTo2}},
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment + 1, migrationTo2 + 1, migrationTo3}},
			},
			expectedSeries: []seriesItems{
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2}},
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment + 1}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2 + 1}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo3}},
			},
			expectedCompartments: []int{0, 1, 0, 1, 2},
			expectedSplitSeries:  2,
		},
		"the parts of a series are directly after the series, between the other series": {
			series: []seriesItems{
				{metricName: stayingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment, migrationTo2}},
				{metricName: stayingMetric, sampleTimestamps: []int64{with1ReadCompartment + 1}},
			},
			expectedSeries: []seriesItems{
				{metricName: stayingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: movingMetric, sampleTimestamps: []int64{migrationTo2}},
				{metricName: stayingMetric, sampleTimestamps: []int64{with1ReadCompartment + 1}},
			},
			expectedCompartments: []int{0, 0, 1, 0},
			expectedSplitSeries:  1,
		},
	}

	for testName, testData := range testCases {
		t.Run(testName, func(t *testing.T) {
			req := &mimirpb.WriteRequest{}
			for _, series := range testData.series {
				req.Timeseries = append(req.Timeseries, series.timeseries())
			}

			// Like in a push, each unmarshalled series keeps its marshalled data.
			marshalled, err := req.Marshal()
			require.NoError(t, err)
			var unmarshalled mimirpb.PreallocWriteRequest
			require.NoError(t, unmarshalled.Unmarshal(marshalled))

			assert.Equal(t, testData.expectedSplitSeries, splitSeriesByReadCompartment(routers, userID, &unmarshalled.WriteRequest))

			expectedSeries := testData.expectedSeries
			if expectedSeries == nil {
				expectedSeries = testData.series
			}

			// All the timestamps of a series route it to the read compartment of the series.
			require.Len(t, unmarshalled.Timeseries, len(expectedSeries))
			for i, ts := range unmarshalled.Timeseries {
				items := seriesItemsOf(t, ts.TimeSeries)
				for _, timestamp := range slices.Concat(items.sampleTimestamps, items.histogramTimestamps, items.exemplarTimestamps) {
					assert.Equal(t, testData.expectedCompartments[i], routers.RouterAt(timestamp).CompartmentForSeries(userID, items.metricName, ts.Labels))
				}
			}

			// The marshalled request has the split series.
			remarshalled, err := unmarshalled.Marshal()
			require.NoError(t, err)
			var result mimirpb.WriteRequest
			require.NoError(t, result.Unmarshal(remarshalled))
			var actualSeries []seriesItems
			for _, ts := range result.Timeseries {
				actualSeries = append(actualSeries, seriesItemsOf(t, ts.TimeSeries))
			}
			assert.Equal(t, expectedSeries, actualSeries)
		})
	}
}

// The ingesters append the samples of a request in the order of the request. With the default out-of-order
// time window of 0, TSDB silently drops a sample that is older than a previous sample of the same series.
// So the split must keep the order of the samples of all the series with the same labels, also when it
// splits only some of these series.
func TestSplitSeriesByReadCompartment_KeepsSampleOrderOfSeriesWithSameLabels(t *testing.T) {
	const userID = "user-1"
	migrationTo2Start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	routers := compartmentsTestEpochRouters(migrationTo2Start)
	// The series moves from read compartment 0 to read compartment 1 at migrationTo2Start.
	seriesLabels := []string{model.MetricNameLabel, compartmentsTestMetricName(t, userID, 1, 2)}

	// A counter restarts 12 seconds after migrationTo2Start. The OTLP conversion makes one series for each
	// created timestamp, so the request has two series with the same labels. Only the first series has
	// samples in two compartment epochs, so only the first series is split.
	var (
		beforeMigration = mimirpb.Sample{TimestampMs: migrationTo2Start.Add(-5 * time.Second).UnixMilli(), Value: 100}
		beforeRestart   = mimirpb.Sample{TimestampMs: migrationTo2Start.Add(10 * time.Second).UnixMilli(), Value: 110}
		afterRestart    = mimirpb.Sample{TimestampMs: migrationTo2Start.Add(25 * time.Second).UnixMilli(), Value: 5}
	)
	req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
		makeTimeseriesWithCT(seriesLabels, []mimirpb.Sample{beforeMigration, beforeRestart}, migrationTo2Start.Add(-time.Minute).UnixMilli()),
		makeTimeseriesWithCT(seriesLabels, []mimirpb.Sample{afterRestart}, migrationTo2Start.Add(12*time.Second).UnixMilli()),
	}}
	require.Equal(t, 1, splitSeriesByReadCompartment(routers, userID, req))

	indexes, _ := indexesByReadCompartment(routers, userID, req)
	expectedSamples := [][]mimirpb.Sample{
		0: {beforeMigration},
		1: {beforeRestart, afterRestart},
	}
	for compartment, expected := range expectedSamples {
		// Like an ingester of the read compartment, append the samples in the order of the request. The test
		// storage has an out-of-order time window of 0.
		storage := teststorage.New(t)
		app := storage.Appender(t.Context())
		for _, i := range indexes[compartment] {
			ts := req.Timeseries[i]
			for _, s := range ts.Samples {
				_, err := app.Append(0, mimirpb.FromLabelAdaptersToLabels(ts.Labels), s.TimestampMs, s.Value)
				require.NoError(t, err)
			}
		}
		require.NoError(t, app.Commit())

		querier, err := storage.Querier(math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		var actual []mimirpb.Sample
		seriesSet := querier.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, seriesLabels[0], seriesLabels[1]))
		for seriesSet.Next() {
			it := seriesSet.At().Iterator(nil)
			for it.Next() != chunkenc.ValNone {
				timestamp, value := it.At()
				actual = append(actual, mimirpb.Sample{TimestampMs: timestamp, Value: value})
			}
			require.NoError(t, it.Err())
		}
		require.NoError(t, seriesSet.Err())
		require.NoError(t, querier.Close())

		assert.Equal(t, expected, actual, "samples stored in read compartment %d", compartment)
	}
}

func TestSeriesInMoreThanOneCompartmentEpoch(t *testing.T) {
	migrationTo2Start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	routers := compartmentsTestEpochRouters(migrationTo2Start)

	var (
		with1ReadCompartment  = migrationTo2Start.Add(-time.Minute).UnixMilli()
		migrationTo2          = migrationTo2Start.UnixMilli()
		with2ReadCompartments = migrationTo2Start.Add(time.Hour).UnixMilli()
	)

	testCases := map[string]struct {
		series   []seriesItems
		expected []int
	}{
		"no series": {},
		"series without samples, histograms and exemplars": {
			series: []seriesItems{{metricName: "metric_a"}, {metricName: "metric_b"}},
		},
		"all timestamps in one compartment epoch": {
			series: []seriesItems{
				{metricName: "metric_a", sampleTimestamps: []int64{migrationTo2, migrationTo2 + 1}},
				{metricName: "metric_b", histogramTimestamps: []int64{migrationTo2 + 2}, exemplarTimestamps: []int64{migrationTo2 + 3}},
				{metricName: "metric_c"},
			},
		},
		"each series in a different compartment epoch": {
			series: []seriesItems{
				{metricName: "metric_a", sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: "metric_b", histogramTimestamps: []int64{migrationTo2}},
				{metricName: "metric_c", sampleTimestamps: []int64{with1ReadCompartment + 1}},
			},
		},
		"series with timestamps in two compartment epochs": {
			series: []seriesItems{
				{metricName: "metric_a", sampleTimestamps: []int64{with1ReadCompartment}},
				{metricName: "metric_b", sampleTimestamps: []int64{with1ReadCompartment}, exemplarTimestamps: []int64{migrationTo2}},
				{metricName: "metric_c", histogramTimestamps: []int64{migrationTo2}},
				{metricName: "metric_d", sampleTimestamps: []int64{migrationTo2}, histogramTimestamps: []int64{with1ReadCompartment}},
			},
			expected: []int{1, 3},
		},
		"a series in two compartment epochs that route all metric names to the same read compartments": {
			series:   []seriesItems{{metricName: "metric_a", sampleTimestamps: []int64{migrationTo2, with2ReadCompartments}}},
			expected: []int{0},
		},
	}

	for testName, testData := range testCases {
		t.Run(testName, func(t *testing.T) {
			req := &mimirpb.WriteRequest{}
			for _, series := range testData.series {
				req.Timeseries = append(req.Timeseries, series.timeseries())
			}
			assert.Equal(t, testData.expected, seriesInMoreThanOneCompartmentEpoch(routers, req))
		})
	}
}

func BenchmarkSplitSeriesByReadCompartment(b *testing.B) {
	const (
		userID              = "user-1"
		numSeriesPerRequest = 1000
		numLabelsPerSeries  = 16
		scrapeInterval      = 15 * time.Second
	)
	migrationTo2Start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	// Half of the series that move are migrated, so routing a series hashes all its labels.
	epochRouters := compartments.NewEpochRouters(compartments.Epochs{
		{Type: compartments.EpochTypeStatic, ReadCompartments: 1},
		{Type: compartments.EpochTypeMigration, Start: migrationTo2Start, FromReadCompartments: 1, ToReadCompartments: 2, MigratedPercent: 50},
		{Type: compartments.EpochTypeStatic, Start: migrationTo2Start.Add(time.Hour), ReadCompartments: 2},
	})
	var (
		epochStart       = migrationTo2Start.UnixMilli()
		beforeEpochStart = migrationTo2Start.Add(-scrapeInterval).UnixMilli()
		afterEpochStart  = migrationTo2Start.Add(scrapeInterval).UnixMilli()
	)

	// Each series has a different metric name and moves to another read compartment at the epoch start, so
	// each series that crosses the epoch start is split.
	seriesLabels := make([][]mimirpb.LabelAdapter, 0, numSeriesPerRequest)
	for i := 0; len(seriesLabels) < numSeriesPerRequest; i++ {
		metricName := "metric_" + strconv.Itoa(i)
		lbls := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: metricName}}
		for j := 1; j < numLabelsPerSeries; j++ {
			lbls = append(lbls, mimirpb.LabelAdapter{Name: "label_name_" + strconv.Itoa(j), Value: "label_value_" + strconv.Itoa(j) + "_" + strconv.Itoa(i)})
		}
		if epochRouters.RouterAt(beforeEpochStart).CompartmentForSeries(userID, metricName, lbls) != epochRouters.RouterAt(epochStart).CompartmentForSeries(userID, metricName, lbls) {
			seriesLabels = append(seriesLabels, lbls)
		}
	}

	twoSamples := []mimirpb.Sample{{TimestampMs: beforeEpochStart, Value: 1}, {TimestampMs: epochStart, Value: 1}}
	// A client can send the samples of a series in any order.
	var alternatingSamples []mimirpb.Sample
	for i := range int64(50) {
		alternatingSamples = append(alternatingSamples, mimirpb.Sample{TimestampMs: beforeEpochStart - i, Value: 1}, mimirpb.Sample{TimestampMs: epochStart + i, Value: 1})
	}

	testCases := map[string]struct {
		routers           *compartments.EpochRouters
		numCrossingSeries int
		crossingSamples   []mimirpb.Sample
	}{
		"one compartment epoch": {
			routers: compartmentsTestStaticRouters(2),
		},
		"many compartment epochs, no series crosses an epoch start": {
			routers: epochRouters,
		},
		"many compartment epochs, 1% of the series cross an epoch start": {
			routers:           epochRouters,
			numCrossingSeries: numSeriesPerRequest / 100,
			crossingSamples:   twoSamples,
		},
		"many compartment epochs, all the series cross an epoch start": {
			routers:           epochRouters,
			numCrossingSeries: numSeriesPerRequest,
			crossingSamples:   twoSamples,
		},
		"many compartment epochs, the samples of all the series alternate between two compartment epochs": {
			routers:           epochRouters,
			numCrossingSeries: numSeriesPerRequest,
			crossingSamples:   alternatingSamples,
		},
	}

	for testName, testData := range testCases {
		b.Run(testName, func(b *testing.B) {
			// The crossing series are spread evenly over the request.
			isCrossing := func(i int) bool {
				return testData.numCrossingSeries > 0 && i%(numSeriesPerRequest/testData.numCrossingSeries) == 0
			}
			req := &mimirpb.WriteRequest{}
			for i, lbls := range seriesLabels {
				samples := []mimirpb.Sample{{TimestampMs: epochStart, Value: 1}, {TimestampMs: afterEpochStart, Value: 1}}
				if isCrossing(i) {
					samples = slices.Clone(testData.crossingSamples)
				}
				req.Timeseries = append(req.Timeseries, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{Labels: lbls, Samples: samples}})
			}

			for b.Loop() {
				splitSeriesByReadCompartment(testData.routers, userID, req)
				if len(req.Timeseries) != numSeriesPerRequest+testData.numCrossingSeries {
					b.Fatalf("expected %d series after the split, got %d", numSeriesPerRequest+testData.numCrossingSeries, len(req.Timeseries))
				}
				if testData.numCrossingSeries == 0 {
					continue
				}

				// Undo the split for the next iteration. Like the request cleanup, release the parts. Each
				// part is directly after its original series.
				b.StopTimer()
				splitSeries := req.Timeseries
				req.Timeseries = splitSeries[:0]
				for i := range numSeriesPerRequest {
					series := splitSeries[0]
					splitSeries = splitSeries[1:]
					if isCrossing(i) {
						series.Samples = append(series.Samples[:0], testData.crossingSamples...)
						mimirpb.ReusePreallocTimeseries(&splitSeries[0])
						splitSeries = splitSeries[1:]
					}
					req.Timeseries = append(req.Timeseries, series)
				}
				b.StartTimer()
			}
		})
	}
}

func TestReadCompartmentRequestsError(t *testing.T) {
	const totalSeries = 10

	badDataErr := newPartitionPushError(errors.New("bad data"), mimirpb.ERROR_CAUSE_BAD_DATA)
	otherBadDataErr := newPartitionPushError(errors.New("other bad data"), mimirpb.ERROR_CAUSE_BAD_DATA)
	unknownErr := newPartitionPushError(errors.New("unknown"), mimirpb.ERROR_CAUSE_UNKNOWN)

	t.Run("write failures", func(t *testing.T) {
		assert.False(t, isReadCompartmentWriteFailure(nil))
		assert.False(t, isReadCompartmentWriteFailure(newActiveSeriesLimitedError(5, 5, http.StatusTooManyRequests, 5)))
		assert.False(t, isReadCompartmentWriteFailure(badDataErr))
		assert.True(t, isReadCompartmentWriteFailure(unknownErr))
		assert.True(t, isReadCompartmentWriteFailure(errors.New("failed to enforce max series limit")))
	})

	t.Run("no errors", func(t *testing.T) {
		assert.NoError(t, readCompartmentRequestsError([]error{nil, nil}, totalSeries))
	})

	t.Run("adds up the max series limit rejections of all read compartments", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 2, http.StatusTooManyRequests, 3),
			nil,
			newActiveSeriesLimitedError(5, 5, http.StatusTooManyRequests, 7),
		}, totalSeries)

		assert.Equal(t, newActiveSeriesLimitedInReadCompartmentsError(totalSeries, 7, http.StatusTooManyRequests, 10), err)
		var limitErr activeSeriesLimitedError
		require.ErrorAs(t, err, &limitErr)
		assert.True(t, limitErr.IsSoft(), "the request is partially accepted")
	})

	t.Run("rejects the whole request when all read compartments reject all their series", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 4, http.StatusTooManyRequests, 4),
			newActiveSeriesLimitedError(6, 6, http.StatusTooManyRequests, 6),
		}, totalSeries)

		var limitErr activeSeriesLimitedError
		require.ErrorAs(t, err, &limitErr)
		assert.False(t, limitErr.IsSoft())
	})

	t.Run("a write error takes precedence over the max series limit rejections", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 2, http.StatusTooManyRequests, 3),
			badDataErr,
		}, totalSeries)

		assert.Equal(t, badDataErr, err)
	})

	t.Run("joins the write errors of all read compartments", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{badDataErr, nil, otherBadDataErr}, totalSeries)

		require.ErrorIs(t, err, badDataErr)
		require.ErrorIs(t, err, otherBadDataErr)
		assert.True(t, isIngestionClientError(err))
	})
}

// seriesItems holds the metric name of a series, its created timestamp, and the timestamps of its
// samples, histograms and exemplars.
type seriesItems struct {
	metricName          string
	createdTimestamp    int64
	sampleTimestamps    []int64
	histogramTimestamps []int64
	exemplarTimestamps  []int64
}

// timeseries returns a series with the metric name, the created timestamp, and samples, histograms and
// exemplars at the timestamps of s. Like in the OTLP conversion, the created timestamp is also the start
// timestamp of each sample and histogram.
func (s seriesItems) timeseries() mimirpb.PreallocTimeseries {
	ts := makeTimeseries([]string{model.MetricNameLabel, s.metricName}, nil, nil, nil)
	ts.CreatedTimestamp = s.createdTimestamp
	for _, t := range s.sampleTimestamps {
		ts.Samples = append(ts.Samples, mimirpb.Sample{TimestampMs: t, Value: 1, StartTimestamp: s.createdTimestamp})
	}
	for _, t := range s.histogramTimestamps {
		h := mimirpb.FromHistogramToHistogramProto(t, util_test.GenerateTestHistogram(1))
		h.StartTimestamp = s.createdTimestamp
		ts.Histograms = append(ts.Histograms, h)
	}
	for _, t := range s.exemplarTimestamps {
		ts.Exemplars = append(ts.Exemplars, mimirpb.Exemplar{Labels: []mimirpb.LabelAdapter{{Name: "trace_id", Value: "1"}}, Value: 1, TimestampMs: t})
	}
	return ts
}

// seriesItemsOf returns the metric name of ts, its created timestamp, and the timestamps of its
// samples, histograms and exemplars. It requires that the created timestamp is also the start timestamp of
// each sample and histogram.
func seriesItemsOf(t testing.TB, ts *mimirpb.TimeSeries) seriesItems {
	t.Helper()

	metricName, err := extract.UnsafeMetricNameFromLabelAdapters(ts.Labels)
	require.NoError(t, err)
	s := seriesItems{metricName: strings.Clone(string(metricName)), createdTimestamp: ts.CreatedTimestamp}
	for _, sample := range ts.Samples {
		require.Equal(t, ts.CreatedTimestamp, sample.StartTimestamp)
		s.sampleTimestamps = append(s.sampleTimestamps, sample.TimestampMs)
	}
	for _, h := range ts.Histograms {
		require.Equal(t, ts.CreatedTimestamp, h.StartTimestamp)
		s.histogramTimestamps = append(s.histogramTimestamps, h.Timestamp)
	}
	for _, e := range ts.Exemplars {
		s.exemplarTimestamps = append(s.exemplarTimestamps, e.TimestampMs)
	}
	return s
}
