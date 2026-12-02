// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/kv/consul"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	util_test "github.com/grafana/mimir/pkg/util/test"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestIngester_filterUsersToCompactToReduceInMemorySeries(t *testing.T) {
	tests := map[string]struct {
		numMemorySeries              int64
		earlyCompactionMinSeries     int64
		earlyCompactionMinPercentage int
		estimations                  []seriesReductionEstimation
		expected                     []string
	}{
		"should return no tenant if compacting all tenants the ingester wouldn't reduce the number of in-memory at least by the configured percentage": {
			numMemorySeries:              100,
			earlyCompactionMinSeries:     80,
			earlyCompactionMinPercentage: 20,
			estimations: []seriesReductionEstimation{
				{userID: "1", estimatedCount: 1, estimatedPercentage: 9},
				{userID: "2", estimatedCount: 2, estimatedPercentage: 10},
				{userID: "3", estimatedCount: 3, estimatedPercentage: 11},
				{userID: "4", estimatedCount: 4, estimatedPercentage: 50},
			},
			expected: nil,
		},
		"should return tenants with estimated series reduction >= configured percentage": {
			numMemorySeries:              100,
			earlyCompactionMinSeries:     80,
			earlyCompactionMinPercentage: 20,
			estimations: []seriesReductionEstimation{
				{userID: "1", estimatedCount: 1, estimatedPercentage: 19},
				{userID: "2", estimatedCount: 2, estimatedPercentage: 20},
				{userID: "3", estimatedCount: 3, estimatedPercentage: 21},
				{userID: "4", estimatedCount: 50, estimatedPercentage: 50},
			},
			expected: []string{"2", "3", "4"},
		},
		"should return tenants with estimated series reduction < configured percentage if required to reach the minimum overall reduction": {
			numMemorySeries:              100,
			earlyCompactionMinSeries:     80,
			earlyCompactionMinPercentage: 20,
			estimations: []seriesReductionEstimation{
				{userID: "1", estimatedCount: 6, estimatedPercentage: 1},
				{userID: "2", estimatedCount: 7, estimatedPercentage: 2},
				{userID: "3", estimatedCount: 8, estimatedPercentage: 3},
				{userID: "4", estimatedCount: 15, estimatedPercentage: 4},
			},
			expected: []string{"3", "4"},
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			actual := filterUsersToCompactToReduceInMemorySeries(testData.numMemorySeries, testData.earlyCompactionMinSeries, testData.earlyCompactionMinPercentage, testData.estimations)
			assert.ElementsMatch(t, testData.expected, actual)
		})
	}
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldTriggerCompactionOnlyIfEstimatedSeriesReductionIsGreaterThanConfiguredPercentage(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
		now         = time.Now()

		// Use a constant sample for the timestamp so that TSDB head is guaranteed to not span across 2h boundaries.
		// The sample timestamp is irrelevant towards active series tracking.
		sampleTimestamp = time.Now().UnixMilli()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 50

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Push 10 series.
	for seriesID := 0; seriesID < 10; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: sampleTimestamp, Val: 0}},
		}}))
	}

	// TSDB head early compaction should not trigger because there are no inactive series yet.
	ingester.compactBlocksToReduceInMemorySeries(ctx, now)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 0)

	// Use a trick to track all series we've written so far as "inactive".
	ingester.getTSDB(userID).activeSeries.Purge(now.Add(30*time.Minute), nil)

	// Pre-condition check.
	require.Equal(t, uint64(10), ingester.getTSDB(userID).Head().NumSeries())
	totalActiveSeries, _, _, _ := ingester.getTSDB(userID).activeSeries.Active()
	require.Equal(t, 0, totalActiveSeries)

	// Push 20 more series.
	for seriesID := 10; seriesID < 30; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: sampleTimestamp, Val: 0}},
		}}))
	}

	// The last 20 series are active so since only 33% of series are inactive we expect the early compaction to not trigger yet.
	ingester.compactBlocksToReduceInMemorySeries(ctx, now)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 0)

	require.Equal(t, uint64(30), ingester.getTSDB(userID).Head().NumSeries())
	totalActiveSeries, _, _, _ = ingester.getTSDB(userID).activeSeries.Active()
	require.Equal(t, 20, totalActiveSeries)

	// Advance time until the last series are inactive too. Now we expect the early compaction to trigger.
	now = now.Add(30 * time.Minute)

	ingester.compactBlocksToReduceInMemorySeries(ctx, now)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)

	require.Equal(t, uint64(0), ingester.getTSDB(userID).Head().NumSeries())
	totalActiveSeries, _, _, _ = ingester.getTSDB(userID).activeSeries.Active()
	require.Equal(t, 0, totalActiveSeries)
}

func TestIngester_compactBlocksToReduceInMemorySeries_LimitPrecedence(t *testing.T) {
	var (
		ctx             = t.Context()
		ctxWithUser     = user.InjectOrgID(ctx, userID)
		now             = time.Now()
		sampleTimestamp = now.UnixMilli()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1000
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 50

	instanceLimits := &InstanceLimits{}
	cfg.InstanceLimitsFn = func() *InstanceLimits { return instanceLimits }

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	for seriesID := 0; seriesID < 10; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: sampleTimestamp, Val: 0}},
		}}))
	}

	// All series are inactive in the future.
	now = now.Add(30 * time.Minute)

	// The instance limit is unset, so the config threshold (1000) applies and no compaction happens.
	ingester.compactBlocksToReduceInMemorySeries(ctx, now)
	require.Empty(t, listBlocksInDir(t, userBlocksDir))

	// The instance limit is set and takes precedence over the config threshold.
	instanceLimits.EarlyHeadCompactionMinInMemorySeries = 5
	ingester.compactBlocksToReduceInMemorySeries(ctx, now)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldCompactHeadUpUntilNowMinusActiveSeriesMetricsIdleTimeout(t *testing.T) {
	var (
		ctx          = context.Background()
		ctxWithUser  = user.InjectOrgID(ctx, userID)
		metricName   = "metric_1"
		metricLabels = labels.FromStrings(model.MetricNameLabel, metricName)
		metricModel  = map[model.LabelName]model.LabelValue{model.MetricNameLabel: model.LabelValue(metricName)}
		now          = time.Now()
		sampleTimes  []time.Time
	)

	ingesterCfg := defaultIngesterTestConfig(t)
	ingesterCfg.ActiveSeriesMetrics.Enabled = true
	ingesterCfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	ingesterCfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	ingesterCfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	ingesterCfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	limitsCfg := defaultLimitsTestConfig()
	limitsCfg.CreationGracePeriod = model.Duration(24 * time.Hour) // This test writes samples in the future.

	ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, ingesterCfg, limitsCfg, nil, "", nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Push a series and trigger early TSDB head compaction
	{
		// Push a series with a sample.
		sampleTime := now
		sampleTimes = append(sampleTimes, sampleTime)
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  metricLabels,
			Samples: []util_test.Sample{{TS: sampleTime.UnixMilli(), Val: 1.0}},
		}}))

		// Advance time and then check if TSDB head early compaction is triggered.
		// We expect no block to be created because there's no sample before "now - active series idle timeout".
		now = now.Add(10 * time.Minute)
		ingester.compactBlocksToReduceInMemorySeries(ctx, now)
		require.Len(t, listBlocksInDir(t, userBlocksDir), 0)

		// Further advance time and then check if TSDB head early compaction is triggered.
		// The previously written sample is expected to be compacted.
		now = now.Add(11 * time.Minute)
		ingester.compactBlocksToReduceInMemorySeries(ctx, now)

		require.Len(t, listBlocksInDir(t, userBlocksDir), 1)
		newBlockID := listBlocksInDir(t, userBlocksDir)[0]

		assert.Equal(t, model.Matrix{
			{
				Metric: metricModel,
				Values: []model.SamplePair{{Timestamp: model.Time(sampleTime.UnixMilli()), Value: 1.0}},
			},
		}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, newBlockID.String()), metricName))

		// We expect the series to be dropped from TSDB Head because there was no sample more recent than
		// "now - active series idle timeout".
		db := ingester.getTSDB(userID)
		require.NotNil(t, db)
		assert.Equal(t, uint64(0), db.Head().NumSeries())
	}

	// Push again the same series and trigger TSDB head early compaction.
	{
		// Advance time and push another sample to the same series.
		sampleTime := now
		sampleTimes = append(sampleTimes, sampleTime)
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  metricLabels,
			Samples: []util_test.Sample{{TS: sampleTime.UnixMilli(), Val: 2.0}},
		}}))

		// Advance time, trigger the TSDB head early compaction, and then check the compacted block.
		now = now.Add(20 * time.Minute)
		ingester.compactBlocksToReduceInMemorySeries(ctx, now)

		require.Len(t, listBlocksInDir(t, userBlocksDir), 2)
		newBlockID := listBlocksInDir(t, userBlocksDir)[1]

		assert.Equal(t, model.Matrix{
			{
				Metric: metricModel,
				Values: []model.SamplePair{{Timestamp: model.Time(sampleTime.UnixMilli()), Value: 2.0}},
			},
		}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, newBlockID.String()), metricName))

		// We expect the series to be dropped from TSDB Head because there was no sample more recent than
		// "now - active series idle timeout".
		db := ingester.getTSDB(userID)
		require.NotNil(t, db)
		assert.Equal(t, uint64(0), db.Head().NumSeries())
	}

	// Push again the same series and trigger the normal TSDB head compaction
	{
		// Push a sample with the timestamp BEFORE the next TSDB block range boundary.
		firstSampleTime := now
		sampleTimes = append(sampleTimes, firstSampleTime)
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  metricLabels,
			Samples: []util_test.Sample{{TS: firstSampleTime.UnixMilli(), Val: 3.0}},
		}}))

		// Push a sample with the timestamp AFTER the next TSDB block range boundary.
		now = now.Add(4 * time.Hour)
		secondSampleTime := now
		sampleTimes = append(sampleTimes, secondSampleTime)
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  metricLabels,
			Samples: []util_test.Sample{{TS: secondSampleTime.UnixMilli(), Val: 4.0}},
		}}))

		// Trigger a normal TSDB head compaction.
		ingester.compactBlocks(ctx, false, 0, nil)

		require.Len(t, listBlocksInDir(t, userBlocksDir), 3)
		newBlockID := listBlocksInDir(t, userBlocksDir)[2]

		assert.Equal(t, model.Matrix{
			{
				Metric: metricModel,
				Values: []model.SamplePair{{Timestamp: model.Time(firstSampleTime.UnixMilli()), Value: 3.0}},
			},
		}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, newBlockID.String()), metricName))

		// We expect the series to NOT be dropped from TSDB Head because there's a sample which is still in the Head.
		db := ingester.getTSDB(userID)
		require.NotNil(t, db)
		assert.Equal(t, uint64(1), db.Head().NumSeries())
	}

	// Querying ingester should return all samples
	{
		req := &client.QueryRequest{
			StartTimestampMs: math.MinInt64,
			EndTimestampMs:   math.MaxInt64,
			Matchers: []*client.LabelMatcher{
				{Type: client.EQUAL, Name: model.MetricNameLabel, Value: metricName},
			},
		}

		s := stream{ctx: ctxWithUser}
		err = ingester.QueryStream(req, &s)
		require.NoError(t, err)

		res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
		require.NoError(t, err)
		assert.ElementsMatch(t, model.Matrix{{
			Metric: metricModel,
			Values: []model.SamplePair{
				{Timestamp: model.Time(sampleTimes[0].UnixMilli()), Value: 1.0},
				{Timestamp: model.Time(sampleTimes[1].UnixMilli()), Value: 2.0},
				{Timestamp: model.Time(sampleTimes[2].UnixMilli()), Value: 3.0},
				{Timestamp: model.Time(sampleTimes[3].UnixMilli()), Value: 4.0},
			},
		}}, res)
	}
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldCompactBlocksHonoringBlockRangePeriod(t *testing.T) {
	var (
		ctx          = context.Background()
		ctxWithUser  = user.InjectOrgID(ctx, userID)
		metricName   = "metric_1"
		metricLabels = labels.FromStrings(model.MetricNameLabel, metricName)
		metricModel  = map[model.LabelName]model.LabelValue{model.MetricNameLabel: model.LabelValue(metricName)}
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 0                         // Consider all series as inactive, so that the early compaction will always run.
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	// Push samples spanning across multiple block ranges.
	startTime, err := time.Parse(time.RFC3339, "2023-06-24T00:00:00Z")
	require.NoError(t, err)

	for i := 0; i < 5; i++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  metricLabels,
			Samples: []util_test.Sample{{TS: startTime.Add(time.Duration(i) * time.Hour).UnixMilli(), Val: float64(i)}},
		}}))
	}

	// TSDB Head early compaction.
	ingester.compactBlocksToReduceInMemorySeries(ctx, time.Now())

	// Check compacted blocks.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	blockIDs := listBlocksInDir(t, userBlocksDir)
	require.Len(t, blockIDs, 3)

	assert.Equal(t, model.Matrix{
		{
			Metric: metricModel,
			Values: []model.SamplePair{
				{Timestamp: model.Time(startTime.UnixMilli()), Value: 0},
				{Timestamp: model.Time(startTime.Add(time.Hour).UnixMilli()), Value: 1},
			},
		},
	}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, blockIDs[0].String()), metricName))

	assert.Equal(t, model.Matrix{
		{
			Metric: metricModel,
			Values: []model.SamplePair{
				{Timestamp: model.Time(startTime.Add(2 * time.Hour).UnixMilli()), Value: 2},
				{Timestamp: model.Time(startTime.Add(3 * time.Hour).UnixMilli()), Value: 3},
			},
		},
	}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, blockIDs[1].String()), metricName))

	assert.Equal(t, model.Matrix{
		{
			Metric: metricModel,
			Values: []model.SamplePair{
				{Timestamp: model.Time(startTime.Add(4 * time.Hour).UnixMilli()), Value: 4},
			},
		},
	}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, blockIDs[2].String()), metricName))
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldFailIngestingSamplesOlderThanActiveSeriesIdleTimeoutAfterEarlyCompaction(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	// Push some samples.
	startTime, err := time.Parse(time.RFC3339, "2023-06-24T00:00:00Z")
	require.NoError(t, err)

	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.UnixMilli(), Val: 1.0}},
	}}))
	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.Add(20 * time.Minute).UnixMilli(), Val: 2.0}},
	}}))

	// TSDB Head early compaction.
	ingester.compactBlocksToReduceInMemorySeries(ctx, startTime.Add(30*time.Minute))

	// Check compacted blocks.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)
	assert.Equal(t, model.Matrix{
		{
			Metric: map[model.LabelName]model.LabelValue{model.MetricNameLabel: "metric_1"},
			Values: []model.SamplePair{
				{Timestamp: model.Time(startTime.UnixMilli()), Value: 1.0},
			},
		},
	}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, listBlocksInDir(t, userBlocksDir)[0].String()), "metric_1"))

	// Should allow to push samples after "now - active series idle timeout", but not before that.
	assert.ErrorContains(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_2"),
		Samples: []util_test.Sample{{TS: startTime.UnixMilli(), Val: 1.0}},
	}}), "the sample has been rejected because its timestamp is too old")
	assert.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_2"),
		Samples: []util_test.Sample{{TS: startTime.Add(20 * time.Minute).UnixMilli(), Val: 2.0}},
	}}))
	assert.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.Add(30 * time.Minute).UnixMilli(), Val: 3.0}},
	}}))
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldIngestSamplesOverlappingAnInProgressEarlyCompaction(t *testing.T) {
	var (
		ctx         = t.Context()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	startTime, err := time.Parse(time.RFC3339, "2023-06-24T00:00:00Z")
	require.NoError(t, err)

	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.UnixMilli(), Val: 1.0}},
	}}))
	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.Add(20 * time.Minute).UnixMilli(), Val: 2.0}},
	}}))

	// Hold an append lock acquired before the early compaction starts, so that the compaction waits for it.
	db := ingester.getTSDB(userID)
	lockState, err := db.acquireAppendLock()
	require.NoError(t, err)

	// TSDB Head early compaction up until startTime + 10m.
	compactionDone := make(chan struct{})
	go func() {
		defer close(compactionDone)
		ingester.compactBlocksToReduceInMemorySeries(ctx, startTime.Add(30*time.Minute))
	}()

	func() {
		defer db.releaseAppendLock(lockState)

		require.Eventually(t, func() bool {
			db.stateMtx.RLock()
			defer db.stateMtx.RUnlock()
			return db.state == forceCompacting
		}, 5*time.Second, 10*time.Millisecond)

		// Push a sample overlapping the early compaction while it's in progress.
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, "metric_2"),
			Samples: []util_test.Sample{{TS: startTime.Add(5 * time.Minute).UnixMilli(), Val: 1.0}},
		}}))
	}()
	<-compactionDone

	// The sample pushed during the early compaction should have been compacted too.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	blockIDs := listBlocksInDir(t, userBlocksDir)
	require.Len(t, blockIDs, 1)
	assert.Equal(t, model.Matrix{
		{
			Metric: map[model.LabelName]model.LabelValue{model.MetricNameLabel: "metric_2"},
			Values: []model.SamplePair{
				{Timestamp: model.Time(startTime.Add(5 * time.Minute).UnixMilli()), Value: 1.0},
			},
		},
	}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, blockIDs[0].String()), "metric_2"))
}

func TestIngester_compactBlocksToReduceInMemorySeries_ShouldIngestSamplesInTheRangeOfAFailedEarlyCompaction(t *testing.T) {
	var (
		ctx         = t.Context()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
	cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	startTime, err := time.Parse(time.RFC3339, "2023-06-24T00:00:00Z")
	require.NoError(t, err)

	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.UnixMilli(), Val: 1.0}},
	}}))
	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: startTime.Add(20 * time.Minute).UnixMilli(), Val: 2.0}},
	}}))

	// Make the compaction fail: a block that can't be opened makes the TSDB fail to reload blocks after writing the compacted one.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	corruptedBlockID := ulid.Make()
	corruptedBlockDir := filepath.Join(userBlocksDir, corruptedBlockID.String())
	require.NoError(t, os.Mkdir(corruptedBlockDir, os.ModePerm))
	require.NoError(t, os.WriteFile(filepath.Join(corruptedBlockDir, "meta.json"), []byte(fmt.Sprintf(`{"ulid":%q,"minTime":0,"maxTime":1,"version":1}`, corruptedBlockID.String())), os.ModePerm))

	// TSDB Head early compaction up until startTime + 10m.
	ingester.compactBlocksToReduceInMemorySeries(ctx, startTime.Add(30*time.Minute))

	require.NoError(t, os.RemoveAll(corruptedBlockDir))
	require.Empty(t, listBlocksInDir(t, userBlocksDir))

	// Samples in the range of the failed compaction should be accepted.
	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_2"),
		Samples: []util_test.Sample{{TS: startTime.Add(5 * time.Minute).UnixMilli(), Val: 1.0}},
	}}))
}

func TestIngester_compactBlocksToReduceInMemorySeries_Concurrency(t *testing.T) {
	util_test.VerifyNoLeak(t)

	const (
		numRuns             = 3
		numSeries           = 50
		numSamplesPerSeries = 120 * 10 // Ensure we create multiple chunks.
		numWriters          = 5
		numReaders          = 5
	)

	// Requests may be modified by the ingester so we need to create a new one for
	// every call to QueryStream()
	newReaderReq := func() *client.QueryRequest {
		return &client.QueryRequest{
			StartTimestampMs: math.MinInt64,
			EndTimestampMs:   math.MaxInt64,
			Matchers: []*client.LabelMatcher{
				{Type: client.REGEX_MATCH, Name: model.MetricNameLabel, Value: "series_.*"},
			},
			StreamingChunksBatchSize: 64,
		}
	}

	for r := 0; r < numRuns; r++ {
		t.Run(fmt.Sprintf("Run %d", r), func(t *testing.T) {
			var (
				ctx         = context.Background()
				ctxWithUser = user.InjectOrgID(ctx, userID)
				startTime   = time.Now()

				startEarlyCompaction          = make(chan struct{})
				stopReadersAndEarlyCompaction = make(chan struct{})
			)

			cfg := defaultIngesterTestConfig(t)
			cfg.ActiveSeriesMetrics.Enabled = true
			cfg.ActiveSeriesMetrics.IdleTimeout = 0                         // Consider all series as inactive so that the early compaction is always triggered.
			cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour // Do not trigger it during the test, so that we trigger it manually.
			cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinInMemorySeries = 1
			cfg.BlocksStorageConfig.TSDB.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

			// Enable out-of-order ingestion, so that samples overlapping an early compaction are always accepted.
			limits := defaultLimitsTestConfig()
			limits.OutOfOrderTimeWindow = model.Duration(time.Hour)

			ingester, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", nil)
			require.NoError(t, err)
			startAndWaitHealthy(t, ingester, ring)

			// Keep track of the last timestamp written by each writer.
			writerTimesMx := sync.Mutex{}
			writerTimes := make([]int64, numWriters)

			// Start writers.
			writers := sync.WaitGroup{}
			writers.Add(numWriters)

			for i := 0; i < numWriters; i++ {
				go func(writerID int) {
					defer writers.Done()

					// Decide the series written by this writer.
					fromSeriesID := writerID * (numSeries / numWriters)
					toSeriesID := fromSeriesID + (numSeries / numWriters) - 1
					t.Logf("Write worker %d writing series with IDs between %d and %d (both inclusive)", writerID, fromSeriesID, toSeriesID)

					for sampleIdx := 0; sampleIdx < numSamplesPerSeries; sampleIdx++ {
						timestamp := startTime.Add(time.Duration(sampleIdx) * time.Millisecond).UnixMilli()

						// Prepare the series to write.
						seriesToWrite := make([]util_test.Series, 0, toSeriesID-fromSeriesID+1)
						for seriesIdx := fromSeriesID; seriesIdx <= toSeriesID; seriesIdx++ {
							seriesToWrite = append(seriesToWrite, util_test.Series{
								Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("series_%05d", seriesIdx)),
								Samples: []util_test.Sample{{TS: timestamp, Val: float64(sampleIdx)}},
							})
						}

						require.NoErrorf(t, pushSeriesToIngester(ctxWithUser, t, ingester, seriesToWrite), "worker: %d, sample idx: %d, sample timestamp: %d (%s)", writerID, sampleIdx, timestamp, time.UnixMilli(timestamp).String())

						// Keep track of the last timestamp written.
						writerTimesMx.Lock()
						writerTimes[writerID] = timestamp
						writerTimesMx.Unlock()

						// Start the early compaction once we've written some samples.
						if writerID == 0 && sampleIdx == 200 {
							close(startEarlyCompaction)
						}

						// Throttle.
						time.Sleep(time.Millisecond)
					}
				}(i)
			}

			// Start a writer of samples overlapping the early compactions, which compact up until the lowest timestamp
			// written by the other writers. Each sample is written to a new series.
			lateSamples := map[string]int64{}

			writers.Go(func() {
				for sampleIdx := range numSamplesPerSeries {
					writerTimesMx.Lock()
					lowestWriterTimeMilli := slices.Min(writerTimes)
					writerTimesMx.Unlock()

					// Ensure all writers have written at least 1 batch of samples.
					if lowestWriterTimeMilli > 0 {
						metricName := fmt.Sprintf("late_series_%05d", sampleIdx)
						timestamp := lowestWriterTimeMilli - 50

						require.NoErrorf(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
							Labels:  labels.FromStrings(model.MetricNameLabel, metricName),
							Samples: []util_test.Sample{{TS: timestamp, Val: float64(sampleIdx)}},
						}}), "series: %s sample timestamp: %d (%s)", metricName, timestamp, time.UnixMilli(timestamp).String())

						lateSamples[metricName] = timestamp
					}

					// Throttle.
					time.Sleep(time.Millisecond)
				}
			})

			// Start readers (each reader reads all series).
			readersAndEarlyCompaction := sync.WaitGroup{}
			readersAndEarlyCompaction.Add(numReaders)

			for i := 0; i < numReaders; i++ {
				go func() {
					defer readersAndEarlyCompaction.Done()

					for {
						select {
						case <-stopReadersAndEarlyCompaction:
							return
						case <-time.After(100 * time.Millisecond):
							s := stream{ctx: ctxWithUser}
							err := ingester.QueryStream(newReaderReq(), &s)
							require.NoError(t, err)

							res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
							require.NoError(t, err)

							// We expect a response consistent with the samples written.
							for entryIdx, entry := range res {
								for sampleIdx, sample := range entry.Values {
									expectedTime := model.Time(startTime.Add(time.Duration(sampleIdx) * time.Millisecond).UnixMilli())
									expectedValue := model.SampleValue(sampleIdx)

									require.Equalf(t, expectedTime, sample.Timestamp, "response entry: %d series: %s sample idx: %d", entryIdx, entry.Metric.String(), sampleIdx)
									require.Equalf(t, expectedValue, sample.Value, "response entry: %d series: %s sample idx: %d", entryIdx, entry.Metric.String(), sampleIdx)
								}
							}
						}
					}
				}()
			}

			// Start a goroutine continuously triggering the TSDB head early compaction.
			readersAndEarlyCompaction.Add(1)

			go func() {
				defer readersAndEarlyCompaction.Done()

				// Wait until the start has been signaled.
				select {
				case <-stopReadersAndEarlyCompaction:
					return
				case <-startEarlyCompaction:
				}

				for {
					select {
					case <-stopReadersAndEarlyCompaction:
						return
					case <-time.After(100 * time.Millisecond):
						lowestWriterTimeMilli := int64(math.MaxInt64)

						// Find the lowest sample written. We compact up until that timestamp.
						writerTimesMx.Lock()
						for _, ts := range writerTimes {
							lowestWriterTimeMilli = min(lowestWriterTimeMilli, ts)
						}
						writerTimesMx.Unlock()

						// Ensure all writers have written at least 1 batch of samples.
						if lowestWriterTimeMilli == 0 {
							continue
						}

						lowestWriterTime := time.UnixMilli(lowestWriterTimeMilli)
						t.Logf("Triggering early compaction with 'now' timestamp set to %d (%s)", lowestWriterTimeMilli, lowestWriterTime.String())
						ingester.compactBlocksToReduceInMemorySeries(ctx, lowestWriterTime)
					}
				}
			}()

			// Wait until all writers have done.
			writers.Wait()

			// We can now stop reader and early compaction.
			close(stopReadersAndEarlyCompaction)
			readersAndEarlyCompaction.Wait()

			// Ensure at least 2 early compactions have been done.
			blocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
			assert.Greater(t, len(listBlocksInDir(t, blocksDir)), 1)

			// Query again all series. We expect to read back all written series and samples.
			s := stream{ctx: ctxWithUser}
			err = ingester.QueryStream(newReaderReq(), &s)
			require.NoError(t, err)

			res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
			require.NoError(t, err)

			slices.SortFunc(res, func(a, b *model.SampleStream) int {
				if a.Metric.Before(b.Metric) {
					return -1
				}
				if a.Metric.Equal(b.Metric) {
					return 0
				}
				return 1
			})

			require.Len(t, res, numSeries)

			for entryIdx, entry := range res {
				expectedMetric := model.Metric{model.MetricNameLabel: model.LabelValue(fmt.Sprintf("series_%05d", entryIdx))}
				require.Equalf(t, expectedMetric, entry.Metric, "response entry: %d", entryIdx)
				require.Lenf(t, entry.Values, numSamplesPerSeries, "response entry: %d", entryIdx)

				for sampleIdx, sample := range entry.Values {
					expectedTime := model.Time(startTime.Add(time.Duration(sampleIdx) * time.Millisecond).UnixMilli())
					expectedValue := model.SampleValue(sampleIdx)

					require.Equalf(t, expectedTime, sample.Timestamp, "response entry: %d series: %s sample idx: %d", entryIdx, entry.Metric.String(), sampleIdx)
					require.Equalf(t, expectedValue, sample.Value, "response entry: %d series: %s sample idx: %d", entryIdx, entry.Metric.String(), sampleIdx)
				}
			}

			// We expect to read back all samples written overlapping the early compactions. We read them from the
			// TSDB, because the test stream keeps only the last batch of a QueryStream response.
			q, err := ingester.getTSDB(userID).Querier(math.MinInt64, math.MaxInt64)
			require.NoError(t, err)

			actualLateSamples := map[string]int64{}
			set := q.Select(ctx, false, nil, labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, "late_series_.*"))
			for set.Next() {
				samples, err := storage.ExpandSamples(set.At().Iterator(nil), nil)
				require.NoError(t, err)
				require.Lenf(t, samples, 1, "series: %s", set.At().Labels().String())
				actualLateSamples[set.At().Labels().Get(model.MetricNameLabel)] = samples[0].T()
			}
			require.NoError(t, set.Err())
			require.NoError(t, q.Close())
			require.Equal(t, lateSamples, actualLateSamples)
		})
	}
}

func listBlocksInDir(t *testing.T, dir string) (ids []ulid.ULID) {
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		blockID, err := ulid.Parse(entry.Name())
		if err != nil {
			continue
		}

		ids = append(ids, blockID)
	}

	// Ensure the block IDs are sorted.
	slices.SortFunc(ids, func(a, b ulid.ULID) int {
		return a.Compare(b)
	})

	return ids
}

func readMetricSamplesFromBlockDir(t *testing.T, blockDir string, metricName string) (results model.Matrix) {
	block, err := tsdb.OpenBlock(promslog.NewNopLogger(), blockDir, nil, nil)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, block.Close())
	}()

	return readMetricSamplesFromBlock(t, block, metricName)
}

func readMetricSamplesFromBlock(t *testing.T, block *tsdb.Block, metricName string) (matrix model.Matrix) {
	indexReader, err := block.Index()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, indexReader.Close())
	}()

	chunksReader, err := block.Chunks()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, chunksReader.Close())
	}()

	ctx := context.Background()

	postings, err := indexReader.Postings(ctx, model.MetricNameLabel, metricName)
	require.NoError(t, err)

	for postings.Next() {
		builder := labels.NewScratchBuilder(0)
		var chks []chunks.Meta
		require.NoError(t, indexReader.Series(postings.At(), &builder, &chks))

		// Build the series labels.
		result := &model.SampleStream{Metric: map[model.LabelName]model.LabelValue{}}
		builder.Labels().Range(func(l labels.Label) {
			result.Metric[model.LabelName(l.Name)] = model.LabelValue(l.Value)
		})

		// Read samples from chunks.
		for idx, chk := range chks {
			chunk, iter, err := chunksReader.ChunkOrIterable(chk)
			require.NoError(t, err)
			require.Nil(t, iter)
			chks[idx].Chunk = chunk

			it := chks[idx].Chunk.Iterator(nil)
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				switch typ {
				case chunkenc.ValFloat:
					ts, v := it.At()
					result.Values = append(result.Values, model.SamplePair{
						Timestamp: model.Time(ts),
						Value:     model.SampleValue(v),
					})
				}
			}
			require.NoError(t, it.Err())
		}

		matrix = append(matrix, result)
	}
	require.NoError(t, postings.Err())

	return matrix
}

func TestIngester_compactBlocksToReduceOwnedSeries_DisabledByDefault(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
		now         = time.Now()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UseIngesterOwnedSeriesForLimits = true // Enable owned series for limits

	limitsCfg := defaultLimitsTestConfig()
	// EarlyHeadCompactionOwnedSeriesThreshold defaults to 0, which means disabled

	ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limitsCfg, nil, "", nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Push some series
	for seriesID := 0; seriesID < 10; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: now.UnixMilli(), Val: 0}},
		}}))
	}

	// Mark all series as inactive
	ingester.getTSDB(userID).activeSeries.Purge(now.Add(30*time.Minute), nil)

	// Per-tenant early compaction should not trigger because threshold is 0 (disabled)
	ingester.compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(30*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 0)
}

func TestIngester_compactBlocksToReduceOwnedSeries_TriggersWhenThresholdExceeded(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
		now         = time.Now()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UseIngesterOwnedSeriesForLimits = true // Enable owned series for limits

	limitsCfg := defaultLimitsTestConfig()
	limitsCfg.EarlyHeadCompactionOwnedSeriesThreshold = 20 // Trigger when global per-tenant owned series >= 20
	limitsCfg.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 10

	zones := []string{"zone-a", "zone-b", "zone-c"}
	ingestersPerZone := 2

	// We create 6 ingesters, 2 per zone in 3 zones.
	ingesters := setupTestIngesterRing(t, zones, ingestersPerZone, cfg, limitsCfg)
	userBlocksDir := filepath.Join(ingesters[0].cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Global threshold is 20. With 2 ingesters per zone the local per-ingester threshold is 10.
	// We will push 12 series, which is below the global threshold but above the local one.
	for seriesID := 0; seriesID < 12; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingesters[0], []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: now.UnixMilli(), Val: 0}},
		}}))
	}

	// Mark all series as inactive
	ingesters[0].getTSDB(userID).activeSeries.Purge(now.Add(30*time.Minute), nil)

	// Pre-condition: owned series (12) is below the global threshold (20),
	// but at or above the local per-ingester threshold (20 / 2 = 10).
	ownedState := ingesters[0].getTSDB(userID).ownedSeriesState()
	require.Equal(t, 12, ownedState.ownedSeriesCount)
	localThreshold := ingesters[0].limiter.ringStrategy.convertGlobalToLocalLimit(userID, limitsCfg.EarlyHeadCompactionOwnedSeriesThreshold)
	require.Equal(t, 10, localThreshold)
	require.Less(t, ownedState.ownedSeriesCount, limitsCfg.EarlyHeadCompactionOwnedSeriesThreshold) // 12 < 20: below global
	require.GreaterOrEqual(t, ownedState.ownedSeriesCount, localThreshold)                          // 12 >= 10: at or above local

	// Per-tenant early compaction should trigger
	ingesters[0].compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(30*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)
}

func TestIngester_compactBlocksToReduceOwnedSeries_RespectsCooldown(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
		now         = time.Now()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UseIngesterOwnedSeriesForLimits = true // Enable owned series for limits

	limitsCfg := defaultLimitsTestConfig()
	limitsCfg.EarlyHeadCompactionOwnedSeriesThreshold = 20 // Trigger when global per-tenant owned series >= 20
	limitsCfg.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 10
	limitsCfg.CreationGracePeriod = model.Duration(24 * time.Hour) // This test writes samples in the future.

	zones := []string{"zone-a", "zone-b", "zone-c"}
	ingestersPerZone := 2

	// We create 6 ingesters, 2 per zone in 3 zones.
	ingesters := setupTestIngesterRing(t, zones, ingestersPerZone, cfg, limitsCfg)
	userBlocksDir := filepath.Join(ingesters[0].cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Push 12 series
	for seriesID := 0; seriesID < 12; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingesters[0], []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: now.UnixMilli(), Val: 0}},
		}}))
	}

	// Mark all series as inactive
	ingesters[0].getTSDB(userID).activeSeries.Purge(now.Add(30*time.Minute), nil)

	// First compaction should trigger
	ingesters[0].compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(30*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)

	// Push more series
	for seriesID := 12; seriesID < 24; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingesters[0], []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: now.Add(40 * time.Minute).UnixMilli(), Val: 0}},
		}}))
	}

	// Mark new series as inactive
	ingesters[0].getTSDB(userID).activeSeries.Purge(now.Add(70*time.Minute), nil)

	// Try compaction again immediately (within cooldown period)
	// Should not create a new block because cooldown hasn't passed
	ingesters[0].compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(40*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1) // Still just 1 block

	// Advance time past the cooldown period (IdleTimeout = 20 min)
	// Now compaction should trigger again
	ingesters[0].compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(60*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 2) // Now 2 blocks
}

func TestIngester_compactBlocksToReduceOwnedSeries_RequiresOwnedSeriesForLimits(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
		now         = time.Now()
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UseIngesterOwnedSeriesForLimits = false // Owned series for limits is disabled

	limitsCfg := defaultLimitsTestConfig()
	limitsCfg.EarlyHeadCompactionOwnedSeriesThreshold = 5 // Threshold is set

	zones := []string{"zone-a", "zone-b", "zone-c"}
	ingestersPerZone := 2

	// We create 6 ingesters, 2 per zone in 3 zones.
	ingesters := setupTestIngesterRing(t, zones, ingestersPerZone, cfg, limitsCfg)
	userBlocksDir := filepath.Join(ingesters[0].cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Push 12 series
	for seriesID := 0; seriesID < 12; seriesID++ {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingesters[0], []util_test.Series{{
			Labels:  labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", seriesID)),
			Samples: []util_test.Sample{{TS: now.UnixMilli(), Val: 0}},
		}}))
	}

	// Mark all series as inactive
	ingesters[0].getTSDB(userID).activeSeries.Purge(now.Add(30*time.Minute), nil)

	// Per-tenant early compaction should NOT trigger because UseIngesterOwnedSeriesForLimits is false
	ingesters[0].compactBlocksToReducePerTenantOwnedSeries(ctx, now.Add(30*time.Minute))
	require.Len(t, listBlocksInDir(t, userBlocksDir), 0)
}

func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldNotCompactWhenDisabled(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	// EarlyCompactionNonOwnedSeriesEnabled defaults to false.

	ingester, r, err := prepareIngesterWithBlocksStorage(t, cfg, nil, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)
	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
		}}))
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
		}}))
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	// Configure ownership so the lower-hash series is owned and the other is non-owned. With
	// the feature enabled this would queue the non-owned ref for eviction; with the feature
	// disabled computeOwnedSeries must skip the queue.
	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount, "exactly one series should be owned")

	db.pendingNonOwnedRefsMtx.Lock()
	assert.Empty(t, db.pendingNonOwnedRefs, "pendingNonOwnedRefs must not be populated when early compaction of non-owned series is disabled")
	db.pendingNonOwnedRefsMtx.Unlock()

	// Should not compact because the feature is disabled.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	require.Empty(t, listBlocksInDir(t, userBlocksDir))
}

func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldNotCompactWhenNoPendingCompaction(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0 // run eviction immediately for tests

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1

	ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, "", nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)

	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels:  labels.FromStrings(model.MetricNameLabel, "metric_1"),
		Samples: []util_test.Sample{{TS: sampleTime.UnixMilli(), Val: 1.0}},
	}}))

	// No pending refs queued: compaction should not run.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	require.Empty(t, listBlocksInDir(t, userBlocksDir))
}

func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldFlushDataToBlock(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0 // run eviction immediately for tests

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1

	// With 3 zones and 1 ingester per zone, localThreshold equals
	// globalThreshold, so threshold=1 requires at least 1 owned series.
	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	// Push two samples at different timestamps to ensure the head's MinTime is less
	// than MaxTime. Use two series so one remains owned (satisfying the per-tenant
	// gate) while the other is marked non-owned and evicted.
	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)
	nonOwnedName := nonOwnedLabels.Get(model.MetricNameLabel)
	nonOwnedMetricModel := model.Metric{model.MetricNameLabel: model.LabelValue(nonOwnedName)}

	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
		}}))
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
		}}))
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	// Configure ownership: the lower-hash series is owned, the other is non-owned and gets
	// queued for eviction.
	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount, "exactly one series should be owned")

	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	// A block should have been created containing the non-owned series.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	blockIDs := listBlocksInDir(t, userBlocksDir)
	require.Len(t, blockIDs, 1)

	// The block contains the non-owned series's two samples.
	assert.Equal(t, model.Matrix{{
		Metric: nonOwnedMetricModel,
		Values: []model.SamplePair{
			{Timestamp: model.Time(t1), Value: 1.0},
			{Timestamp: model.Time(t2), Value: 2.0},
		},
	}}, readMetricSamplesFromBlockDir(t, filepath.Join(userBlocksDir, blockIDs[0].String()), nonOwnedName))

	// The non-owned series should have been evicted; the owned series should remain.
	assert.Equal(t, uint64(1), db.Head().NumSeries())

	// The pending list should have been consumed, so a second call creates no new block.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1)

	// lastEarlyCompaction is intentionally not updated by this path.
	assert.True(t, db.getLastEarlyCompaction().IsZero())

	// Data for the non-owned series should still be queryable from the ingester (served from
	// the local block).
	s := stream{ctx: ctxWithUser}
	require.NoError(t, ingester.QueryStream(&client.QueryRequest{
		StartTimestampMs: math.MinInt64,
		EndTimestampMs:   math.MaxInt64,
		Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: model.MetricNameLabel, Value: nonOwnedName}},
	}, &s))

	res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
	require.NoError(t, err)
	assert.Equal(t, model.Matrix{{
		Metric: nonOwnedMetricModel,
		Values: []model.SamplePair{
			{Timestamp: model.Time(t1), Value: 1.0},
			{Timestamp: model.Time(t2), Value: 2.0},
		},
	}}, res)
}

// TestIngester_compactBlocksDueToNonOwnedSeries_ShouldFlushOnlyNonOwnedSeries
// verifies that when the head contains both owned and non-owned series,
// compactBlocksDueToNonOwnedSeries flushes and evicts only the non-owned
// series. The owned series remain in the head, and both series remain
// queryable through the ingester (owned from the head, non-owned from the
// local block).
func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldFlushOnlyNonOwnedSeries(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0 // run eviction immediately for tests

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1

	// With 3 zones and 1 ingester per zone, the per-tenant local threshold equals
	// the global threshold. Therefore, threshold=1 causes the gate to pass when
	// one series is owned. The rest of the test interacts with the first ingester.
	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)
	ownedName := ownedLabels.Get(model.MetricNameLabel)
	nonOwnedName := nonOwnedLabels.Get(model.MetricNameLabel)

	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
		}}))
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
		}}))
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount, "exactly one series should be owned")

	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	// The non-owned series should have been evicted; the owned series should remain.
	assert.Equal(t, uint64(1), db.Head().NumSeries())

	// A single block should have been created, containing only the non-owned series and both
	// of its samples. The owned series and its samples must not appear in the block.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	blockIDs := listBlocksInDir(t, userBlocksDir)
	require.Len(t, blockIDs, 1)

	blockDir := filepath.Join(userBlocksDir, blockIDs[0].String())
	assert.Equal(t, model.Matrix{{
		Metric: model.Metric{model.MetricNameLabel: model.LabelValue(nonOwnedName)},
		Values: []model.SamplePair{
			{Timestamp: model.Time(t1), Value: 1.0},
			{Timestamp: model.Time(t2), Value: 2.0},
		},
	}}, readMetricSamplesFromBlockDir(t, blockDir, nonOwnedName))
	assert.Empty(t, readMetricSamplesFromBlockDir(t, blockDir, ownedName))

	// Both series remain queryable from the ingester: the owned one from the head, the
	// non-owned one from the local block produced by the targeted compaction.
	queryStream := func(metricName string) model.Matrix {
		s := stream{ctx: ctxWithUser}
		require.NoError(t, ingester.QueryStream(&client.QueryRequest{
			StartTimestampMs: math.MinInt64,
			EndTimestampMs:   math.MaxInt64,
			Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: model.MetricNameLabel, Value: metricName}},
		}, &s))
		res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
		require.NoError(t, err)
		return res
	}
	expected := func(metricName string) model.Matrix {
		return model.Matrix{{
			Metric: model.Metric{model.MetricNameLabel: model.LabelValue(metricName)},
			Values: []model.SamplePair{
				{Timestamp: model.Time(t1), Value: 1.0},
				{Timestamp: model.Time(t2), Value: 2.0},
			},
		}}
	}

	assert.Equal(t, expected(ownedName), queryStream(ownedName))
	assert.Equal(t, expected(nonOwnedName), queryStream(nonOwnedName))
}

// TestIngester_compactBlocksDueToNonOwnedSeries_ShouldHandleOOOSamples
// verifies the two-step eviction flow when both series contain out-of-order
// data. In step 1, CompactOOOHead flushes the OOO data of both series into an
// OOO block and clears their OOO state. In step 2, CompactSelectedSeries
// evicts the non-owned series from the head, while the owned series remains.
//
// This works because CompactSelectedSeries skips series with in-memory OOO
// state, and step 1 ensures the non-owned series no longer has any. The owned
// series keeps its in-order chunks in the head, while its OOO chunks are
// persisted on disk.
func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldHandleOOOSamples(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0 // run eviction immediately for tests

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1
	// Enable OOO ingestion at the tenant level so the ingester accepts samples whose
	// timestamps are below the head's MaxTime.
	limits.OutOfOrderTimeWindow = model.Duration(time.Hour)

	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1
	tOOO := t1 - 100 // out-of-order, well within the configured OOO window

	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)
	ownedName := ownedLabels.Get(model.MetricNameLabel)
	nonOwnedName := nonOwnedLabels.Get(model.MetricNameLabel)

	// For each series, push two in-order samples at t1 and t2, then an
	// out-of-order sample at tOOO so the series enters the OOO ingestion path and
	// acquires in-memory OOO state (s.ooo becomes non-nil).
	pushOne := func(lbls labels.Labels, ts int64, val float64) {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: ts, Val: val}},
		}}))
	}
	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		pushOne(lbls, t1, 1.0)
		pushOne(lbls, t2, 2.0)
		pushOne(lbls, tOOO, 0.5)
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount, "exactly one series should be owned")

	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	// The non-owned series should have been evicted; the owned series should remain.
	assert.Equal(t, uint64(1), db.Head().NumSeries())

	// Two blocks should be on disk: an OOO block from step 1 containing the OOO
	// data of both series, and a selected-series block from step 2 containing the
	// in-order data of the evicted non-owned series.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	blockIDs := listBlocksInDir(t, userBlocksDir)
	require.Len(t, blockIDs, 2)

	var oooBlockDir, selectedBlockDir string
	for _, blockID := range blockIDs {
		blockDir := filepath.Join(userBlocksDir, blockID.String())
		block, err := tsdb.OpenBlock(promslog.NewNopLogger(), blockDir, nil, nil)
		require.NoError(t, err)
		bm := block.Meta()
		require.NoError(t, block.Close())
		switch {
		case bm.Compaction.FromOutOfOrder():
			oooBlockDir = blockDir
		case bm.Compaction.FromSelectedSeries():
			selectedBlockDir = blockDir
		default:
			t.Fatalf("unexpected block hints: %+v", bm.Compaction.Hints)
		}
	}
	require.NotEmpty(t, oooBlockDir, "expected one block tagged FromOutOfOrder")
	require.NotEmpty(t, selectedBlockDir, "expected one block tagged FromSelectedSeries")

	// The OOO block contains the OOO sample of both series.
	oooSample := []model.SamplePair{{Timestamp: model.Time(tOOO), Value: 0.5}}
	assert.Equal(t, model.Matrix{{
		Metric: model.Metric{model.MetricNameLabel: model.LabelValue(ownedName)},
		Values: oooSample,
	}}, readMetricSamplesFromBlockDir(t, oooBlockDir, ownedName))
	assert.Equal(t, model.Matrix{{
		Metric: model.Metric{model.MetricNameLabel: model.LabelValue(nonOwnedName)},
		Values: oooSample,
	}}, readMetricSamplesFromBlockDir(t, oooBlockDir, nonOwnedName))

	// The selected-series block contains only the non-owned series's in-order samples.
	assert.Empty(t, readMetricSamplesFromBlockDir(t, selectedBlockDir, ownedName))
	assert.Equal(t, model.Matrix{{
		Metric: model.Metric{model.MetricNameLabel: model.LabelValue(nonOwnedName)},
		Values: []model.SamplePair{
			{Timestamp: model.Time(t1), Value: 1.0},
			{Timestamp: model.Time(t2), Value: 2.0},
		},
	}}, readMetricSamplesFromBlockDir(t, selectedBlockDir, nonOwnedName))

	// Both series remain queryable end-to-end. The result merges head data (owned series's
	// in-order samples), the local OOO block, and the local selected-series block.
	queryStream := func(metricName string) model.Matrix {
		s := stream{ctx: ctxWithUser}
		require.NoError(t, ingester.QueryStream(&client.QueryRequest{
			StartTimestampMs: math.MinInt64,
			EndTimestampMs:   math.MaxInt64,
			Matchers:         []*client.LabelMatcher{{Type: client.EQUAL, Name: model.MetricNameLabel, Value: metricName}},
		}, &s))
		res, err := client.StreamsToMatrixForTests(model.Earliest, model.Latest, s.responses)
		require.NoError(t, err)
		return res
	}
	expected := func(metricName string) model.Matrix {
		return model.Matrix{{
			Metric: model.Metric{model.MetricNameLabel: model.LabelValue(metricName)},
			Values: []model.SamplePair{
				{Timestamp: model.Time(tOOO), Value: 0.5},
				{Timestamp: model.Time(t1), Value: 1.0},
				{Timestamp: model.Time(t2), Value: 2.0},
			},
		}}
	}

	assert.Equal(t, expected(ownedName), queryStream(ownedName))
	assert.Equal(t, expected(nonOwnedName), queryStream(nonOwnedName))
}

func TestPrometheusEngineEvictsInOrderSeriesAfterOOOCompactionFails(t *testing.T) {
	opts := tsdb.DefaultOptions()
	opts.OutOfOrderTimeWindow = time.Hour.Milliseconds()
	opts.NewCompactorFunc = func(ctx context.Context, reg prometheus.Registerer, logger *slog.Logger, ranges []int64, pool chunkenc.Pool, _ *tsdb.Options) (tsdb.Compactor, error) {
		compactor, err := tsdb.NewLeveledCompactor(ctx, reg, logger, ranges, pool, nil)
		if err != nil {
			return nil, err
		}
		return oooFailingCompactor{Compactor: compactor}, nil
	}

	db, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	db.DisableCompactions()

	ctx := t.Context()
	app := db.Appender(ctx)
	inOrder, err := app.Append(0, labels.FromStrings(model.MetricNameLabel, "in_order"), 1000, 1)
	require.NoError(t, err)
	outOfOrder, err := app.Append(0, labels.FromStrings(model.MetricNameLabel, "out_of_order"), 1000, 1)
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	app = db.Appender(ctx)
	_, err = app.Append(outOfOrder, labels.EmptyLabels(), 999, 2)
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	var logs bytes.Buffer
	engine := &prometheusEngine{db: db, logger: log.NewLogfmtLogger(&logs)}
	require.NoError(t, engine.Evict(ctx, []storage.SeriesRef{inOrder, outOfOrder}))

	require.Contains(t, logs.String(), "level=warn")
	require.Contains(t, logs.String(), "injected OOO compaction failure")
	require.Equal(t, uint64(1), engine.Head().NumSeries())
	blocks := db.Blocks()
	require.Len(t, blocks, 1)
	meta := blocks[0].Meta()
	require.True(t, meta.Compaction.FromSelectedSeries())
	require.NotEmpty(t, readMetricSamplesFromBlockDir(t, filepath.Join(db.Dir(), meta.ULID.String()), "in_order"))
}

type oooFailingCompactor struct {
	tsdb.Compactor
}

func (c oooFailingCompactor) Write(dest string, b tsdb.BlockReader, mint, maxt int64, base *tsdb.BlockMeta) ([]ulid.ULID, error) {
	if base != nil && base.Compaction.FromOutOfOrder() {
		return nil, errors.New("injected OOO compaction failure")
	}
	return c.Compactor.Write(dest, b, mint, maxt, base)
}

// TestIngester_compactBlocksDueToNonOwnedSeries_ShouldRespectGracePeriod
// verifies that the grace period delays non-owned series eviction. No
// compaction or eviction occurs while the pending-refs last-update timestamp
// remains within the grace period. Eviction proceeds once the timestamp is
// older than the configured threshold.
func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldRespectGracePeriod(t *testing.T) {
	var (
		ctx         = context.Background()
		ctxWithUser = user.InjectOrgID(ctx, userID)
	)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	// A long min grace period that no real-time elapse can cross during the test; max grace
	// period is disabled so only the min-grace path is exercised.
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = time.Hour
	cfg.EarlyCompactionNonOwnedSeriesMaxGracePeriod = 0

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1

	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	// Push two series so one can remain owned (satisfying the per-tenant gate) while the
	// other is non-owned and exercises the grace-period gating.
	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)

	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
		}}))
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels:  lbls,
			Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
		}}))
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	// Configure ownership and queue the non-owned ref. This stamps the per-ref
	// add timestamps to time.Now().
	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount, "exactly one series should be owned")

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// First call: the grace period is fully in effect, so eviction must be skipped.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)
	require.Empty(t, listBlocksInDir(t, userBlocksDir), "no block should be produced while the grace period is in effect")
	require.Equal(t, uint64(2), db.Head().NumSeries(), "both series should still be in head while the grace period is in effect")

	// Backdate every pending ref so the grace period appears to have elapsed for all of them.
	backdated := time.Now().Add(-2 * time.Hour)
	db.pendingNonOwnedRefsMtx.Lock()
	for r := range db.pendingNonOwnedRefs {
		db.pendingNonOwnedRefs[r] = backdated
	}
	db.pendingNonOwnedRefsMtx.Unlock()

	// Second call: eviction should now proceed for the non-owned series.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)
	require.Len(t, listBlocksInDir(t, userBlocksDir), 1, "block should be produced after the grace period elapses")
	require.Equal(t, uint64(1), db.Head().NumSeries(), "non-owned series should be evicted from the head after the grace period elapses")
}

// TestIngester_compactBlocksDueToNonOwnedSeries_ShouldHandleScaleUp simulates
// an HPA scale-up where additional ingesters join the ring, reducing the
// per-ingester local threshold and causing some existing series to become
// non-owned.
//
// The test verifies that compactBlocksDueToNonOwnedSeries evicts those series
// after the scale-up, whereas the same ingester state would not have met the
// eviction threshold before the scale-up.
func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldHandleScaleUp(t *testing.T) {
	const numSeries = 10000

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0
	cfg.EarlyCompactionNonOwnedSeriesMaxGracePeriod = 0

	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute
	cfg.UseIngesterOwnedSeriesForLimits = true

	limits := defaultLimitsTestConfig()
	// Global threshold = 30000. With 3 zones and RF=3, the per-ingester local
	// threshold is 15000 before the scale-up (2 ingesters/zone) and 7500 after it
	// (4 ingesters/zone). The head contains 10000 series, so the threshold gate is
	// not met before the scale-up (10000 < 15000) but is met afterwards
	// (10000 >= 7500). The scale-up itself is what makes eviction eligible.
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 30000

	zones := []string{"zone-a", "zone-b", "zone-c"}

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	// setupScenario builds a ring with the given per-zone fan-out, pushes numSeries
	// series with two samples each into ingester[0] so the head has MinTime < MaxTime,
	// and assigns owned token ranges to the lower half of the uint32 keyspace so
	// roughly half the series become non-owned and are queued for eviction.
	setupScenario := func(t *testing.T, ingestersPerZone int) (*Ingester, *userTSDB, string, int) {
		ctxWithUser := user.InjectOrgID(context.Background(), userID)

		ingesters := setupTestIngesterRing(t, zones, ingestersPerZone, cfg, limits)
		ingester := ingesters[0]

		for i := 0; i < numSeries; i++ {
			lbls := labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", i))
			require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
				Labels:  lbls,
				Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
			}}))
			require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
				Labels:  lbls,
				Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
			}}))
		}

		db := ingester.getTSDB(userID)
		require.NotNil(t, db)
		require.Equal(t, uint64(numSeries), db.Head().NumSeries(), "all series should be in the head")

		db.ownedTokenRanges = ring.TokenRanges{0, math.MaxUint32 / uint32(ingestersPerZone)}
		require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
		ownedAfterRecompute := db.ownedSeriesState().ownedSeriesCount
		require.Less(t, ownedAfterRecompute, numSeries, "some series should be non-owned")
		require.Positive(t, ownedAfterRecompute, "some series should remain owned")

		blocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
		require.Empty(t, listBlocksInDir(t, blocksDir), "no blocks before eviction runs")
		db.pendingNonOwnedRefsMtx.Lock()
		nonOwned := len(db.pendingNonOwnedRefs)
		db.pendingNonOwnedRefsMtx.Unlock()
		t.Log("ingesters-per-zone", ingestersPerZone, "num-series", numSeries, "head-series", db.Head().NumSeries(), "owned-series", ownedAfterRecompute, "non-owned-series", nonOwned)

		return ingester, db, blocksDir, ownedAfterRecompute
	}

	t.Run("pre-scale-up topology skips eviction", func(t *testing.T) {
		// 2 ingesters/zone => localThreshold = 15000 > 10000, gate skips, no block produced.
		ingester, db, blocksDir, _ := setupScenario(t, 2)

		ingester.compactBlocksDueToNonOwnedSeries(context.Background(), 0)

		assert.Empty(t, listBlocksInDir(t, blocksDir), "gate should skip below the pre-scale-up local threshold")
		assert.Equal(t, uint64(numSeries), db.Head().NumSeries(), "no series should be evicted from the head")
	})

	t.Run("post-scale-up topology triggers eviction", func(t *testing.T) {
		// With 4 ingesters per zone, localThreshold = 7500. After the simulated
		// rebalance, only ~5000 series remain owned (about half of numSeries), while
		// the head still contains all 10000 series.
		//
		// Therefore:
		//   - compactBlocksToReducePerTenantOwnedSeries does not trigger because it
		//     gates on ownedSeriesCount >= localThreshold (5000 < 7500).
		//   - compactBlocksDueToNonOwnedSeries does trigger because it gates on
		//     Head().NumSeries() >= localThreshold (10000 >= 7500).
		//
		// This illustrates the gap closed by the new eviction path: after a scale-up,
		// non-owned series can still consume significant head memory even when the
		// owned-series compaction threshold is no longer met.
		ingester, db, blocksDir, postScaleOwned := setupScenario(t, 4)
		require.Less(t, postScaleOwned,
			ingester.limiter.ringStrategy.convertGlobalToLocalLimit(userID, limits.EarlyHeadCompactionOwnedSeriesThreshold),
			"owned-series count should sit below the post-scale-up local threshold so the older gate skips")

		ingester.compactBlocksToReducePerTenantOwnedSeries(context.Background(), time.Now())
		require.Empty(t, listBlocksInDir(t, blocksDir), "older owned-series gate should not fire after scale-up")
		require.Equal(t, uint64(numSeries), db.Head().NumSeries(), "no series should be evicted by the older path")

		ingester.compactBlocksDueToNonOwnedSeries(context.Background(), 0)

		require.Len(t, listBlocksInDir(t, blocksDir), 1, "block should be produced after scale-up")
		require.Equal(t, uint64(postScaleOwned), db.Head().NumSeries(), "only owned series should remain in the head")
	})

	t.Run("max grace period triggers eviction when threshold gate is closed", func(t *testing.T) {
		// Pre-scale-up (2 ingesters per zone), localThreshold = 15000 > Head().NumSeries()
		// = 10000, so the threshold gate blocks the fast eviction path.
		//
		// This simulates a tenant below its series limit. The non-owned series remain
		// in the head until the max grace period expires, at which point the slow path
		// bypasses the threshold gate and guarantees their eventual eviction.
		cfg.EarlyCompactionNonOwnedSeriesMaxGracePeriod = time.Minute
		ingester, db, blocksDir, _ := setupScenario(t, 2)

		// First call: min grace has elapsed (minGrace=0) but the threshold gate is closed
		// and the max grace period has not yet elapsed — no eviction.
		ingester.compactBlocksDueToNonOwnedSeries(context.Background(), 0)
		assert.Empty(t, listBlocksInDir(t, blocksDir), "closed gate should block eviction before max grace elapses")
		assert.Equal(t, uint64(numSeries), db.Head().NumSeries(), "all series should remain in the head")

		// Backdate every pending ref so the max grace period appears to have elapsed.
		backdated := time.Now().Add(-2 * time.Minute)
		db.pendingNonOwnedRefsMtx.Lock()
		for r := range db.pendingNonOwnedRefs {
			db.pendingNonOwnedRefs[r] = backdated
		}
		db.pendingNonOwnedRefsMtx.Unlock()

		// Second call: max grace elapsed, gate bypassed — non-owned series are evicted.
		ingester.compactBlocksDueToNonOwnedSeries(context.Background(), 0)
		assert.Len(t, listBlocksInDir(t, blocksDir), 1, "block should be produced once max grace elapses")
		assert.Less(t, db.Head().NumSeries(), uint64(numSeries), "non-owned series should be evicted from the head")
	})
}

// TestIngester_compactBlocksDueToNonOwnedSeries_StaleRefsAfterPriorEviction
// verifies that compactBlocksDueToNonOwnedSeries handles stale refs in
// pendingNonOwnedRefs gracefully.
//
// This covers the case where a series has already been evicted by
// compactBlocksToReducePerTenantOwnedSeries but its ref remains cached as
// pending non-owned. The stale ref should be ignored without error or panic,
// and no block should be produced.
func TestIngester_compactBlocksDueToNonOwnedSeries_StaleRefsAfterPriorEviction(t *testing.T) {
	ctx := context.Background()
	ctxWithUser := user.InjectOrgID(ctx, userID)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = 0
	cfg.EarlyCompactionNonOwnedSeriesMaxGracePeriod = 0
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.UseIngesterOwnedSeriesForLimits = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1
	limits.EarlyHeadCompactionMinEstimatedSeriesReductionPercentage = 0

	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	ownedLabels, nonOwnedLabels, minHash := pickOwnedAndNonOwnedSeries(t, userID)

	for _, lbls := range []labels.Labels{ownedLabels, nonOwnedLabels} {
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels: lbls, Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
		}}))
		require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
			Labels: lbls, Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
		}}))
	}

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(2), db.Head().NumSeries())

	// Configure ownership so one series is non-owned and gets queued in pendingNonOwnedRefs.
	db.ownedTokenRanges = ring.TokenRanges{0, minHash}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()))
	require.Equal(t, 1, db.ownedSeriesState().ownedSeriesCount)

	db.pendingNonOwnedRefsMtx.Lock()
	require.Len(t, db.pendingNonOwnedRefs, 1, "exactly one non-owned ref should be queued")
	db.pendingNonOwnedRefsMtx.Unlock()

	// Push a recent sample to the owned series so it survives the old path's
	// forced compaction. The owned series has data past the compaction cutoff
	// (now - idleTimeout), while the non-owned series does not and is evicted from
	// the head.
	tRecent := time.Now().UnixMilli()
	require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
		Labels: ownedLabels, Samples: []util_test.Sample{{TS: tRecent, Val: 3.0}},
	}}))

	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)

	// Run the old path. The non-owned series is evicted because it has no data
	// beyond forcedCompactionMaxTime, while the owned series survives due to its
	// recent sample. The evicted series ref remains cached in pendingNonOwnedRefs,
	// creating the stale-ref condition exercised by this test.
	ingester.compactBlocksToReducePerTenantOwnedSeries(ctx, time.Now())
	require.NotEmpty(t, listBlocksInDir(t, userBlocksDir), "old path should have produced at least one block")
	require.Equal(t, uint64(1), db.Head().NumSeries(), "non-owned series should be evicted by old path")

	db.pendingNonOwnedRefsMtx.Lock()
	require.Len(t, db.pendingNonOwnedRefs, 1, "stale ref should still be in pendingNonOwnedRefs")
	db.pendingNonOwnedRefsMtx.Unlock()

	blocksAfterOldPath := listBlocksInDir(t, userBlocksDir)

	// Now run the new path. The refs cached in pendingNonOwnedRefs are stale
	// because the corresponding series no longer exist in the head.
	// CompactSelectedSeries must drop missing refs and complete without producing
	// a block or returning an error.
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	require.Equal(t, blocksAfterOldPath, listBlocksInDir(t, userBlocksDir), "no additional block should be produced for stale refs")
	require.Equal(t, uint64(1), db.Head().NumSeries(), "head should still contain only the owned series")
}

// TestIngester_compactBlocksDueToNonOwnedSeries_ShouldEvictAgedRefsDespiteFresherOnes verifies
// that pending non-owned refs are evicted based on their individual grace periods.
//
// The test simulates a situation where some non-owned refs have been pending long enough to
// exceed the minimum grace period, while other refs have only recently become non-owned.
//
// The scenario is constructed in two steps:
//  1. Queue an initial batch of non-owned refs and backdate their timestamps so they appear
//     older than the minimum grace period.
//  2. Queue a second batch of non-owned refs using the current time, leaving the timestamps
//     of the older refs unchanged.
//
// When compaction runs, only the older refs should be selected for eviction, while the newer
// refs should remain pending. As a result, exactly one block should be compacted.
func TestIngester_compactBlocksDueToNonOwnedSeries_ShouldEvictAgedRefsDespiteFresherOnes(t *testing.T) {
	const (
		olderSeriesCount = 5
		newerSeriesCount = 5
		totalSeries      = olderSeriesCount + newerSeriesCount
	)

	ctx := context.Background()
	ctxWithUser := user.InjectOrgID(ctx, userID)

	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.UpdateIngesterOwnedSeries = true
	cfg.EarlyCompactionNonOwnedSeriesEnabled = true
	// minGrace is long enough that the fresh batch (phase 2) is well within grace; the older batch
	// is backdated to before this cutoff so it must be evicted.
	cfg.EarlyCompactionNonOwnedSeriesMinGracePeriod = time.Hour
	cfg.EarlyCompactionNonOwnedSeriesMaxGracePeriod = 0
	cfg.ActiveSeriesMetrics.Enabled = true
	cfg.UseIngesterOwnedSeriesForLimits = true
	cfg.ActiveSeriesMetrics.IdleTimeout = 20 * time.Minute

	limits := defaultLimitsTestConfig()
	limits.EarlyHeadCompactionOwnedSeriesThreshold = 1

	ingesters := setupTestIngesterRing(t, []string{"zone-a", "zone-b", "zone-c"}, 1, cfg, limits)
	ingester := ingesters[0]

	sampleTime, err := time.Parse(time.RFC3339, "2026-05-05T00:00:00Z")
	require.NoError(t, err)
	t1 := sampleTime.UnixMilli()
	t2 := t1 + 1

	pushBatch := func(start, end int) {
		for i := start; i < end; i++ {
			lbls := labels.FromStrings(model.MetricNameLabel, fmt.Sprintf("metric_%d", i))
			require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
				Labels:  lbls,
				Samples: []util_test.Sample{{TS: t1, Val: 1.0}},
			}}))
			require.NoError(t, pushSeriesToIngester(ctxWithUser, t, ingester, []util_test.Series{{
				Labels:  lbls,
				Samples: []util_test.Sample{{TS: t2, Val: 2.0}},
			}}))
		}
	}

	// Phase 1: push the older batch and queue them as non-owned.
	pushBatch(0, olderSeriesCount)
	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.Equal(t, uint64(olderSeriesCount), db.Head().NumSeries())

	// Empty owned-token-ranges marks every head series as non-owned. recomputeOwnedSeries then
	// stamps each ref's pending timestamp with time.Now().
	db.ownedTokenRanges = ring.TokenRanges{}
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")
	require.Equal(t, 0, db.ownedSeriesState().ownedSeriesCount, "no series should be owned")

	db.pendingNonOwnedRefsMtx.Lock()
	require.Len(t, db.pendingNonOwnedRefs, olderSeriesCount, "older batch should be queued as non-owned")
	// Backdate the older batch so its per-ref grace appears to have elapsed.
	backdated := time.Now().Add(-2 * time.Hour)
	for r := range db.pendingNonOwnedRefs {
		db.pendingNonOwnedRefs[r] = backdated
	}
	db.pendingNonOwnedRefsMtx.Unlock()

	// Phase 2: push the newer batch and recompute again. The older refs keep their backdated
	// timestamps; only the new refs are stamped with the current wall-clock time.
	pushBatch(olderSeriesCount, totalSeries)
	require.Equal(t, uint64(totalSeries), db.Head().NumSeries(), "head should contain both batches")
	require.True(t, db.recomputeOwnedSeries(0, "test", log.NewNopLogger()), "recomputeOwnedSeries should succeed")

	db.pendingNonOwnedRefsMtx.Lock()
	require.Len(t, db.pendingNonOwnedRefs, totalSeries, "both batches should be queued as non-owned")
	olderRetained := 0
	newerStamped := 0
	for _, ts := range db.pendingNonOwnedRefs {
		if ts.Equal(backdated) {
			olderRetained++
		} else if ts.After(backdated) {
			newerStamped++
		}
	}
	require.Equal(t, olderSeriesCount, olderRetained,
		"per-ref timestamps for the older batch must stay backdated despite the new arrivals")
	require.Equal(t, newerSeriesCount, newerStamped,
		"newer batch must carry timestamps later than the backdated value")
	db.pendingNonOwnedRefsMtx.Unlock()

	// Compaction must evict the older batch (its per-ref grace has elapsed) and leave the newer
	// batch pending.
	userBlocksDir := filepath.Join(ingester.cfg.BlocksStorageConfig.TSDB.Dir, userID)
	ingester.compactBlocksDueToNonOwnedSeries(ctx, 0)

	require.Len(t, listBlocksInDir(t, userBlocksDir), 1, "exactly one block should be produced for the older batch")
	require.Equal(t, uint64(newerSeriesCount), db.Head().NumSeries(), "only the newer batch should remain in the head")

	db.pendingNonOwnedRefsMtx.Lock()
	require.Len(t, db.pendingNonOwnedRefs, newerSeriesCount, "only the newer batch should remain pending")
	for _, ts := range db.pendingNonOwnedRefs {
		require.True(t, ts.After(backdated),
			"every retained pending ref must carry a fresher timestamp than the evicted batch")
	}
	db.pendingNonOwnedRefsMtx.Unlock()
}

// pickOwnedAndNonOwnedSeries returns two single-label series with distinct secondary hashes,
// designating the one with the lower hash as owned and the other as non-owned. The returned
// minHash is the lower of the two secondary hashes, so setting
// userTSDB.ownedTokenRanges = {0, minHash} makes ownedLabels owned and nonOwnedLabels non-owned.
func pickOwnedAndNonOwnedSeries(t *testing.T, userID string) (ownedLabels, nonOwnedLabels labels.Labels, minHash uint32) {
	t.Helper()
	labelsA := labels.FromStrings(model.MetricNameLabel, "metric_a")
	labelsB := labels.FromStrings(model.MetricNameLabel, "metric_b")
	hashA := mimirpb.ShardByAllLabels(userID, labelsA)
	hashB := mimirpb.ShardByAllLabels(userID, labelsB)
	require.NotEqual(t, hashA, hashB)
	if hashA < hashB {
		return labelsA, labelsB, hashA
	}
	return labelsB, labelsA, hashB
}

func setupTestIngesterRing(t *testing.T, zones []string, ingestersPerZone int, cfg Config, limitsCfg validation.Limits) []*Ingester {
	// Create a shared consul KV store so all ingesters join the same ring.
	consulClient, closer := consul.NewInMemoryClient(ring.GetCodec(), log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, closer.Close()) })

	ingesters := make([]*Ingester, 0, len(zones)*ingestersPerZone)
	for _, zone := range zones {
		for i := 0; i < ingestersPerZone; i++ {
			ingesterId := fmt.Sprintf("ingester-%s-%d", zone, i)
			cfg.IngesterRing.KVStore.Mock = consulClient
			cfg.IngesterRing.InstanceID = ingesterId
			cfg.IngesterRing.InstanceAddr = ingesterId
			cfg.IngesterRing.ZoneAwarenessEnabled = true
			cfg.IngesterRing.InstanceZone = zone

			ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limitsCfg, nil, "", nil)
			require.NoError(t, err)
			startAndWaitHealthy(t, ingester, r)

			// Tests using this helper expect owned series state to change only through their own actions
			// (pushes, ownedTokenRanges, recomputeOwnedSeries). Stop the background owned series service so
			// that a ticker-driven recompute, based on the real ring, cannot change owned series or pending
			// non-owned refs during the test.
			if ingester.ownedSeriesService != nil {
				require.NoError(t, services.StopAndAwaitTerminated(t.Context(), ingester.ownedSeriesService))
			}

			ingesters = append(ingesters, ingester)
		}
	}
	return ingesters
}
