// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/integration/backward_compatibility_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package integration

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/grafana/e2e"
	e2edb "github.com/grafana/e2e/db"
	amlabels "github.com/prometheus/alertmanager/pkg/labels"
	amsilence "github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/integration/e2ehistograms"
	"github.com/grafana/mimir/integration/e2emimir"
)

// previousVersionImages returns a list of previous image versions to test upgrade backwards compatibility against.
// If MIMIR_PREVIOUS_IMAGES is set to a comma separated list of image versions,
// then those will be used instead of the default versions.
// If MIMIR_PREVIOUS_IMAGES is set to a JSON, it supports mapping flags for those versions,
// see TestParsePreviousImageVersionOverrides for the JSON format to use.
func previousVersionImages(t *testing.T) map[string]e2emimir.FlagMapper {
	if images, set := imageVersionsFromEnv(t, "MIMIR_PREVIOUS_IMAGES"); set {
		return images
	}
	return DefaultPreviousVersionImages
}

// downgradeVersionImages returns the older images that the downgrade tests start on state written by the
// image under test. MIMIR_DOWNGRADE_IMAGES accepts the same formats as MIMIR_PREVIOUS_IMAGES.
// When MIMIR_DOWNGRADE_IMAGES is unset but MIMIR_PREVIOUS_IMAGES is set, the caller tests its own release
// line, so the default downgrade images don't apply.
// MIMIR_EXTRA_DOWNGRADE_IMAGES, in the same formats, adds images to whichever of those lists applies.
// Mimir's CI sets it to the most recent weekly release images, which change too often to be listed
// in DefaultDowngradeVersionImages.
func downgradeVersionImages(t *testing.T) map[string]e2emimir.FlagMapper {
	images := DefaultDowngradeVersionImages
	if fromEnv, set := imageVersionsFromEnv(t, "MIMIR_DOWNGRADE_IMAGES"); set {
		images = fromEnv
	} else if _, set := os.LookupEnv("MIMIR_PREVIOUS_IMAGES"); set {
		images = nil
	}

	extra, _ := imageVersionsFromEnv(t, "MIMIR_EXTRA_DOWNGRADE_IMAGES")
	if len(extra) == 0 {
		return images
	}
	// An image that is in both lists keeps the flag mapper of the extra list.
	merged := make(map[string]e2emimir.FlagMapper, len(images)+len(extra))
	maps.Copy(merged, images)
	maps.Copy(merged, extra)
	return merged
}

func imageVersionsFromEnv(t *testing.T, envVar string) (map[string]e2emimir.FlagMapper, bool) {
	images, set := imageVersionOverridesFromEnv(t, envVar)
	for key, mapper := range images {
		images[key] = e2emimir.ChainFlagMappers(mapper, defaultPreviousVersionGlobalOverrides)
	}
	return images, set
}

func TestBackwardCompatibility(t *testing.T) {
	for previousImage, oldFlagsMapper := range previousVersionImages(t) {
		t.Run(fmt.Sprintf("Backward compatibility upgrading from %s", previousImage), func(t *testing.T) {
			runIngesterSwapBackwardCompatibilityTest(t, previousImage, oldFlagsMapper, false)
		})
	}
}

func TestDowngradeCompatibility(t *testing.T) {
	for previousImage, oldFlagsMapper := range downgradeVersionImages(t) {
		t.Run(fmt.Sprintf("Downgrade compatibility to %s", previousImage), func(t *testing.T) {
			runIngesterSwapBackwardCompatibilityTest(t, previousImage, oldFlagsMapper, true)
		})
	}
}

func TestNewDistributorsCanPushToOldIngestersWithReplication(t *testing.T) {
	for previousImage, oldFlagsMapper := range previousVersionImages(t) {
		t.Run(fmt.Sprintf("Backward compatibility upgrading from %s", previousImage), func(t *testing.T) {
			runReplicationBackwardCompatibilityTest(t, previousImage, oldFlagsMapper, false)
		})
	}
}

func TestDowngradeCompatibilityOldDistributorsCanPushToNewIngestersWithReplication(t *testing.T) {
	for previousImage, oldFlagsMapper := range downgradeVersionImages(t) {
		t.Run(fmt.Sprintf("Downgrade compatibility to %s", previousImage), func(t *testing.T) {
			runReplicationBackwardCompatibilityTest(t, previousImage, oldFlagsMapper, true)
		})
	}
}

func TestDowngradeCompatibilityAlertmanager(t *testing.T) {
	for previousImage, oldFlagsMapper := range downgradeVersionImages(t) {
		t.Run(fmt.Sprintf("Downgrade compatibility alertmanager to %s", previousImage), func(t *testing.T) {
			runAlertmanagerDowngradeTest(t, previousImage, oldFlagsMapper)
		})
	}
}

func TestDowngradeCompatibilityIngestStorage(t *testing.T) {
	for previousImage, oldFlagsMapper := range downgradeVersionImages(t) {
		t.Run(fmt.Sprintf("Downgrade compatibility ingest storage to %s", previousImage), func(t *testing.T) {
			runIngestStorageDowngradeTest(t, previousImage, oldFlagsMapper)
		})
	}
}

func runIngesterSwapBackwardCompatibilityTest(t *testing.T, previousImage string, oldFlagsMapper e2emimir.FlagMapper, downgrade bool) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	const blockRangePeriod = 5 * time.Second

	flags := mergeFlags(
		BlocksStorageFlags(),
		BlocksStorageS3Flags(),
		map[string]string{
			"-blocks-storage.tsdb.dir":                 e2e.ContainerSharedDir + "/tsdb-shared",
			"-blocks-storage.tsdb.block-ranges-period": blockRangePeriod.String(),
			"-blocks-storage.tsdb.ship-interval":       "1s",
			"-blocks-storage.tsdb.retention-period":    ((blockRangePeriod * 2) - 1).String(),
		},
	)

	oldOpts := []e2emimir.Option{
		e2emimir.WithImage(previousImage),
		e2emimir.WithFlagMapper(oldFlagsMapper),
	}

	var firstIngesterName, secondIngesterName string
	var firstIngesterOpts, secondIngesterOpts, compactorOpts []e2emimir.Option
	if downgrade {
		firstIngesterName = "ingester-new"
		secondIngesterName = "ingester-old"
		secondIngesterOpts = oldOpts
		compactorOpts = oldOpts
	} else {
		firstIngesterName = "ingester-old"
		secondIngesterName = "ingester-new"
		firstIngesterOpts = oldOpts
	}

	// Start dependencies.
	consul := e2edb.NewConsul()
	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(consul, minio))

	// Start initial ingester and distributor.
	ingester := e2emimir.NewIngester(firstIngesterName, consul.NetworkHTTPEndpoint(), flags, firstIngesterOpts...)
	distributor := e2emimir.NewDistributor("distributor", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.StartAndWaitReady(distributor, ingester))

	// Wait until the distributor has updated the ring.
	// The distributor should have 512 tokens for the ingester ring and 1 for the distributor ring
	require.NoError(t, distributor.WaitSumMetrics(e2e.Equals(512+1), "cortex_ring_tokens_total"))

	// Push some series to Mimir.
	series1Timestamp := time.Now()
	series2Timestamp := series1Timestamp.Add(blockRangePeriod * 2)
	series1, expectedVector1, _ := generateFloatSeries("series_1", series1Timestamp, prompb.Label{Name: "label_1", Value: "label_1"})
	series2, expectedVector2, _ := generateFloatSeries("series_2", series2Timestamp, prompb.Label{Name: "label_2", Value: "label_2"})

	c, err := e2emimir.NewClient(distributor.HTTPEndpoint(), "", "", "", "user-1")
	require.NoError(t, err)

	res, err := c.Push(series1)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	// Shipped in the same block as series_1, so that the store-gateway reads a native histogram chunk.
	histogramSeries1, expectedHistogramVector1, _ := e2ehistograms.GenerateHistogramSeries("histogram_series_1", series1Timestamp)
	res, err = c.Push(histogramSeries1)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	res, err = c.Push(series2)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(1), "cortex_ingester_shipper_uploads_total"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(1), "cortex_ingester_memory_series"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(3), "cortex_ingester_memory_series_created_total"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(2), "cortex_ingester_memory_series_removed_total"))

	// Push another series to further compact another block and delete the first block
	// due to expired retention.
	series3Timestamp := series2Timestamp.Add(blockRangePeriod * 2)
	series3, expectedVector3, _ := generateFloatSeries("series_3", series3Timestamp, prompb.Label{Name: "label_3", Value: "label_3"})

	res, err = c.Push(series3)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(2), "cortex_ingester_shipper_uploads_total"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(1), "cortex_ingester_memory_series"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(4), "cortex_ingester_memory_series_created_total"))
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(3), "cortex_ingester_memory_series_removed_total"))

	// Native histograms use their own WAL record types. On replay, TSDB skips record types it doesn't know without an error.
	histogramSeries3, expectedHistogramVector3, _ := e2ehistograms.GenerateHistogramSeries("histogram_series_3", series3Timestamp)
	res, err = c.Push(histogramSeries3)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(2), "cortex_ingester_memory_series"))

	// Swap the ingester to the target version, reusing the shared TSDB dir (WAL + head + blocks).
	require.NoError(t, s.Stop(ingester))

	ingester = e2emimir.NewIngester(secondIngesterName, consul.NetworkHTTPEndpoint(), flags, secondIngesterOpts...)
	require.NoError(t, s.StartAndWaitReady(ingester))

	// Wait until the distributor has updated the ring.
	// The distributor should have 512 tokens for the ingester ring and 1 for the distributor ring
	require.NoError(t, distributor.WaitSumMetrics(e2e.Equals(512+1), "cortex_ring_tokens_total"))
	// Ensure series_3 and histogram_series_3 were restored from the WAL by the swapped ingester.
	require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(2), "cortex_ingester_memory_series"))

	// The swapped ingester must also accept appends to a series it restored from the WAL.
	series3AppendTimestamp := series3Timestamp.Add(time.Second)
	series3Append, expectedVector3Append, _ := generateFloatSeries("series_3", series3AppendTimestamp, prompb.Label{Name: "label_3", Value: "label_3"})
	res, err = c.Push(series3Append)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	// Start the compactor to have the bucket index created before querying.
	compactor := e2emimir.NewCompactor("compactor", consul.NetworkHTTPEndpoint(), flags, compactorOpts...)
	require.NoError(t, s.StartAndWaitReady(compactor))

	queryCases := mixedVersionQueryCases(previousImage, oldFlagsMapper)
	if downgrade {
		queryCases["old query-scheduler, query-frontend, querier and store-gateway"] = queryPathCase{
			querySchedulerOptions: oldOpts,
			queryFrontendOptions:  oldOpts,
			querierOptions:        oldOpts,
			storeGatewayOptions:   oldOpts,
		}
	}

	series3Timeseries := vectorToPrompbTimeseries(expectedVector3)
	series3Timeseries[0].Samples = append(series3Timeseries[0].Samples, vectorToPrompbTimeseries(expectedVector3Append)[0].Samples...)

	// series_1 and histogram_series_1 have been shipped to the storage in one block and series_2 in another
	// (series_3 and histogram_series_3 are still in the ingester), so the store-gateway is expected to load
	// at least 2 blocks before querying.
	checkQueriesWithCases(t, consul, flags, s, 1, 2, queryCases,
		[]instantQueryTest{
			{
				expr:           "series_1",
				time:           series1Timestamp,
				expectedVector: expectedVector1,
			}, {
				expr:           "histogram_series_1",
				time:           series1Timestamp,
				expectedVector: expectedHistogramVector1,
			}, {
				expr:           "series_2",
				time:           series2Timestamp,
				expectedVector: expectedVector2,
			}, {
				expr:           "series_3",
				time:           series3Timestamp,
				expectedVector: expectedVector3,
			}, {
				expr:           "series_3",
				time:           series3AppendTimestamp,
				expectedVector: expectedVector3Append,
			}, {
				expr:           "histogram_series_3",
				time:           series3Timestamp,
				expectedVector: expectedHistogramVector3,
			},
		},
		[]remoteReadRequestTest{
			{
				metricName:         "series_1",
				startTime:          series1Timestamp.Add(-time.Minute),
				endTime:            series1Timestamp.Add(time.Minute),
				expectedTimeseries: vectorToPrompbTimeseries(expectedVector1),
			}, {
				metricName:         "series_2",
				startTime:          series2Timestamp.Add(-time.Minute),
				endTime:            series2Timestamp.Add(time.Minute),
				expectedTimeseries: vectorToPrompbTimeseries(expectedVector2),
			}, {
				metricName:         "series_3",
				startTime:          series3Timestamp.Add(-time.Minute),
				endTime:            series3Timestamp.Add(time.Minute),
				expectedTimeseries: series3Timeseries,
			},
		},
	)
}

// Check for issues like https://github.com/cortexproject/cortex/issues/2356
func runReplicationBackwardCompatibilityTest(t *testing.T, previousImage string, oldFlagsMapper e2emimir.FlagMapper, downgrade bool) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	flags := mergeFlags(
		BlocksStorageFlags(),
		BlocksStorageS3Flags(),
		map[string]string{
			"-ingester.ring.replication-factor": "3",
		},
	)

	oldOpts := []e2emimir.Option{
		e2emimir.WithImage(previousImage),
		e2emimir.WithFlagMapper(oldFlagsMapper),
	}

	var ingesterOpts, distributorOpts []e2emimir.Option
	if downgrade {
		distributorOpts = oldOpts
	} else {
		ingesterOpts = oldOpts
	}

	consul := e2edb.NewConsul()
	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(consul, minio))

	ingester1 := e2emimir.NewIngester("ingester-1", consul.NetworkHTTPEndpoint(), flags, ingesterOpts...)
	ingester2 := e2emimir.NewIngester("ingester-2", consul.NetworkHTTPEndpoint(), flags, ingesterOpts...)
	ingester3 := e2emimir.NewIngester("ingester-3", consul.NetworkHTTPEndpoint(), flags, ingesterOpts...)
	distributor := e2emimir.NewDistributor("distributor", consul.NetworkHTTPEndpoint(), flags, distributorOpts...)
	require.NoError(t, s.StartAndWaitReady(distributor, ingester1, ingester2, ingester3))

	// 512 tokens per ingester + 1 for the distributor ring.
	require.NoError(t, distributor.WaitSumMetrics(e2e.Equals(3*512+1), "cortex_ring_tokens_total"))

	now := time.Now()
	series, expectedVector, _ := generateFloatSeries("series_1", now)

	c, err := e2emimir.NewClient(distributor.HTTPEndpoint(), "", "", "", "user-1")
	require.NoError(t, err)

	res, err := c.Push(series)
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)

	// A 200 only proves a write quorum (2 of 3), so check that every replica ingested the sample.
	for _, ingester := range []*e2emimir.MimirService{ingester1, ingester2, ingester3} {
		require.NoError(t, ingester.WaitSumMetrics(e2e.Equals(1), "cortex_ingester_ingested_samples_total"))
	}

	var queryCases map[string]queryPathCase
	if downgrade {
		queryCases = map[string]queryPathCase{
			"old query-scheduler, query-frontend, querier and store-gateway": {
				querySchedulerOptions: oldOpts,
				queryFrontendOptions:  oldOpts,
				querierOptions:        oldOpts,
				storeGatewayOptions:   oldOpts,
			},
			"new query-scheduler, query-frontend, querier and store-gateway": {},
		}
	} else {
		queryCases = mixedVersionQueryCases(previousImage, oldFlagsMapper)
	}

	checkQueriesWithCases(t, consul, flags, s, 3, 0, queryCases, []instantQueryTest{{
		time:           now,
		expr:           "series_1",
		expectedVector: expectedVector,
	}}, nil)
}

func runAlertmanagerDowngradeTest(t *testing.T, previousImage string, oldFlagsMapper e2emimir.FlagMapper) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	consul := e2edb.NewConsul()
	minio := e2edb.NewMinio(9000, alertsBucketName)
	require.NoError(t, s.StartAndWaitReady(consul, minio))
	require.NoError(t, uploadAlertmanagerConfig(minio, alertsBucketName, "user-1", simpleAlertmanagerConfig))

	flags := mergeFlags(
		AlertmanagerFlags(),
		AlertmanagerS3Flags(),
		AlertmanagerShardingFlags(consul.NetworkHTTPEndpoint(), 1),
		AlertmanagerPersisterFlags("1s"),
	)

	amNew := e2emimir.NewAlertmanager("alertmanager-new", flags)
	require.NoError(t, s.StartAndWaitReady(amNew))
	require.NoError(t, amNew.WaitSumMetrics(e2e.Equals(1), "cortex_alertmanager_tenants_owned"))
	require.NoError(t, amNew.WaitSumMetrics(e2e.Equals(1), "cortex_alertmanager_config_last_reload_successful"))

	ctx := t.Context()
	now := time.Now()
	cNew, err := e2emimir.NewClient("", "", amNew.HTTPEndpoint(), "", "user-1")
	require.NoError(t, err)

	wantSilences := []struct {
		id      string
		matcher amlabels.Matcher
		comment string
	}{
		{matcher: amlabels.Matcher{Name: "alertname", Value: "SilencedAlert", Type: amlabels.MatchEqual}, comment: "exact matcher downgrade test"},
		{matcher: amlabels.Matcher{Name: "env", Value: "staging|qa", Type: amlabels.MatchRegexp}, comment: "regex matcher downgrade test"},
	}
	for i := range wantSilences {
		id, err := cNew.CreateSilence(ctx, e2emimir.Silence{
			Matchers:  amlabels.Matchers{&wantSilences[i].matcher},
			Comment:   wantSilences[i].comment,
			CreatedBy: "test",
			StartsAt:  now,
			EndsAt:    now.Add(time.Hour),
		})
		require.NoError(t, err)
		wantSilences[i].id = id
	}
	require.NoError(t, amNew.WaitSumMetrics(e2e.Equals(float64(len(wantSilences))), "cortex_alertmanager_silences"))

	// The persist counter is incremented when a cycle starts, so the first cycle after this point snapshots the
	// silences, and it has finished once a second cycle has started. Persist cycles run one at a time, so if
	// the failure counter hasn't changed by then, the snapshot holding the silences was uploaded.
	persistMetrics := []string{"cortex_alertmanager_state_persist_total", "cortex_alertmanager_state_persist_failed_total"}
	beforePersist, err := amNew.SumMetrics(persistMetrics, e2e.SkipMissingMetrics)
	require.NoError(t, err)
	require.NoError(t, amNew.WaitSumMetricsWithOptions(func(sums ...float64) bool {
		return sums[0] >= beforePersist[0]+2 && sums[1] == beforePersist[1]
	}, persistMetrics, e2e.SkipMissingMetrics))
	require.NoError(t, s.Stop(amNew))

	amOld := e2emimir.NewAlertmanager(
		"alertmanager-old",
		flags,
		e2emimir.WithImage(previousImage),
		e2emimir.WithFlagMapper(oldFlagsMapper),
	)
	require.NoError(t, s.StartAndWaitReady(amOld))
	require.NoError(t, amOld.WaitSumMetrics(e2e.Equals(1), "cortex_alertmanager_tenants_owned"))
	require.NoError(t, amOld.WaitSumMetrics(e2e.Equals(1), "cortex_alertmanager_config_last_reload_successful"))
	require.NoError(t, amOld.WaitSumMetrics(e2e.Equals(float64(len(wantSilences))), "cortex_alertmanager_silences"))

	cOld, err := e2emimir.NewClient("", "", amOld.HTTPEndpoint(), "", "user-1")
	require.NoError(t, err)

	silences, err := cOld.GetSilences(ctx)
	require.NoError(t, err)
	require.Len(t, silences, len(wantSilences))
	silencesByID := make(map[string]e2emimir.Silence, len(silences))
	for _, sil := range silences {
		silencesByID[sil.ID] = sil
	}
	for _, want := range wantSilences {
		got, ok := silencesByID[want.id]
		require.True(t, ok, "missing restored silence %s", want.id)
		assert.Equal(t, amsilence.SilenceStateActive, got.Status.State)
		assert.Equal(t, want.comment, got.Comment)
		require.Len(t, got.Matchers, 1)
		assert.Equal(t, want.matcher.Name, got.Matchers[0].Name)
		assert.Equal(t, want.matcher.Value, got.Matchers[0].Value)
		assert.Equal(t, want.matcher.Type, got.Matchers[0].Type)
	}

	// Verify restored silences suppress only matching alerts.
	for _, ls := range []model.LabelSet{
		{"alertname": "SilencedAlert", "env": "prod"},
		{"alertname": "RegexSilencedAlert", "env": "staging"},
		{"alertname": "ActiveAlert", "env": "prod"},
	} {
		require.NoError(t, cOld.SendAlertToAlermanager(ctx, &model.Alert{Labels: ls, StartsAt: now, EndsAt: now.Add(time.Hour)}))
	}

	type alertStatus struct {
		State      string
		SilencedBy []string
	}
	wantAlerts := map[string]alertStatus{
		"SilencedAlert":      {State: "suppressed", SilencedBy: []string{wantSilences[0].id}},
		"RegexSilencedAlert": {State: "suppressed", SilencedBy: []string{wantSilences[1].id}},
		"ActiveAlert":        {State: "active", SilencedBy: []string{}},
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		raw, err := cOld.GetAlertmanager(ctx, "api/v2/alerts")
		require.NoError(c, err)
		var alerts []struct {
			Labels map[string]string `json:"labels"`
			Status struct {
				State      string   `json:"state"`
				SilencedBy []string `json:"silencedBy"`
			} `json:"status"`
		}
		require.NoError(c, json.Unmarshal([]byte(raw), &alerts))

		gotAlerts := make(map[string]alertStatus, len(alerts))
		for _, a := range alerts {
			name := a.Labels["alertname"]
			require.NotContains(c, gotAlerts, name, "duplicate alert")
			silencedBy := a.Status.SilencedBy
			if silencedBy == nil {
				silencedBy = []string{}
			}
			gotAlerts[name] = alertStatus{State: a.Status.State, SilencedBy: silencedBy}
		}
		assert.Equal(c, wantAlerts, gotAlerts)
	}, 2*time.Minute, 250*time.Millisecond, "restored silences don't suppress exactly the matching alerts after the downgrade")
}

// runIngestStorageDowngradeTest rolls the ingester and the querier back to previousImage while the distributor
// of the image under test keeps writing to Kafka. The distributor is the last component a rollback reaches, so the
// older ingester has to consume records written with the newer distributor's default record version. It skips a
// record whose version it doesn't support and still becomes ready, so only the queried samples show the loss.
func runIngestStorageDowngradeTest(t *testing.T, previousImage string, oldFlagsMapper e2emimir.FlagMapper) {
	s, err := e2e.NewScenario(networkName)
	require.NoError(t, err)
	defer s.Close()

	consul := e2edb.NewConsul()
	kafka := e2edb.NewKafka()
	flags := mergeFlags(
		BlocksStorageFlags(),
		BlocksStorageS3Flags(),
		IngestStorageFlags(e2edb.KafkaAuthNone),
		map[string]string{
			// Both ingesters own the same partition, consumer group and TSDB directory, like a pod that is rolled back.
			"-ingester.ring.instance-id": "ingester-0",
			"-blocks-storage.tsdb.dir":   e2e.ContainerSharedDir + "/tsdb-shared",
		},
	)
	minio := e2edb.NewMinio(9000, flags["-blocks-storage.s3.bucket-name"])
	require.NoError(t, s.StartAndWaitReady(consul, minio, kafka))

	oldOpts := []e2emimir.Option{
		e2emimir.WithImage(previousImage),
		// The default downgrade images drop the partition ring flags, which ingest storage needs.
		e2emimir.WithFlagMapper(e2emimir.ChainFlagMappers(oldFlagsMapper, e2emimir.SetFlagMapper(map[string]string{
			"-ingester.partition-ring.store":           "consul",
			"-ingester.partition-ring.consul.hostname": consul.NetworkHTTPEndpoint(),
		}))),
	}
	activePartition := e2e.WithLabelMatchers(labels.MustNewMatcher(labels.MatchEqual, "state", "Active"))

	distributor := e2emimir.NewDistributor("distributor", consul.NetworkHTTPEndpoint(), flags)
	ingesterNew := e2emimir.NewIngester("ingester-new", consul.NetworkHTTPEndpoint(), flags)
	querierNew := e2emimir.NewQuerier("querier-new", consul.NetworkHTTPEndpoint(), flags)
	require.NoError(t, s.StartAndWaitReady(distributor, ingesterNew, querierNew))
	for _, svc := range []*e2emimir.MimirService{distributor, querierNew} {
		require.NoError(t, svc.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_partition_ring_partitions"}, activePartition), svc.Name())
	}

	cNew, err := e2emimir.NewClient(distributor.HTTPEndpoint(), querierNew.HTTPEndpoint(), "", "", "user-1")
	require.NoError(t, err)

	type pushedSeries struct {
		name     string
		ts       time.Time
		expected model.Vector
	}
	var pushed []pushedSeries
	push := func(phase string) {
		ts := time.Now()
		floats, expectedFloats, _ := generateFloatSeries("series_"+phase, ts)
		histograms, expectedHistograms, _ := e2ehistograms.GenerateHistogramSeries("histogram_series_"+phase, ts)
		for _, series := range [][]prompb.TimeSeries{floats, histograms} {
			res, err := cNew.Push(series)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, res.StatusCode)
		}
		pushed = append(pushed,
			pushedSeries{name: "series_" + phase, ts: ts, expected: expectedFloats},
			pushedSeries{name: "histogram_series_" + phase, ts: ts, expected: expectedHistograms},
		)
	}
	requireQueryable := func(c *e2emimir.Client) {
		for _, series := range pushed {
			result, _, _, err := c.Query(series.name, series.ts)
			require.NoError(t, err, series.name)
			require.Equal(t, model.ValVector, result.Type(), series.name)
			assert.Equal(t, series.expected, result.(model.Vector), series.name)
		}
	}

	push("before_downgrade")
	requireQueryable(cNew)

	// These records are produced while no ingester runs, so the older ingester can only get them from Kafka.
	require.NoError(t, s.Stop(ingesterNew, querierNew))
	push("during_downgrade")

	ingesterOld := e2emimir.NewIngester("ingester-old", consul.NetworkHTTPEndpoint(), flags, oldOpts...)
	querierOld := e2emimir.NewQuerier("querier-old", consul.NetworkHTTPEndpoint(), flags, oldOpts...)
	require.NoError(t, s.StartAndWaitReady(ingesterOld, querierOld))
	require.NoError(t, querierOld.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_partition_ring_partitions"}, activePartition))
	require.NoError(t, querierOld.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
		labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
		labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))

	push("after_downgrade")

	cOld, err := e2emimir.NewClient("", querierOld.HTTPEndpoint(), "", "", "user-1")
	require.NoError(t, err)
	requireQueryable(cOld)
}

type queryPathCase struct {
	querySchedulerOptions []e2emimir.Option
	queryFrontendOptions  []e2emimir.Option
	querierOptions        []e2emimir.Option
	storeGatewayOptions   []e2emimir.Option
}

func mixedVersionQueryCases(previousImage string, oldFlagsMapper e2emimir.FlagMapper) map[string]queryPathCase {
	oldOpts := []e2emimir.Option{
		e2emimir.WithImage(previousImage),
		e2emimir.WithFlagMapper(oldFlagsMapper),
	}
	return map[string]queryPathCase{
		"old query-frontend, new querier and store-gateway": {
			queryFrontendOptions: oldOpts,
		},
		"new query-frontend and store-gateway, old querier": {
			querierOptions: oldOpts,
		},
		"new query-frontend and querier, old store-gateway": {
			storeGatewayOptions: oldOpts,
		},
	}
}

func checkQueriesWithCases(
	t *testing.T,
	consul *e2e.HTTPService,
	flags map[string]string,
	s *e2e.Scenario,
	numIngesters int,
	expectedStoreGatewayBlocks int,
	cases map[string]queryPathCase,
	instantQueries []instantQueryTest,
	remoteReadRequests []remoteReadRequestTest,
) {
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			caseFlags := mergeFlags(flags)

			// Start the query-scheduler.
			queryScheduler := e2emimir.NewQueryScheduler("query-scheduler", caseFlags, c.querySchedulerOptions...)
			defer func() {
				require.NoError(t, s.Stop(queryScheduler))
			}()
			require.NoError(t, s.StartAndWaitReady(queryScheduler))
			caseFlags["-query-frontend.scheduler-address"] = queryScheduler.NetworkGRPCEndpoint()
			caseFlags["-querier.scheduler-address"] = queryScheduler.NetworkGRPCEndpoint()

			// Start query-frontend.
			queryFrontend := e2emimir.NewQueryFrontend("query-frontend", consul.NetworkHTTPEndpoint(), caseFlags, c.queryFrontendOptions...)
			require.NoError(t, s.Start(queryFrontend))
			defer func() {
				require.NoError(t, s.Stop(queryFrontend))
			}()

			// Start querier and store-gateway.
			querier := e2emimir.NewQuerier("querier", consul.NetworkHTTPEndpoint(), caseFlags, c.querierOptions...)
			storeGateway := e2emimir.NewStoreGateway("store-gateway", consul.NetworkHTTPEndpoint(), caseFlags, c.storeGatewayOptions...)

			require.NoError(t, s.Start(querier, storeGateway))
			defer func() {
				require.NoError(t, s.Stop(querier, storeGateway))
			}()

			// Wait until querier, query-frontend and store-gateway are ready, and the querier has updated the ring.
			require.NoError(t, s.WaitReady(querier, queryFrontend, storeGateway))
			require.NoError(t, querier.WaitSumMetricsWithOptions(e2e.Equals(float64(numIngesters)), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
				labels.MustNewMatcher(labels.MatchEqual, "name", "ingester"),
				labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))
			require.NoError(t, querier.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
				labels.MustNewMatcher(labels.MatchEqual, "name", "store-gateway-client"),
				labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))

			// Wait until the query-frontend has seen the querier in the querier ring, because the query-frontend
			// fails queries while that ring is empty. WaitReady isn't enough when the query-frontend runs the
			// previous image, because older query-frontends report ready before they have seen any querier.
			require.NoError(t, queryFrontend.WaitSumMetricsWithOptions(e2e.Equals(1), []string{"cortex_ring_members"}, e2e.WithLabelMatchers(
				labels.MustNewMatcher(labels.MatchEqual, "name", "querier"),
				labels.MustNewMatcher(labels.MatchEqual, "state", "ACTIVE"))))

			// Wait until the store-gateway has loaded the blocks before querying.
			//
			// The store-gateway switches to ACTIVE in the ring only after its initial block sync completes,
			// but if that sync runs before the compactor has published the per-tenant bucket index, the
			// missing bucket index is treated as a legit empty result: the store-gateway becomes ACTIVE
			// having loaded zero blocks and only loads them on a later periodic sync. Since we start the
			// compactor and the store-gateway at roughly the same time, the querier (which only waits for the
			// store-gateway to be ACTIVE) may query in that window and fail the store consistency check
			// ("err-mimir-store-consistency-check-failed").
			//
			// The number of loaded blocks may be higher than expectedStoreGatewayBlocks if the compactor has
			// already compacted the source blocks into new ones (the source blocks are retained until the
			// deletion delay elapses), so we only require that at least the expected number have been loaded.
			if expectedStoreGatewayBlocks > 0 {
				require.NoError(t, storeGateway.WaitSumMetricsWithOptions(e2e.GreaterOrEqual(float64(expectedStoreGatewayBlocks)), []string{"cortex_bucket_store_blocks_loaded"}, e2e.WaitMissingMetrics))
			}

			// Query the series.
			endpoint := queryFrontend.HTTPEndpoint()
			c, err := e2emimir.NewClient("", endpoint, "", "", "user-1")
			require.NoError(t, err)

			for _, query := range instantQueries {
				t.Run(fmt.Sprintf("instant query: %s", query.expr), func(t *testing.T) {
					result, _, _, err := c.Query(query.expr, query.time)
					require.NoError(t, err)
					require.Equal(t, model.ValVector, result.Type())
					require.Equal(t, query.expectedVector, result.(model.Vector))
				})
			}

			for _, req := range remoteReadRequests {
				t.Run(fmt.Sprintf("remote read: %s", req.metricName), func(t *testing.T) {
					httpRes, result, _, err := c.RemoteRead(remoteReadQueryByMetricName(req.metricName, req.startTime, req.endTime))
					require.NoError(t, err)
					require.Equal(t, http.StatusOK, httpRes.StatusCode)
					require.NotNil(t, result)
					require.Equal(t, req.expectedTimeseries, result.Timeseries)
				})
			}
		})
	}
}

type instantQueryTest struct {
	expr           string
	time           time.Time
	expectedVector model.Vector
}

type remoteReadRequestTest struct {
	metricName         string
	startTime          time.Time
	endTime            time.Time
	expectedTimeseries []*prompb.TimeSeries
}

type testingLogger interface{ Logf(string, ...interface{}) }

func imageVersionOverridesFromEnv(t *testing.T, envVar string) (overrides map[string]e2emimir.FlagMapper, overridesSet bool) {
	envVal, present := os.LookupEnv(envVar)
	if !present {
		return nil, false
	}

	var err error
	overrides, err = parsePreviousImageVersionOverrides(envVal, t)
	require.NoError(t, err)
	return overrides, true
}

func parsePreviousImageVersionOverrides(env string, logger testingLogger) (map[string]e2emimir.FlagMapper, error) {
	if env == "" {
		return nil, nil
	}

	overrides := map[string]e2emimir.FlagMapper{}
	if strings.TrimSpace(env)[0] != '{' {
		logger.Logf("Overriding previous images with comma separated image names: %s", env)
		for _, image := range strings.Split(env, ",") {
			overrides[image] = e2emimir.NoopFlagMapper
		}
		return overrides, nil
	}
	logger.Logf("Overriding previous images with JSON: %s", env)

	if err := json.Unmarshal([]byte(env), &overrides); err != nil {
		return nil, fmt.Errorf("can't unmarshal previous image version overrides as JSON: %w", err)
	}
	return overrides, nil
}

func TestParsePreviousImageVersionOverrides(t *testing.T) {
	t.Run("empty overrides", func(t *testing.T) {
		overrides, err := parsePreviousImageVersionOverrides("", t)
		require.NoError(t, err)
		require.Empty(t, overrides)
	})

	t.Run("one version override", func(t *testing.T) {
		overrides, err := parsePreviousImageVersionOverrides("first", t)
		require.NoError(t, err)
		require.Len(t, overrides, 1)
		require.NotNil(t, overrides["first"])
	})

	t.Run("comma separated overrides", func(t *testing.T) {
		overrides, err := parsePreviousImageVersionOverrides("first,second", t)
		require.NoError(t, err)
		require.Len(t, overrides, 2)
		require.NotNil(t, overrides["first"])
		require.NotNil(t, overrides["second"])
	})

	t.Run("json overrides with flag mappers", func(t *testing.T) {
		inputFlags := map[string]string{
			"a": "1",
			"b": "2",
			"c": "3",
			"d": "4",
			"e": "5",
		}
		expectedFlags := map[string]string{
			"x": "1",
			"y": "2",
			"e": "5",
			"z": "10",
		}

		jsonOverrides := `
			{
				"first": [
					{"remove": ["c", "d"]},
					{"rename": {"a": "x", "b": "y"}},
					{"set": {"z":"10"}}
				],
				"second": []
			}`

		overrides, err := parsePreviousImageVersionOverrides(jsonOverrides, t)
		require.NoError(t, err)
		require.Len(t, overrides, 2)

		require.NotNil(t, overrides["first"])
		require.Equal(t, expectedFlags, overrides["first"](inputFlags))

		require.NotNil(t, overrides["second"])
		require.Equal(t, inputFlags, overrides["second"](inputFlags))
	})
}

func TestDowngradeVersionImages(t *testing.T) {
	setEnv := func(t *testing.T, previous, downgrade, extra *string) {
		for name, value := range map[string]*string{"MIMIR_PREVIOUS_IMAGES": previous, "MIMIR_DOWNGRADE_IMAGES": downgrade, "MIMIR_EXTRA_DOWNGRADE_IMAGES": extra} {
			t.Setenv(name, "")
			if value == nil {
				require.NoError(t, os.Unsetenv(name))
			} else {
				t.Setenv(name, *value)
			}
		}
	}
	str := func(s string) *string { return &s }
	imageNames := func(images map[string]e2emimir.FlagMapper) []string {
		names := make([]string, 0, len(images))
		for name := range images {
			names = append(names, name)
		}
		return names
	}

	t.Run("defaults when neither variable is set", func(t *testing.T) {
		setEnv(t, nil, nil, nil)
		require.ElementsMatch(t, imageNames(DefaultDowngradeVersionImages), imageNames(downgradeVersionImages(t)))
	})

	t.Run("no images when only MIMIR_PREVIOUS_IMAGES is set", func(t *testing.T) {
		setEnv(t, str("{}"), nil, nil)
		require.Empty(t, downgradeVersionImages(t))

		setEnv(t, str("grafana/mimir:1.0.0"), nil, nil)
		require.Empty(t, downgradeVersionImages(t))
	})

	t.Run("MIMIR_DOWNGRADE_IMAGES wins", func(t *testing.T) {
		setEnv(t, str("{}"), str("grafana/mimir:1.0.0,grafana/mimir:1.1.0"), nil)
		require.ElementsMatch(t, []string{"grafana/mimir:1.0.0", "grafana/mimir:1.1.0"}, imageNames(downgradeVersionImages(t)))

		setEnv(t, nil, str("{}"), nil)
		require.Empty(t, downgradeVersionImages(t))
	})

	t.Run("upgrade images ignore MIMIR_DOWNGRADE_IMAGES and MIMIR_EXTRA_DOWNGRADE_IMAGES", func(t *testing.T) {
		setEnv(t, nil, str("grafana/mimir:1.0.0"), str("grafana/mimir:1.1.0"))
		require.ElementsMatch(t, imageNames(DefaultPreviousVersionImages), imageNames(previousVersionImages(t)))
	})

	t.Run("MIMIR_EXTRA_DOWNGRADE_IMAGES adds to the defaults", func(t *testing.T) {
		setEnv(t, nil, nil, str("grafana/mimir:1.0.0,grafana/mimir:1.1.0"))
		require.ElementsMatch(t, append(imageNames(DefaultDowngradeVersionImages), "grafana/mimir:1.0.0", "grafana/mimir:1.1.0"), imageNames(downgradeVersionImages(t)))

		// The defaults must not be modified by the merge.
		setEnv(t, nil, nil, nil)
		require.ElementsMatch(t, imageNames(DefaultDowngradeVersionImages), imageNames(downgradeVersionImages(t)))
	})

	t.Run("an empty MIMIR_EXTRA_DOWNGRADE_IMAGES adds nothing", func(t *testing.T) {
		setEnv(t, nil, nil, str(""))
		require.ElementsMatch(t, imageNames(DefaultDowngradeVersionImages), imageNames(downgradeVersionImages(t)))
	})

	t.Run("MIMIR_EXTRA_DOWNGRADE_IMAGES adds to MIMIR_DOWNGRADE_IMAGES", func(t *testing.T) {
		setEnv(t, nil, str("grafana/mimir:1.0.0"), str("grafana/mimir:1.1.0"))
		require.ElementsMatch(t, []string{"grafana/mimir:1.0.0", "grafana/mimir:1.1.0"}, imageNames(downgradeVersionImages(t)))
	})

	t.Run("MIMIR_EXTRA_DOWNGRADE_IMAGES is the only list when only MIMIR_PREVIOUS_IMAGES is set", func(t *testing.T) {
		setEnv(t, str("grafana/mimir:1.0.0"), nil, str("grafana/mimir:1.1.0"))
		require.Equal(t, []string{"grafana/mimir:1.1.0"}, imageNames(downgradeVersionImages(t)))
	})

	t.Run("MIMIR_EXTRA_DOWNGRADE_IMAGES accepts flag mappers", func(t *testing.T) {
		setEnv(t, nil, nil, str(`{"grafana/mimir:1.1.0": [{"remove": ["-new-flag"]}]}`))
		mapper := downgradeVersionImages(t)["grafana/mimir:1.1.0"]
		require.NotNil(t, mapper)
		require.Equal(t, map[string]string{"-old-flag": "1"}, mapper(map[string]string{"-old-flag": "1", "-new-flag": "2"}))
	})
}
