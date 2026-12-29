// SPDX-License-Identifier: AGPL-3.0-only

package costattribution

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/costattribution/costattributionmodel"
	"github.com/grafana/mimir/pkg/mimirpb"
)

func TestNewSampleTracker(t *testing.T) {
	testCases := map[string]struct {
		costAttributionLabels costattributionmodel.Labels
		expectedErr           error
	}{
		"happy case single label": {
			costAttributionLabels: costattributionmodel.Labels{{Input: "good_label", Output: "good_label"}},
			expectedErr:           nil,
		},
		"happy case multiple labels": {
			costAttributionLabels: costattributionmodel.Labels{
				{Input: "good_label", Output: "good_label"},
				{Input: "another_good_label", Output: "another_good_label"},
			},
			expectedErr: nil,
		},
		"incorrect label name causes an error single label": {
			costAttributionLabels: costattributionmodel.Labels{{Input: "__bad_label__", Output: "__bad_label__"}},
			expectedErr:           fmt.Errorf(`failed to create a sample tracker for tenant tenant-1: "__bad_label__" is not a valid label name for metric "cortex_distributor_received_attributed_samples_total"`),
		},
		"incorrect label name causes an error multiple labels": {
			costAttributionLabels: costattributionmodel.Labels{
				{Input: "good_label", Output: "good_label"},
				{Input: "__bad_label__", Output: "__bad_label__"},
			},
			expectedErr: fmt.Errorf(`failed to create a sample tracker for tenant tenant-1: "__bad_label__" is not a valid label name for metric "cortex_distributor_received_attributed_samples_total"`),
		},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			st, stErr := newSampleTracker("tenant-1", costattributionmodel.DefaultTrackerName, testCase.costAttributionLabels, false, 10, 1*time.Minute, log.NewNopLogger())
			if testCase.expectedErr == nil {
				require.NoError(t, stErr)
				require.NotNil(t, st)
			} else {
				require.Error(t, stErr)
				require.EqualError(t, stErr, testCase.expectedErr.Error())
				require.Nil(t, st)
			}
		})
	}
}

func TestSampleTracker_hasSameLabels(t *testing.T) {
	manager, _, _ := newTestManager()
	manager.SampleTracker("user1")
	st := manager.sampleTrackers.trackerByName("user1", costattributionmodel.DefaultTrackerName)
	assertHasLabels(t, st, costattributionmodel.Labels{{Input: "team", Output: "my_team"}})
}

func TestSampleTracker_IncrementReceviedSamples(t *testing.T) {
	manager, _, costAttributionReg := newTestManager()
	st := manager.SampleTracker("user4")
	t.Run("One Single Series in Request", func(t *testing.T) {
		st.IncrementReceivedSamples(createRequest([]series{{LabelValues: []string{"platform", "foo", "service", "dodo"}, SamplesCount: 3}}), time.Unix(10, 0))

		expectedMetrics := `
	# HELP cortex_distributor_received_attributed_samples_total The total number of samples that were received per attribution.
	# TYPE cortex_distributor_received_attributed_samples_total counter
	cortex_distributor_received_attributed_samples_total{my_platform="foo",tenant="user4",tracker="cost-attribution"} 3
	`
		assert.NoError(t, testutil.GatherAndCompare(costAttributionReg, strings.NewReader(expectedMetrics), "cortex_distributor_received_attributed_samples_total"))
	})
	t.Run("Multiple Different Series in Request", func(t *testing.T) {
		st.IncrementReceivedSamples(createRequest([]series{
			{LabelValues: []string{"platform", "foo", "service", "dodo"}, SamplesCount: 3},
			{LabelValues: []string{"platform", "bar", "service", "yoyo"}, SamplesCount: 5},
		}), time.Unix(20, 0))

		expectedMetrics := `
	# HELP cortex_distributor_received_attributed_samples_total The total number of samples that were received per attribution.
	# TYPE cortex_distributor_received_attributed_samples_total counter
	cortex_distributor_received_attributed_samples_total{my_platform="foo",tenant="user4",tracker="cost-attribution"} 6
	cortex_distributor_received_attributed_samples_total{my_platform="bar",tenant="user4",tracker="cost-attribution"} 5
	`
		assert.NoError(t, testutil.GatherAndCompare(costAttributionReg, strings.NewReader(expectedMetrics), "cortex_distributor_received_attributed_samples_total"))
	})

	t.Run("Multiple Series in Request with Same Labels", func(t *testing.T) {
		st.IncrementReceivedSamples(createRequest([]series{
			{LabelValues: []string{"platform", "foo", "service", "dodo"}, SamplesCount: 3},
			{LabelValues: []string{"platform", "foo", "service", "yoyo"}, SamplesCount: 5},
		}), time.Unix(30, 0))

		expectedMetrics := `
	# HELP cortex_distributor_received_attributed_samples_total The total number of samples that were received per attribution.
	# TYPE cortex_distributor_received_attributed_samples_total counter
	cortex_distributor_received_attributed_samples_total{my_platform="foo",tenant="user4",tracker="cost-attribution"} 14
	cortex_distributor_received_attributed_samples_total{my_platform="bar",tenant="user4",tracker="cost-attribution"} 5
	`
		assert.NoError(t, testutil.GatherAndCompare(costAttributionReg, strings.NewReader(expectedMetrics), "cortex_distributor_received_attributed_samples_total"))
	})
}

func TestSampleTracker_IncrementDiscardedSamples(t *testing.T) {
	manager, _, _ := newTestManager()
	cst := manager.SampleTracker("user3")
	st := manager.sampleTrackers.trackerByName("user3", costattributionmodel.DefaultTrackerName)
	lbls1 := []mimirpb.LabelAdapter{{Name: "department", Value: "foo"}, {Name: "service", Value: "bar"}}
	lbls2 := []mimirpb.LabelAdapter{{Name: "department", Value: "bar"}, {Name: "service", Value: "baz"}}
	lbls3 := []mimirpb.LabelAdapter{{Name: "department", Value: "baz"}, {Name: "service", Value: "foo"}}

	cst.IncrementDiscardedSamples(lbls1, 1, "", time.Unix(1, 0))
	assert.True(t, st.overflowSince.IsZero(), "First observation, should not overflow")
	assert.Equal(t, 1, len(st.observed))

	cst.IncrementDiscardedSamples(lbls2, 1, "", time.Unix(2, 0))
	assert.True(t, st.overflowSince.IsZero(), "Second observation, should not overflow")
	assert.Equal(t, 2, len(st.observed))

	cst.IncrementDiscardedSamples(lbls3, 1, "", time.Unix(3, 0))
	assert.Equal(t, time.Unix(3, 0), st.overflowSince, "Third observation, should overflow")
	assert.Equal(t, 2, len(st.observed))

	cst.IncrementDiscardedSamples(lbls3, 1, "", time.Unix(4, 0))
	assert.Equal(t, time.Unix(3, 0), st.overflowSince, "Fourth observation, should stay overflow")
	assert.Equal(t, 2, len(st.observed))
}

func TestSampleTracker_inactiveObservations(t *testing.T) {
	manager, _, _ := newTestManager()
	cst := manager.SampleTracker("user1")
	st := manager.sampleTrackers.trackerByName("user1", costattributionmodel.DefaultTrackerName)

	observations := [][]mimirpb.LabelAdapter{
		{{Name: "team", Value: "foo"}},
		{{Name: "team", Value: "bar"}},
		{{Name: "team", Value: "baz"}},
	}

	cst.IncrementDiscardedSamples(observations[0], 1, "invalid-metrics-name", time.Unix(1, 0))
	cst.IncrementDiscardedSamples(observations[1], 2, "out-of-window-sample", time.Unix(12, 0))
	cst.IncrementDiscardedSamples(observations[2], 3, "invalid-metrics-name", time.Unix(20, 0))

	require.Len(t, st.observed, 3)

	st.purge(time.Unix(0, 0), time.Unix(0, 0))
	require.Len(t, st.observed, 3)

	st.purge(time.Unix(10, 0), time.Unix(10, 0))
	assert.Len(t, st.observed, 2)

	st.purge(time.Unix(15, 0), time.Unix(15, 0))
	assert.Len(t, st.observed, 1)

	st.purge(time.Unix(25, 0), time.Unix(25, 0))
	assert.Len(t, st.observed, 0)
}

func TestSampleTracker_extendsOverflow(t *testing.T) {
	manager, _, _ := newTestManager()
	manager.SampleTracker("user7") // ensure tracker exists; user7 has MaxCardinality 2 and a 20m cooldown.
	st := getSampleTracker(manager, "user7")
	require.NotNil(t, st)
	require.Equal(t, 2, st.maxCardinality)

	// Simulate an overflowed tracker that still has maxCardinality observations whose
	// lastUpdate is more recent than the purge deadline (so they don't expire).
	// This is the only way to reach the extend branch: in the manager flow observation
	// timestamps are frozen during overflow, so they always expire before we get here.
	st.overflowSince = time.Unix(0, 0)
	for _, team := range []string{"foo", "bar"} {
		o := &observation{}
		o.lastUpdate.Store(5000)
		st.observed[team] = o
	}
	require.Len(t, st.observed, 2)

	// Cooldown (1200s) has elapsed relative to the deadline, but the observations are
	// newer than the deadline, so cardinality stays at the limit -> extend the overflow.
	st.purge(time.Unix(5000, 0), time.Unix(2000, 0))

	require.Equal(t, time.Unix(5000, 0), st.overflowSince, "overflow should be extended to now")
	_, overflown := st.cardinality()
	require.True(t, overflown, "should still be overflown")
	require.Len(t, st.observed, 2, "observations newer than the deadline should be retained")

	// Advance time so the stale observations expire and the cooldown elapses again -> recover.
	st.purge(time.Unix(6300, 0), time.Unix(6300, 0))
	require.True(t, st.overflowSince.IsZero(), "should have recovered from overflow")
	require.Empty(t, st.observed)
}

func TestSampleTracker_Concurrency(t *testing.T) {
	m, _, costAttributionReg := newTestManager()
	cst := m.SampleTracker("user1")
	st := getSampleTracker(m, "user1")

	record := func(i int) {
		now := time.Unix(int64(i), 0)
		req := createRequest([]series{{LabelValues: []string{"team", fmt.Sprint(i)}, SamplesCount: 1}})
		cst.IncrementReceivedSamples(req, now)
		cst.IncrementDiscardedSamples(req.Timeseries[0].Labels, 1, "sample-out-of-order", now)
	}

	// Fill the tracker first so both increments for every new team go to overflow.
	for i := range st.maxCardinality {
		record(i)
	}
	var wg sync.WaitGroup
	for i := st.maxCardinality; i < 100; i++ {
		wg.Go(func() { record(i) })
	}
	wg.Wait()

	assert.Len(t, st.observed, st.maxCardinality)
	assert.False(t, st.overflowSince.IsZero())

	expectedMetrics := `
	# HELP cortex_discarded_attributed_samples_total The total number of samples that were discarded per attribution.
	# TYPE cortex_discarded_attributed_samples_total counter
	cortex_discarded_attributed_samples_total{my_team="__overflow__",reason="__overflow__",tenant="user1",tracker="cost-attribution"} 95
	# HELP cortex_distributor_received_attributed_samples_total The total number of samples that were received per attribution.
	# TYPE cortex_distributor_received_attributed_samples_total counter
	cortex_distributor_received_attributed_samples_total{my_team="__overflow__",tenant="user1",tracker="cost-attribution"} 95
`
	assert.NoError(t, testutil.GatherAndCompare(costAttributionReg, strings.NewReader(expectedMetrics), "cortex_distributor_received_attributed_samples_total", "cortex_discarded_attributed_samples_total"))
}

func TestSampleTracker_CollectDuringOverflowRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _, _ := newTestManager()
		st := m.SampleTracker("user7")
		now := time.Now()
		for _, team := range []string{"a", "b", "c"} {
			req := createRequest([]series{{LabelValues: []string{"team", team}, SamplesCount: 3}})
			st.IncrementReceivedSamples(req, now)
			st.IncrementDiscardedSamples(req.Timeseries[0].Labels, 2, "sample-out-of-order", now)
		}

		// Let the scrape block on its first send, then recover from overflow.
		out := make(chan prometheus.Metric)
		go func() {
			m.collectCostAttribution(out)
			close(out)
		}()
		synctest.Wait()
		m.purgeInactiveAttributionsUntil(now.Add(testAttributionCooldown + time.Minute))

		var counts []float64
		for metric := range out {
			var sample dto.Metric
			require.NoError(t, metric.Write(&sample))
			counts = append(counts, sample.GetCounter().GetValue())
		}
		require.Nil(t, getSampleTracker(m, "user7"))
		require.ElementsMatch(t, []float64{3, 2}, counts)
	})
}

func BenchmarkSampleTracker_IncrementReceivedSamples(b *testing.B) {
	const seriesPerRequest = 1000

	// groups controls how many distinct cost-attribution keys the request maps to.
	// In production a single WriteRequest usually maps to one or few groups, but we
	// also measure the worst case where every series is its own group.
	for _, groups := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("groups=%d", groups), func(b *testing.B) {
			st, err := newSampleTracker("tenant-1", costattributionmodel.DefaultTrackerName,
				costattributionmodel.Labels{{Input: "platform", Output: "platform"}},
				false, seriesPerRequest, time.Minute, log.NewNopLogger())
			require.NoError(b, err)

			data := make([]series, seriesPerRequest)
			for i := range data {
				data[i] = series{
					LabelValues:  []string{"platform", fmt.Sprintf("platform-%d", i%groups), "pod", fmt.Sprintf("pod-%d", i)},
					SamplesCount: 1,
				}
			}
			req := createRequest(data)
			now := time.Unix(0, 0)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				st.IncrementReceivedSamples(req, now)
			}
		})
	}
}
