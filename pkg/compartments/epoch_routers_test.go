// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func TestEpochRouters_CompartmentsForMatchers(t *testing.T) {
	const userID = "user-1"
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	staticStart := migrationStart.Add(time.Hour)
	migration := Epoch{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 50}
	routers := NewEpochRouters(Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 2},
		migration,
		{Start: staticStart, Type: EpochTypeStatic, ReadCompartments: 4},
	})
	before, during, after := NewRouter(2), NewEpochRouter(migration), NewRouter(4)

	beforeMigration := migrationStart.Add(-time.Minute).UnixMilli()
	duringMigration := migrationStart.Add(time.Minute).UnixMilli()
	afterMigration := staticStart.Add(time.Minute).UnixMilli()

	union := func(userID string, matchers []*labels.Matcher, routers ...*Router) []int {
		var compartments []int
		for _, r := range routers {
			for _, c := range r.CompartmentsForMatchers(userID, matchers) {
				compartments = appendUnique(compartments, c)
			}
		}
		return compartments
	}

	for i := 0; i < 100; i++ {
		matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "metric_"+strconv.Itoa(i))}

		assert.Equal(t, before.CompartmentsForMatchers(userID, matchers), routers.CompartmentsForMatchers(userID, beforeMigration-time.Hour.Milliseconds(), beforeMigration, matchers))
		assert.Equal(t, during.CompartmentsForMatchers(userID, matchers), routers.CompartmentsForMatchers(userID, duringMigration, duringMigration, matchers))
		assert.Equal(t, after.CompartmentsForMatchers(userID, matchers), routers.CompartmentsForMatchers(userID, afterMigration, afterMigration+time.Hour.Milliseconds(), matchers))
		assert.ElementsMatch(t, union(userID, matchers, before, during), routers.CompartmentsForMatchers(userID, beforeMigration, duringMigration, matchers))
		assert.ElementsMatch(t, union(userID, matchers, before, during, after), routers.CompartmentsForMatchers(userID, beforeMigration, afterMigration, matchers))
	}

	t.Run("a compartment epoch starts at its start time", func(t *testing.T) {
		assert.Equal(t, []int{0, 1}, routers.CompartmentsForMatchers(userID, beforeMigration, migrationStart.UnixMilli()-1, nil))
		assert.Equal(t, []int{0, 1, 2, 3}, routers.CompartmentsForMatchers(userID, beforeMigration, migrationStart.UnixMilli(), nil))
	})

	t.Run("a query without a metric name reads all the read compartments of its compartment epochs", func(t *testing.T) {
		assert.Equal(t, []int{0, 1}, routers.CompartmentsForMatchers(userID, 0, beforeMigration, nil))
		assert.Equal(t, []int{0, 1, 2, 3}, routers.CompartmentsForMatchers(userID, 0, afterMigration, nil))
	})

	t.Run("a time range that ends before it starts uses the compartment epoch of its end", func(t *testing.T) {
		assert.Equal(t, []int{0, 1}, routers.CompartmentsForMatchers(userID, afterMigration, beforeMigration, nil))
	})
}

func TestEpochRouters_RouterAt(t *testing.T) {
	const userID = "user-1"
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	staticStart := migrationStart.Add(time.Hour)
	migration := Epoch{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 50}
	routers := NewEpochRouters(Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 2},
		migration,
		{Start: staticStart, Type: EpochTypeStatic, ReadCompartments: 4},
	})

	beforeMigration := migrationStart.Add(-time.Minute).UnixMilli()
	duringMigration := migrationStart.Add(time.Minute).UnixMilli()
	afterMigration := staticStart.Add(time.Minute).UnixMilli()

	t.Run("the router of a compartment epoch routes like a router of that compartment epoch", func(t *testing.T) {
		for _, tc := range []struct {
			timestamp int64
			expected  *Router
		}{
			{timestamp: beforeMigration, expected: NewRouter(2)},
			{timestamp: duringMigration, expected: NewEpochRouter(migration)},
			{timestamp: afterMigration, expected: NewRouter(4)},
		} {
			router := routers.RouterAt(tc.timestamp)
			for i := 0; i < 100; i++ {
				metricName := "metric_" + strconv.Itoa(i)
				assert.Equal(t, tc.expected.CompartmentForMetric(userID, metricName), router.CompartmentForMetric(userID, metricName))
				for j := 0; j < 10; j++ {
					series := mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, metricName, "series", strconv.Itoa(j)))
					assert.Equal(t, tc.expected.CompartmentForSeries(userID, metricName, series), router.CompartmentForSeries(userID, metricName, series))
				}
			}
		}
	})

	t.Run("all the timestamps of a compartment epoch get the same router", func(t *testing.T) {
		for _, timestampsOfEpoch := range [][]int64{
			{math.MinInt64, beforeMigration, migrationStart.UnixMilli() - 1},
			{migrationStart.UnixMilli(), duringMigration, staticStart.UnixMilli() - 1},
			{staticStart.UnixMilli(), afterMigration, math.MaxInt64},
		} {
			for _, timestamp := range timestampsOfEpoch {
				assert.Same(t, routers.RouterAt(timestampsOfEpoch[1]), routers.RouterAt(timestamp))
			}
		}
	})

	t.Run("a compartment epoch starts at its start time", func(t *testing.T) {
		assert.NotSame(t, routers.RouterAt(migrationStart.UnixMilli()-1), routers.RouterAt(migrationStart.UnixMilli()))
		assert.NotSame(t, routers.RouterAt(staticStart.UnixMilli()-1), routers.RouterAt(staticStart.UnixMilli()))
	})
}

func TestEpochRouters_CompartmentsForSeries(t *testing.T) {
	const userID = "user-1"
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	epochs := Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 1},
		{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 1, ToReadCompartments: 2, MigratedPercent: 30},
		{Start: migrationStart.Add(time.Hour), Type: EpochTypeStatic, ReadCompartments: 2},
		{Start: migrationStart.Add(2 * time.Hour), Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 70},
		{Start: migrationStart.Add(3 * time.Hour), Type: EpochTypeMigration, FromReadCompartments: 4, ToReadCompartments: 5},
		{Start: migrationStart.Add(4 * time.Hour), Type: EpochTypeMigration, FromReadCompartments: 5, ToReadCompartments: 6, MigratedPercent: 100},
	}
	require.NoError(t, epochs.Validate(6))
	routers := NewEpochRouters(epochs)

	for i := range 100 {
		metricName := "metric_" + strconv.Itoa(i)
		for j := range 10 {
			series := mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, metricName, "series", strconv.Itoa(j)))

			var expected []int
			for epoch := range epochs {
				timestamp := migrationStart.Add(time.Duration(epoch-1) * time.Hour).UnixMilli()
				require.Equal(t, epoch, routers.EpochAt(timestamp))
				expected = append(expected, routers.RouterAt(timestamp).CompartmentForSeries(userID, metricName, series))
			}

			for first := range epochs {
				for last := first; last < len(epochs); last++ {
					assert.Equal(t, expected[first:last+1], routers.CompartmentsForSeries(nil, first, last, userID, metricName, series))
				}
			}
			assert.Equal(t, append([]int{7}, expected...), routers.CompartmentsForSeries([]int{7}, 0, len(epochs)-1, userID, metricName, series))
		}
	}
}

func TestEpochRouters_EpochTimeRangeAt(t *testing.T) {
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	staticStart := migrationStart.Add(time.Hour)
	routers := NewEpochRouters(Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 2},
		{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 50},
		{Start: staticStart, Type: EpochTypeStatic, ReadCompartments: 4},
	})

	for _, epoch := range []struct{ minT, maxT int64 }{
		{minT: math.MinInt64, maxT: migrationStart.UnixMilli() - 1},
		{minT: migrationStart.UnixMilli(), maxT: staticStart.UnixMilli() - 1},
		{minT: staticStart.UnixMilli(), maxT: math.MaxInt64},
	} {
		for _, timestamp := range []int64{epoch.minT, epoch.minT + 1, epoch.maxT - 1, epoch.maxT} {
			minT, maxT := routers.EpochTimeRangeAt(timestamp)
			assert.Equal(t, epoch.minT, minT, "timestamp %d", timestamp)
			assert.Equal(t, epoch.maxT, maxT, "timestamp %d", timestamp)
		}
	}

	t.Run("one compartment epoch has all the timestamps", func(t *testing.T) {
		minT, maxT := NewEpochRouters(Epochs{{Type: EpochTypeStatic, ReadCompartments: 2}}).EpochTimeRangeAt(0)
		assert.Equal(t, int64(math.MinInt64), minT)
		assert.Equal(t, int64(math.MaxInt64), maxT)
	})
}

func TestEpochRouters_NumEpochs(t *testing.T) {
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)

	assert.Equal(t, 1, NewEpochRouters(Epochs{{Type: EpochTypeStatic, ReadCompartments: 2}}).NumEpochs())
	assert.Equal(t, 3, NewEpochRouters(Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 2},
		{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 50},
		{Start: migrationStart.Add(time.Hour), Type: EpochTypeStatic, ReadCompartments: 4},
	}).NumEpochs())
}

func TestEpochRouters_MaxNumCompartments(t *testing.T) {
	migrationStart := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	epochs := Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 2},
		{Start: migrationStart, Type: EpochTypeMigration, FromReadCompartments: 2, ToReadCompartments: 4, MigratedPercent: 50},
		{Start: migrationStart.Add(time.Hour), Type: EpochTypeStatic, ReadCompartments: 4},
	}

	assert.Equal(t, 2, NewEpochRouters(epochs[:1]).MaxNumCompartments())
	assert.Equal(t, 4, NewEpochRouters(epochs[:2]).MaxNumCompartments())
	assert.Equal(t, 4, NewEpochRouters(epochs).MaxNumCompartments())
}

func TestConfig_Routers(t *testing.T) {
	const userID = "user-1"
	cfg := Config{Enabled: true, Read: ReadConfig{NumCompartments: 4}}
	epochRouters := NewEpochRouters(Epochs{{Type: EpochTypeStatic, ReadCompartments: 2}})

	t.Run("without compartment epochs the routers use read.num-compartments", func(t *testing.T) {
		assert.Equal(t, []int{0, 1, 2, 3}, cfg.Routers()().CompartmentsForMatchers(userID, 0, 0, nil))

		cfg := cfg
		cfg.EpochRoutersFn = func() *EpochRouters { return nil }
		assert.Equal(t, []int{0, 1, 2, 3}, cfg.Routers()().CompartmentsForMatchers(userID, 0, 0, nil))
	})

	t.Run("with compartment epochs the routers are the routers of the compartment epochs", func(t *testing.T) {
		cfg := cfg
		cfg.EpochRoutersFn = func() *EpochRouters { return epochRouters }
		require.Same(t, epochRouters, cfg.Routers()())
	})
}
