// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestConfig_QueryRouters(t *testing.T) {
	const userID = "user-1"
	cfg := Config{Enabled: true, Read: ReadConfig{NumCompartments: 4}}
	epochRouters := NewEpochRouters(Epochs{{Type: EpochTypeStatic, ReadCompartments: 2}})

	t.Run("without compartment epochs the routers use read.num-compartments", func(t *testing.T) {
		assert.Equal(t, []int{0, 1, 2, 3}, cfg.QueryRouters()().CompartmentsForMatchers(userID, 0, 0, nil))

		cfg := cfg
		cfg.EpochRoutersFn = func() *EpochRouters { return nil }
		assert.Equal(t, []int{0, 1, 2, 3}, cfg.QueryRouters()().CompartmentsForMatchers(userID, 0, 0, nil))
	})

	t.Run("with compartment epochs the routers are the routers of the compartment epochs", func(t *testing.T) {
		cfg := cfg
		cfg.EpochRoutersFn = func() *EpochRouters { return epochRouters }
		require.Same(t, epochRouters, cfg.QueryRouters()())
	})
}
