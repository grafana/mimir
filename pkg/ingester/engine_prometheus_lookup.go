// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/ingester/ingester.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package ingester

import (
	"context"
	"fmt"
	"math"
	"math/rand" // Only samples queries for comparison. -- nosemgrep: math-random-used
	"strconv"
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/grafana/mimir/pkg/ingester/lookupplan"
)

func (f *prometheusEngineFactory) configureIndexLookup(engine *prometheusEngine, opts tenantEngineOpenOptions) {
	cfg := &opts.userDB.cfg.BlocksStorageConfig.TSDB
	opts.tsdb.SharedPostingsForMatchersCache = cfg.SharedPostingsForMatchersCache
	opts.tsdb.PostingsForMatchersCacheKeyFunc = tenant.TenantID
	opts.tsdb.HeadPostingsForMatchersCacheFactory = f.headPostingsForMatchersCacheFactory
	opts.tsdb.BlockPostingsForMatchersCacheFactory = f.blockPostingsForMatchersCacheFactory
	opts.tsdb.PostingsClonerFactory = lookupplan.ActualSelectedPostingsClonerFactory{}
	planMetrics := f.lookupPlanMetrics.ForUser(engine.userID)
	if cfg.IndexLookupPlanning.Enabled {
		factory := lookupplan.NewPlannerFactory(planMetrics, engine.logger, lookupplan.NewStatisticsGenerator(engine.logger), cfg.IndexLookupPlanning.CostConfig)
		engine.plannerProvider = newPlannerProvider(factory)
		opts.tsdb.IndexLookupPlannerFunc = engine.plannerProvider.getPlanner
	} else {
		// A nil hook would enable the Prometheus default planner.
		opts.tsdb.IndexLookupPlannerFunc = func(tsdb.BlockMeta, tsdb.IndexReader) index.LookupPlanner { return lookupplan.NoopPlanner{} }
	}
	blockGeneration := blockGenerationCalculator(opts.userDB, opts.tsdb.MinBlockDuration)
	opts.tsdb.BlockChunkQuerierFunc = func(b tsdb.BlockReader, mint, maxt int64) (storage.ChunkQuerier, error) {
		f.metrics.queriedBlocks.WithLabelValues(blockGeneration(b)).Inc()
		querier, err := tsdb.NewBlockChunkQuerier(b, mint, maxt)
		if err != nil {
			return nil, err
		}
		meta := b.Meta()
		tracked := newStatsTrackingChunkQuerier(meta.ULID, querier, f.metrics, planMetrics)
		if rand.Float64() > cfg.IndexLookupPlanning.ComparisonPortion {
			return tracked, nil
		}
		return newMirroredChunkQuerierWithMeta(engine.userID, f.metrics.indexLookupComparisonOutcomes, mint, maxt, meta, engine.logger, tracked), nil
	}
}

func (e *prometheusEngine) generateHeadStatistics() error {
	head := e.db.Head()
	indexReader, err := head.Index()
	if err != nil {
		return fmt.Errorf("failed to open TSDB head index reader: %w", err)
	}
	defer indexReader.Close()

	meta := head.Meta()
	e.plannerProvider.generateAndStorePlanner(meta, indexReader)
	e.headSeriesAtLastStatsCollection = meta.Stats.NumSeries
	return nil
}

// statisticsServiceRunning generates head statistics for all user TSDBs every collection frequency, and for user TSDBs
// whose head series count changed enough every change check frequency. It is the only goroutine that generates
// statistics for a published TSDB.
func (i *Ingester) statisticsServiceRunning(ctx context.Context) error {
	cfg := i.cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning

	collectionTicker := time.NewTicker(cfg.StatisticsCollectionFrequency)
	defer collectionTicker.Stop()

	var changeCheck <-chan time.Time
	if cfg.StatisticsChangeCheckFrequency > 0 {
		changeCheckTicker := time.NewTicker(cfg.StatisticsChangeCheckFrequency)
		defer changeCheckTicker.Stop()
		changeCheck = changeCheckTicker.C
	}

	for {
		select {
		case <-collectionTicker.C:
			i.refreshHeadStatisticsForAllUsers(ctx, false)
		case <-changeCheck:
			i.refreshHeadStatisticsForAllUsers(ctx, true)
		case <-ctx.Done():
			return nil
		}
	}
}

// refreshHeadStatisticsForAllUsers generates head statistics for each user TSDB. With onlyChanged, it skips user TSDBs
// whose head series count did not grow enough since the last generation.
func (i *Ingester) refreshHeadStatisticsForAllUsers(ctx context.Context, onlyChanged bool) {
	cfg := i.cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning

	for _, userID := range i.getTSDBUsers() {
		if ctx.Err() != nil {
			return
		}

		userDB := i.getTSDB(userID)
		if userDB == nil {
			// A race with a user TSDB being removed, just skip it.
			continue
		}

		engine, ok := userDB.engine().(*prometheusEngine)
		if !ok {
			continue
		}
		previousSeries := engine.headSeriesAtLastStatsCollection
		var currentSeries uint64
		if onlyChanged {
			currentSeries = engine.db.Head().NumSeries()
			if !shouldRefreshHeadStatistics(currentSeries, previousSeries, cfg.MinSeriesPerBlockForQueryPlanning, cfg.StatisticsChangeMinSeries, cfg.StatisticsChangeRatio) {
				continue
			}
		}
		if err := engine.generateHeadStatistics(); err != nil {
			level.Warn(i.logger).Log("msg", "failed to generate head statistics; previous statistics will be used for queries if they have been computed since startup", "user", userID, "err", err)
		} else if onlyChanged {
			i.metrics.headStatisticsChangeRefreshes.Inc()
			level.Debug(i.logger).Log("msg", "head series count grew, regenerated head statistics", "user", userID, "previous_series", previousSeries, "current_series", currentSeries)
		}
	}
}

// shouldRefreshHeadStatistics returns whether the head series count is at least minSeriesForPlanning and grew since the
// last statistics collection by at least minSeriesChange and by at least ratio.
func shouldRefreshHeadStatistics(currentSeries, previousSeries, minSeriesForPlanning, minSeriesChange uint64, ratio float64) bool {
	if currentSeries < minSeriesForPlanning || currentSeries <= previousSeries {
		return false
	}
	growth := currentSeries - previousSeries
	if growth < minSeriesChange {
		return false
	}
	// If the previous count is 0, the division gives +Inf, so growth from an empty head passes the ratio if the checks
	// above pass.
	return float64(growth)/float64(previousSeries) >= ratio
}

// returns a function that computes the generation label for a block relative to the TSDB head.
// Generation 0 is the head block; persisted blocks get generation 1, 2, etc counting back in block-range units
// from the head's MinTime.
func blockGenerationCalculator(db *userTSDB, blockRange int64) func(b tsdb.BlockReader) string {
	return func(b tsdb.BlockReader) string {
		if _, ok := b.(*tsdb.RangeHead); ok {
			return "0" // Special case: querying head block
		}
		headMinTime := db.Head().TimeBounds().MinTime
		if headMinTime == math.MaxInt64 {
			return "unknown" // Edge case: head is empty, and the query touches block generation >=1
		}
		gen := max(1, (headMinTime-b.Meta().MinTime)/blockRange)
		if gen > 100 {
			return "100+" // Bound generation's cardinality. A tenant with very large OOO window can query a very old block, but we don't need to be precise.
		}
		return strconv.FormatInt(gen, 10)
	}
}
