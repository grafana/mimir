// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"net/http"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/ingester/activeseries"
	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	mimir_storage "github.com/grafana/mimir/pkg/storage"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	util_log "github.com/grafana/mimir/pkg/util/log"
	"github.com/grafana/mimir/pkg/util/validation"
	"github.com/grafana/mimir/pkg/util/workerpool"
)

// The Kafka reader needs the factory before any tenant opens.
func (i *Ingester) initEngine(registerer prometheus.Registerer) {
	if i.cfg.BlocksStorageConfig.TSDB.Engine == mimir_tsdb.EngineMimirEngine {
		i.initMimirEngine()
	} else {
		i.engineFactory = prometheusEngineFactory{shipperMetrics: newShipperMetrics(registerer)}
	}
}

// Engines that rewind Kafka offsets must recover all tenants before starting the reader.
type checkpointReplay interface {
	prepareReplay(*Ingester) error
	abandonUnreplayedHeads(*Ingester)
	newReplayService(*Ingester) (service services.Service, afterReplay func(context.Context) error)
}

type tenantEngineFactory interface {
	// SupportsDirectIngest lets the Kafka reader select record delivery before opening tenant databases.
	SupportsDirectIngest() bool
	open(tenantEngineOpenOptions) (tenantEngine, error)
}

type tenantEngineOpenOptions struct {
	computeWorkerPool *workerpool.Pool
	costTracker       *costattribution.ActiveSeriesTracker
	userDB            *userTSDB
	dir               string
	logger            log.Logger
	registry          prometheus.Registerer
	tsdb              *tsdb.Options
	bucket            objstore.Bucket
	limits            *validation.Overrides
	newTenant         bool
}

type tenantEngine interface {
	activeSeriesTracking
	engineQueries
	Head() engineHead

	// NewestDataTime returns the latest head or persisted-data time in milliseconds,
	// or math.MinInt64 if the engine has no data.
	NewestDataTime() int64

	Querier(mint, maxt int64) (storage.Querier, error)
	// ChunkQuerier may return overlapping chunks in any order when unordered is true.
	ChunkQuerier(mint, maxt int64, unordered bool) (storage.ChunkQuerier, error)
	ExemplarQuerier(ctx context.Context) (storage.ExemplarQuerier, error)

	// Ingest commits valid samples and exemplars, reporting soft errors through ctx.
	// A hard append error rolls back the batch.
	Ingest(ctx *ingestContext, timeseries []mimirpb.PreallocTimeseries) error

	// Configure applies tenant settings while the ingester is running.
	Configure(engineSettings) error

	// Compact lets the engine apply its normal compaction criteria.
	Compact(ctx context.Context) error

	// Close releases the store's resources while preserving its on-disk data for reopening.
	Close() error

	// Flush moves in-order samples through upTo (inclusive, in milliseconds) and all
	// out-of-order samples out of memory, along with series that have nothing newer.
	Flush(ctx context.Context, upTo int64) error

	// Evict persists selected series before removing them from the head.
	Evict(ctx context.Context, refs []storage.SeriesRef) error

	BlockShippingEnabled() bool
	// The caller must prevent idle close while ShipBlocks uses the local data.
	ShipBlocks(ctx context.Context)
	// OldestUnshippedBlockTime returns the oldest pending block's creation time in milliseconds,
	// or zero when shipping is disabled or has no pending blocks.
	OldestUnshippedBlockTime() uint64

	RenderDiagnosticsPage(w http.ResponseWriter, req *http.Request, tenant string, labelChurnEnabled bool)

	// ReadRecord returns a record only if the engine can ingest it whole. For malformed or
	// unsupported records, return nil so the standard decoder can distinguish the two.
	// Only inspect the record bytes because the caller hasn't acquired the tenant's append lock.
	ReadRecord(content []byte, version int) directIngestRecord
}

// directIngestRecord may borrow the Kafka buffer until Release, subject to pushRequest's
// ownership rules. Its ingest runs under the same append lock as tenantEngine.Ingest
// and reports write results through the same context.
type directIngestRecord interface {
	pushRequest
	Release()
}

// ingestContext must not be retained after Ingest returns because its bookkeeping belongs to the request.
type ingestContext struct {
	context.Context

	i                  *Ingester
	userID             string
	startAppend        time.Time
	stats              *pushStats
	errProcessor       *mimir_storage.SoftAppendErrorProcessor
	updateFirstPartial func(sampler *util_log.Sampler, errFn softErrorFunction)
	isOTLP             bool
}

type engineSettings struct {
	// OutOfOrderTimeWindow is in milliseconds.
	OutOfOrderTimeWindow int64
	MaxExemplars         int64
	FloatChunkEncoding   string
}

// timeBounds are the times of the samples in the head, in milliseconds.
type timeBounds struct {
	MinTime, MaxTime       int64
	MinOOOTime, MaxOOOTime int64
}

// engineHead is the in-memory part of a tenantEngine, which the ingester reads for series counts, time bounds,
// and the head index.
type engineHead interface {
	NumSeries() uint64
	TimeBounds() timeBounds
	// MinInOrderAppendTime returns the minimum timestamp for in-order appends,
	// in milliseconds, when known. Older out-of-order samples may still be accepted.
	MinInOrderAppendTime() (int64, bool)

	Index() (tsdb.IndexReader, error)
	// Ownership counts series in the token ranges and calls onNonOwned once for each remaining ref.
	// The callback runs synchronously without engine locks held.
	Ownership(owned ring.TokenRanges, onNonOwned func(storage.SeriesRef)) int
	// ShardSeries returns the series in shard shardIndex of shardCount, by ref.
	ShardSeries(shardIndex, shardCount uint64) index.Postings
	// LabelValuesBytes returns the bytes of the distinct values of each label name.
	LabelValuesBytes() map[string]uint64

	// Sync makes what was appended so far durable, before the ingester commits its Kafka offset.
	Sync() error
}

// mustIndex returns the head's index, for callers that can't continue without it.
func mustIndex(head engineHead) tsdb.IndexReader {
	idx, err := head.Index()
	if err != nil {
		panic(err)
	}
	return idx
}

// activeCounts are the active series, in all and by custom tracker, in the order of the trackers.
type activeCounts struct {
	Total, OTLP, NativeHistograms, NativeHistogramBuckets int
	Trackers                                              []trackerCounts
}

type trackerCounts struct {
	Total, NativeHistograms, NativeHistogramBuckets int
}

// activeSeriesCounts and purgeAndCountActiveSeries expire idle series. Totals and refs must
// keep the last purge boundary so reads agree between metrics updates.
type activeSeriesTracking interface {
	purgeAndCountActiveSeries(now time.Time) int
	activeSeriesCounts(now time.Time) activeCounts
	activeSeriesTotal(now time.Time) int
	activeRefs(now time.Time) activeseries.ActiveRefs

	// Return the previous names on matcher changes so stale metrics can be removed after refresh.
	reloadActiveSeriesConfig(cfg asmodel.CustomTrackersConfig, cost *costattribution.ActiveSeriesTracker) []string
	activeSeriesMatcherNames() []string
	activeSeriesAttributionFailures() float64
	deactivateAllSeries()
	deactivateNonOwnedSeries(owned ring.TokenRanges, nonOwned map[storage.SeriesRef]struct{}) int
}

// Engines own the lifetime of their readers until the last response is sent.
type engineQueries interface {
	queryStream(hints *storage.SelectHints, matchers []*labels.Matcher, unordered bool, batchSize uint64, stream client.Ingester_QueryStreamServer) (streamStats, error)
	queryActiveSeries(ctx context.Context, matchers []*labels.Matcher, histograms bool, stream client.Ingester_ActiveSeriesServer) error
	queryLabelNamesAndValues(matchers []*labels.Matcher, activeOnly bool, stream client.Ingester_LabelNamesAndValuesServer) error
	queryLabelValuesCardinality(names []string, matchers []*labels.Matcher, activeOnly bool, srv client.Ingester_LabelValuesCardinalityServer) error
}

type streamStats struct {
	Series, Samples, Chunks, Batches int
}
