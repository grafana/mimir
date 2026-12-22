// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/tenant"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/grafana/mimir/pkg/ingester/activeseries"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

const activeSeriesMaxSizeBytes = 1 * 1024 * 1024

// ActiveSeries implements the ActiveSeries RPC. It returns a stream of active
// series that match the given matchers.
func (i *Ingester) ActiveSeries(request *client.ActiveSeriesRequest, stream client.Ingester_ActiveSeriesServer) (err error) {
	defer func() { err = i.mapReadErrorToErrorWithStatus(err) }()

	spanlog, ctx := spanlogger.New(stream.Context(), i.logger, tracer, "Ingester.ActiveSeries")
	defer spanlog.Finish()

	userID, err := tenant.TenantID(ctx)
	if err != nil {
		return err
	}

	matchers, err := client.FromLabelMatchers(request.GetMatchers())
	if err != nil {
		return fmt.Errorf("error parsing label matchers: %w", err)
	}

	// Enforce read consistency before getting TSDB (covers the case the tenant's data has not been ingested
	// in this ingester yet, but there's some to ingest in the backlog).
	if err := i.enforceReadConsistency(ctx, userID); err != nil {
		return err
	}

	db := i.getTSDB(userID)
	if db == nil {
		level.Debug(i.logger).Log("msg", "no TSDB for user", "userID", userID)
		return nil
	}

	return db.engine().queryActiveSeries(ctx, matchers, request.GetType() == client.NATIVE_HISTOGRAM_SERIES, stream)
}

func queryActiveSeriesFromIndex(ctx context.Context, e tenantEngine, idx tsdb.IndexReader, matchers []*labels.Matcher, isNativeHistogram bool, stream client.Ingester_ActiveSeriesServer) error {
	postings, err := getPostings(ctx, e, idx, matchers, isNativeHistogram)
	if err != nil {
		return fmt.Errorf("error listing active series: %w", err)
	}

	buf := labels.NewScratchBuilder(10)
	batch := newActiveSeriesBatch(stream, isNativeHistogram)
	defer batch.release()
	for postings.Next() {
		seriesRef, count := postings.AtBucketCount()
		err = idx.Series(seriesRef, &buf, nil)
		if err != nil {
			// Postings may be stale. Skip if no underlying series exists.
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return fmt.Errorf("error getting series: %w", err)
		}
		if err := batch.add(mimirpb.FromLabelsToLabelAdapters(buf.Labels()), count); err != nil {
			return err
		}
	}
	if err := postings.Err(); err != nil {
		return fmt.Errorf("error iterating over series: %w", err)
	}

	return batch.flush()
}

var activeSeriesBatchPool = sync.Pool{New: func() any { return &activeSeriesBatch{} }}

type activeSeriesBatch struct {
	stream     client.Ingester_ActiveSeriesServer
	histograms bool
	size       int
	resp       client.ActiveSeriesResponse
	labels     []mimirpb.LabelAdapter
	metrics    []mimirpb.Metric
}

func newActiveSeriesBatch(stream client.Ingester_ActiveSeriesServer, histograms bool) *activeSeriesBatch {
	b := activeSeriesBatchPool.Get().(*activeSeriesBatch)
	b.stream = stream
	b.histograms = histograms
	return b
}

func (b *activeSeriesBatch) add(labels []mimirpb.LabelAdapter, buckets int) error {
	size := (&mimirpb.Metric{Labels: labels}).Size()
	if b.histograms {
		size += 8
	}
	if b.size+size > activeSeriesMaxSizeBytes {
		if err := b.flush(); err != nil {
			return err
		}
	}

	// The caller may reuse the label slice as soon as add returns.
	start := len(b.labels)
	b.labels = append(b.labels, labels...)
	b.metrics = append(b.metrics, mimirpb.Metric{Labels: b.labels[start:len(b.labels):len(b.labels)]})
	b.resp.Metric = append(b.resp.Metric, &b.metrics[len(b.metrics)-1])
	if b.histograms {
		b.resp.BucketCount = append(b.resp.BucketCount, uint64(buckets))
	}
	b.size += size
	return nil
}

func (b *activeSeriesBatch) flush() error {
	if len(b.resp.Metric) == 0 {
		return nil
	}
	if err := client.SendActiveSeriesResponse(b.stream, &b.resp); err != nil {
		return fmt.Errorf("error sending response: %w", err)
	}
	b.reset()
	return nil
}

func (b *activeSeriesBatch) reset() {
	// A shorter next batch must not keep the previous tenant's labels alive.
	clear(b.resp.Metric)
	clear(b.metrics)
	clear(b.labels)
	b.resp.Metric = b.resp.Metric[:0]
	b.resp.BucketCount = b.resp.BucketCount[:0]
	b.metrics = b.metrics[:0]
	b.labels = b.labels[:0]
	b.size = 0
}

func (b *activeSeriesBatch) release() {
	if cap(b.labels) > activeSeriesMaxSizeBytes/8 {
		return
	}
	b.reset()
	b.stream = nil
	activeSeriesBatchPool.Put(b)
}

func getPostings(ctx context.Context, db tenantEngine, idx tsdb.IndexReader, matchers []*labels.Matcher, isNativeHistogram bool) (activeseries.BucketCountPostings, error) {
	if db == nil {
		return nil, fmt.Errorf("tenant engine is not initialized")
	}

	shard, matchers, err := sharding.RemoveShardFromMatchers(matchers)
	if err != nil {
		return nil, fmt.Errorf("error removing shard matcher: %w", err)
	}

	var postings index.Postings
	if shard != nil && matchAllSeries(matchers) {
		postings = db.Head().ShardSeries(shard.ShardIndex, shard.ShardCount)
	} else {
		if fast, ok := idx.(nativeMatchersIndex); ok {
			postings, err = fast.PostingsForMatchersNative(ctx, matchers...)
		} else {
			postings, err = tsdb.PostingsForMatchers(ctx, idx, matchers...)
		}
		if err != nil {
			return nil, fmt.Errorf("error getting postings: %w", err)
		}
		if shard != nil {
			postings = idx.ShardedPostings(ctx, postings, shard.ShardIndex, shard.ShardCount)
		}
	}

	if isNativeHistogram {
		return activeseries.NewNativeHistogramPostings(db.activeRefs(time.Now()), postings), nil
	}

	return &ZeroBucketCountPostings{*activeseries.NewPostings(db.activeRefs(time.Now()), postings)}, nil
}

// The index applies the same activity cutoff as the engine's membership lookups.
type activeSeriesIndex interface {
	ActiveSeriesMatching(ctx context.Context, matchers []*labels.Matcher, nativeHistograms bool, visit func(lbls []mimirpb.LabelAdapter, buckets int) error) error
}

func hasShardMatcher(matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if m.Name == sharding.ShardLabel {
			return true
		}
	}
	return false
}

type activeLabelValueIndex interface {
	IsLabelValueActive(ctx context.Context, name, value string) (bool, error)
}

// nativeMatchersIndex is an index that has its own selection by matchers, better than assembling one from its postings.
type nativeMatchersIndex interface {
	PostingsForMatchersNative(ctx context.Context, matchers ...*labels.Matcher) (index.Postings, error)
}

// Check if matchers will match every series. Not an exhaustive check; just some common examples seen in the wild.
func matchAllSeries(matchers []*labels.Matcher) bool {
	if len(matchers) != 1 {
		return false
	}
	if matchers[0].Type == labels.MatchRegexp && matchers[0].Value == ".*" {
		return true
	}
	// Every metric in Mimir has a __name__
	if matchers[0].Name == model.MetricNameLabel && matchers[0].Type == labels.MatchRegexp && matchers[0].Value == ".+" {
		return true
	}
	if matchers[0].Name == model.MetricNameLabel && matchers[0].Type == labels.MatchNotEqual && matchers[0].Value == "" {
		return true
	}
	return false
}

type ZeroBucketCountPostings struct {
	activeseries.Postings
}

func (z *ZeroBucketCountPostings) AtBucketCount() (storage.SeriesRef, int) {
	return z.At(), 0
}

// Type check.
var _ index.Postings = &ZeroBucketCountPostings{}
var _ activeseries.BucketCountPostings = &ZeroBucketCountPostings{}
