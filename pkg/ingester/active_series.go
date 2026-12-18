// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"fmt"
	"time"

	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/grafana/mimir/pkg/ingester/activeseries"
	"github.com/grafana/mimir/pkg/ingester/client"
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
		postings, err = tsdb.PostingsForMatchers(ctx, idx, matchers...)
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
