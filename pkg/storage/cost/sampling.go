// SPDX-License-Identifier: AGPL-3.0-only

package cost

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
)

// Budgets enforced by each backend sampling RPC. They bound the data read by
// a single RPC, not the total work of a distributed estimate: fanout, index
// lookups and postings expansion are not covered.
const (
	// MaxSeries bounds the candidate series inspected by each backend sampling RPC.
	MaxSeries = 50
	// MaxChunks bounds the chunks fetched by each backend sampling RPC.
	MaxChunks = 50
	// MaxChunkBytes bounds the encoded chunk bytes fetched by each backend sampling RPC.
	MaxChunkBytes = 1024 * 1024
	// MaxBlocks bounds the blocks sampled by each store-gateway sampling RPC.
	MaxBlocks = 8
)

// Sampler provides bounded sample-density and point-size measurements.
// Implementations enforce sampling budgets before fetching or decoding data.
type Sampler interface {
	SampleQueryCost(context.Context, *SamplingRequest) (*SamplingResponse, error)
}

// NewRequest builds a sampling request for a selector.
func NewRequest(mint, maxt int64, skipHistogramBuckets bool, matchers []*labels.Matcher) (*SamplingRequest, error) {
	r := &SamplingRequest{Start: mint, End: maxt, SkipHistogramBuckets: skipHistogramBuckets}
	for _, m := range matchers {
		var typ Matcher_Type
		switch m.Type {
		case labels.MatchEqual:
			typ = EQUAL
		case labels.MatchNotEqual:
			typ = NOT_EQUAL
		case labels.MatchRegexp:
			typ = REGEX_MATCH
		case labels.MatchNotRegexp:
			typ = REGEX_NO_MATCH
		default:
			return nil, fmt.Errorf("unsupported matcher type %d", m.Type)
		}
		r.Matchers = append(r.Matchers, Matcher{Type: typ, Name: m.Name, Value: m.Value})
	}
	return r, nil
}

// Validate checks the request and returns its matchers, before any storage is opened.
func (r *SamplingRequest) Validate() ([]*labels.Matcher, error) {
	if r == nil || r.End < r.Start {
		return nil, errors.New("invalid sampling time range")
	}
	if len(r.Matchers) == 0 {
		return nil, errors.New("sampling requires at least one matcher")
	}
	matchers := make([]*labels.Matcher, 0, len(r.Matchers))
	for _, m := range r.Matchers {
		var typ labels.MatchType
		switch m.Type {
		case EQUAL:
			typ = labels.MatchEqual
		case NOT_EQUAL:
			typ = labels.MatchNotEqual
		case REGEX_MATCH:
			typ = labels.MatchRegexp
		case REGEX_NO_MATCH:
			typ = labels.MatchNotRegexp
		default:
			return nil, fmt.Errorf("invalid sampling matcher type %d", m.Type)
		}
		matcher, err := labels.NewMatcher(typ, m.Name, m.Value)
		if err != nil {
			return nil, fmt.Errorf("invalid sampling matcher: %w", err)
		}
		matchers = append(matchers, matcher)
	}
	return matchers, nil
}

// HasBudget reports whether another chunk may be fetched.
// Check it before advancing a chunk iterator or fetching a chunk.
func (r *SamplingResponse) HasBudget() bool {
	return r.ChunksExamined < MaxChunks && r.ChunkBytes < MaxChunkBytes
}

// Merge combines additive measurements without claiming complete-series coverage.
func (r *SamplingResponse) Merge(other *SamplingResponse) {
	if other == nil {
		return
	}
	r.Intervals += other.Intervals
	r.IntervalMilliseconds += other.IntervalMilliseconds
	r.Points += other.Points
	r.PointCost += other.PointCost
	r.SeriesExamined += other.SeriesExamined
	r.ChunksExamined += other.ChunksExamined
	r.ChunkBytes += other.ChunkBytes
	r.Unsupported = r.Unsupported || other.Unsupported
	r.Warnings = append(r.Warnings, other.Warnings...)
	r.AvailableBlocks = append(r.AvailableBlocks, other.AvailableBlocks...)
}

// Validate checks a single backend response before merging it.
func (r *SamplingResponse) Validate() error {
	if r == nil || r.SeriesExamined > MaxSeries || r.ChunksExamined > MaxChunks || r.ChunkBytes > MaxChunkBytes || r.Points > r.ChunksExamined {
		return errors.New("query cost sampling response exceeds backend budgets")
	}
	if math.IsNaN(r.IntervalMilliseconds) || math.IsInf(r.IntervalMilliseconds, 0) || r.IntervalMilliseconds < 0 ||
		math.IsNaN(r.PointCost) || math.IsInf(r.PointCost, 0) || r.PointCost < 0 ||
		(r.Points == 0 && r.PointCost > 0) || (r.Intervals == 0 && r.IntervalMilliseconds > 0) {
		return errors.New("invalid query cost sampling measurements")
	}
	return nil
}

// Statistics returns measured averages and preserves fallback and storage warnings.
func (r *SamplingResponse) Statistics() (storage.CostSamplingStats, annotations.Annotations, error) {
	if r == nil {
		return storage.CostSamplingStats{}, nil, nil
	}
	var warnings annotations.Annotations
	for _, w := range r.Warnings {
		warnings.Add(errors.New(w))
	}
	if r.Unsupported {
		return storage.CostSamplingStats{}, warnings, storage.ErrCostSamplingUnsupported
	}
	var stats storage.CostSamplingStats
	if r.Intervals > 0 {
		stats.IntervalMilliseconds = r.IntervalMilliseconds / float64(r.Intervals)
	}
	if r.Points > 0 {
		stats.AveragePointCost = r.PointCost / float64(r.Points)
	}
	return stats, warnings, nil
}

// Observe measures one chunk and decodes its samples up to the first in-window point.
// Callers reading remote chunks must check the byte budget before fetching the payload.
// It returns false, without measuring, when the remaining budget cannot admit the chunk.
func (r *SamplingResponse) Observe(ctx context.Context, meta chunks.Meta, req *SamplingRequest) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !r.HasBudget() || meta.Chunk == nil {
		return false, nil
	}
	size := uint64(len(meta.Chunk.Bytes()))
	if size > MaxChunkBytes-r.ChunkBytes {
		return false, nil
	}
	r.ChunksExamined++
	r.ChunkBytes += size

	it := meta.Chunk.Iterator(nil)
	if req.SkipHistogramBuckets {
		it = promql.NewHistogramStatsIterator(it)
	}
	typ := it.Seek(req.Start)
	if err := it.Err(); err != nil {
		return false, err
	}
	if typ == chunkenc.ValNone || it.AtT() > req.End {
		return true, nil
	}
	var pointCost float64
	switch typ {
	case chunkenc.ValFloat:
		if _, v := it.At(); !value.IsStaleNaN(v) {
			pointCost = 1
		}
	case chunkenc.ValHistogram, chunkenc.ValFloatHistogram:
		// A float sample costs 16 bytes; express the histogram size in the same unit.
		if _, h := it.AtFloatHistogram(nil); !value.IsStaleNaN(h.Sum) {
			pointCost = float64((h.Size() + 8) / 16)
		}
	}
	if pointCost > 0 {
		r.Points++
		r.PointCost += pointCost
		if n := meta.Chunk.NumSamples(); n > 1 && meta.MaxTime > meta.MinTime {
			r.Intervals += uint64(n - 1)
			r.IntervalMilliseconds += float64(meta.MaxTime - meta.MinTime)
		}
	}
	return true, it.Err()
}
