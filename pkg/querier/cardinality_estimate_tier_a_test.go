// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/grafana/dskit/user"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/cardinality"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/labelaccess"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketindex"
	"github.com/grafana/mimir/pkg/storegateway/storegatewaypb"
)

// The tests in this file are block layouts and cases that bounds mode answers wrongly today: a range
// with no main set and no flag, or a range in the ingester band without a flag.

// seriesBlock is a block of a test layout with the series it holds per name, so that a test can
// compare the bounds with the true count over the blocks.
type seriesBlock struct {
	b       *bucketindex.Block
	series  map[string]map[int]struct{}
	marked  bool
	counted bool
}

func (sb *seriesBlock) add(name string, ids ...int) {
	if sb.series == nil {
		sb.series = map[string]map[int]struct{}{}
	}
	if sb.series[name] == nil {
		sb.series[name] = map[int]struct{}{}
	}
	for _, id := range ids {
		sb.series[name][id] = struct{}{}
	}
}

// layoutBounds runs the planner and the fold over the layout and returns the ranges and the true
// series count per name over all the blocks.
func layoutBounds(layout []*seriesBlock) ([]*BoundsRange, map[string]int64) {
	var blocks bucketindex.Blocks
	marked := map[ulid.ULID]struct{}{}
	counts := map[ulid.ULID]map[string]int64{}
	union := map[string]map[int]struct{}{}
	for _, sb := range layout {
		blocks = append(blocks, sb.b)
		if sb.marked {
			marked[sb.b.ID] = struct{}{}
		}
		c := map[string]int64{}
		for name, ids := range sb.series {
			c[name] = int64(len(ids))
			if union[name] == nil {
				union[name] = map[int]struct{}{}
			}
			for id := range ids {
				union[name][id] = struct{}{}
			}
		}
		if sb.counted {
			counts[sb.b.ID] = c
		}
	}
	truth := map[string]int64{}
	for name, ids := range union {
		truth[name] = int64(len(ids))
	}
	return boundsOf(blocks, marked, counts), truth
}

// assertRangesAnswered checks the tier A pass rule for a layout: every range has a main set or a
// flag, and no unflagged range has a true count outside [lower, upper].
func assertRangesAnswered(t *testing.T, ranges []*BoundsRange, truth map[string]int64) {
	t.Helper()
	require.NotEmpty(t, ranges)
	for _, r := range ranges {
		desc := fmt.Sprintf("range [%s, %s) with %d main and %d other blocks", time.UnixMilli(r.MinT).UTC().Format("15:04:05"), time.UnixMilli(r.MaxT).UTC().Format("15:04:05"), r.MainBlocks, r.OtherBlocks)
		assert.True(t, r.MainSet || r.LowerBound, "%s: no main set and no flag", desc)
		if r.LowerBound {
			continue
		}
		for name, n := range truth {
			assert.LessOrEqual(t, r.Lower[name], n, "%s: lower above the truth for %s", desc, name)
			assert.GreaterOrEqual(t, r.Upper[name], n, "%s: upper below the truth for %s", desc, name)
		}
	}
}

// compactionLayout builds a day's layout mid-merge: the 2h blocks of 12:00Z to 22:00Z in
// 8 shards, and for each shard the merge's output. Each block's range is the span of its samples, as
// the compactor writes it, so a source of one shard can start before the output of another.
func compactionLayout() (sources [][]*seriesBlock, outputs []*seriesBlock) {
	const shards = 8
	id := uint64(100)
	sources = make([][]*seriesBlock, shards)
	outputs = make([]*seriesBlock, shards)
	for s := 0; s < shards; s++ {
		shard := sharding.FormatShardIDLabelValue(uint64(s), shards)
		// Shard s's first sample is s+1 seconds after the hour and its last 8-s seconds before the end,
		// so no shard's output spans another's.
		lead, tail := int64(s+1)*1000, int64(shards-s)*1000
		out := &seriesBlock{}
		for slot := int64(12); slot < 22; slot += 2 {
			id++
			src := &seriesBlock{b: shardBlock(id, slot*hourMs+lead, (slot+2)*hourMs-tail, shard)}
			// Half the shard's series live all day, the other half are replaced every 2h (pod churn).
			for i := 0; i < 10; i++ {
				src.add("up", s*1_000_000+i)
				src.add("up", s*1_000_000+int(slot)*1000+10+i)
			}
			src.add("go_memstats_next_gc_bytes", s*1_000_000+int(slot)*1000)
			sources[s] = append(sources[s], src)
			for name, ids := range src.series {
				for i := range ids {
					out.add(name, i)
				}
			}
		}
		id++
		out.b = shardBlock(id, sources[s][0].b.MinTime, sources[s][len(sources[s])-1].b.MaxTime, shard)
		outputs[s] = out
	}
	return sources, outputs
}

// A1: while the compactor merges a day's 2h blocks, 12:00Z to 22:00Z is answered as one merged range
// with no main set and no flag.
func TestTierA_A1_CompactionHalfDone(t *testing.T) {
	type state struct {
		desc string
		// sourceMarked and outputState say, per shard, whether the sources are marked for deletion and
		// whether the output is uploaded and counted, uploaded and not loaded, or not in the bucket index.
		sourceMarked func(shard int) bool
		output       func(shard int) string
	}
	const (
		counted   = "counted"
		notLoaded = "not loaded"
		notListed = "not in the bucket index"
	)
	states := []state{
		{"every output uploaded, no source marked yet", func(int) bool { return false }, func(int) string { return counted }},
		{"every output uploaded, half the shards' sources marked", func(s int) bool { return s < 4 }, func(int) string { return counted }},
		{"every output uploaded, every source marked", func(int) bool { return true }, func(int) string { return counted }},
		{"one output not loaded by the store-gateway yet", func(int) bool { return true }, func(s int) string {
			if s == 0 {
				return notLoaded
			}
			return counted
		}},
		{"one output written but not in the bucket index, its sources marked", func(int) bool { return true }, func(s int) string {
			if s == 0 {
				return notListed
			}
			return counted
		}},
		{"half the outputs uploaded, the other shards not merged yet", func(s int) bool { return s < 4 }, func(s int) string {
			if s < 4 {
				return counted
			}
			return notListed
		}},
	}
	for _, st := range states {
		t.Run(st.desc, func(t *testing.T) {
			sources, outputs := compactionLayout()
			var layout []*seriesBlock
			for s := range sources {
				for _, src := range sources[s] {
					src.marked = st.sourceMarked(s)
					src.counted = true
					layout = append(layout, src)
				}
				switch st.output(s) {
				case counted:
					outputs[s].counted = true
					layout = append(layout, outputs[s])
				case notLoaded:
					layout = append(layout, outputs[s])
				}
			}
			ranges, truth := layoutBounds(layout)
			assertRangesAnswered(t, ranges, truth)
		})
	}
}

// A2: a day with two shard counts: 8 main L7 and 8 out-of-order blocks of 00:00Z to
// 20:00Z in N_of_8, beside 16 out-of-order blocks of 16:00Z to 24:00Z and 16 main L4 blocks of 18:00Z
// to 24:00Z in N_of_16.
func TestTierA_A2_MixedShardCounts(t *testing.T) {
	id := uint64(1000)
	var layout []*seriesBlock
	shardOf := func(series, of int) int { return series % of }
	add := func(minT, maxT int64, of int, ooo bool, ids []int) {
		for s := 0; s < of; s++ {
			id++
			shard := sharding.FormatShardIDLabelValue(uint64(s), uint64(of))
			b := shardBlock(id, minT, maxT, shard)
			if ooo {
				b = oooBlock(id, minT, maxT, shard)
			}
			sb := &seriesBlock{b: b, counted: true}
			for _, i := range ids {
				if shardOf(i, of) == s {
					sb.add("up", i)
				}
			}
			if sb.series == nil {
				sb.add("up")
			}
			layout = append(layout, sb)
		}
	}
	// 64 series live all day, 32 more from 16:00Z; the out-of-order blocks repeat a quarter of them.
	var allDay, late, repeated []int
	for i := 0; i < 64; i++ {
		allDay = append(allDay, i)
		if i%4 == 0 {
			repeated = append(repeated, i)
		}
	}
	for i := 64; i < 96; i++ {
		late = append(late, i)
	}
	add(0, 20*hourMs, 8, false, append(append([]int{}, allDay...), late...))
	add(0, 20*hourMs, 8, true, repeated)
	add(16*hourMs, dayMs, 16, true, late[:8])
	add(18*hourMs, dayMs, 16, false, append(append([]int{}, allDay...), late...))

	ranges, truth := layoutBounds(layout)
	assertRangesAnswered(t, ranges, truth)
}

// boundsServer answers bounds requests over blocks, with fixed clock, limits and ingesters.
func boundsServer(t *testing.T, blocks bucketindex.Blocks, gateway BlocksStoreClient, ing estimateIngesters, limits estimateLimits, queryStoreAfter time.Duration, now time.Time) http.Handler {
	t.Helper()
	finder := &blocksFinderMock{}
	finder.On("GetBlocks", mock.Anything, "user-1", mock.Anything, mock.Anything).Return(blocks, &bucketindex.Metadata{}, nil)
	ids := make([]ulid.ULID, 0, len(blocks))
	for _, b := range blocks {
		ids = append(ids, b.ID)
	}
	q := &BlocksStoreQueryable{compartments: []blocksStoreCompartment{{finder: finder, stores: &blocksStoreSetMock{mockedResponses: []interface{}{
		map[BlocksStoreClient][][]ulid.ULID{gateway: {ids}},
	}}}}, queryStoreAfter: queryStoreAfter}
	e := NewCardinalityEstimator(q, ing, limits)
	e.now = func() time.Time { return now }
	return NewCardinalityEstimateHandler(e, CardinalityEstimateConfig{}, false)
}

// A3: block ranges are cut at now - query-store-after, but the ingesters still hold samples up to
// now - query-ingesters-within that the blocks may not hold yet, so a name can be above upper in that
// band. Every range ending in the band must say it is incomplete.
func TestTierA_A3_IngesterBand(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	now := time.UnixMilli(200 * hour)
	var blocks bucketindex.Blocks
	counts := map[ulid.ULID]map[string]int64{}
	for d := int64(0); d < 8; d++ {
		b := shardBlock(uint64(10+d), d*24*hour, (d+1)*24*hour, "")
		blocks = append(blocks, b)
		counts[b.ID] = map[string]int64{"up": 3}
	}
	for i, start := range []int64{192, 194, 196} {
		b := shardBlock(uint64(30+i), start*hour, (start+2)*hour, "")
		blocks = append(blocks, b)
		counts[b.ID] = map[string]int64{"up": 1}
	}
	ing := &headMock{inMemory: map[string]uint64{"up": 9}, active: map[string]uint64{"up": 9}, ingestStorage: true}

	for _, c := range []struct {
		ingestersWithin, storeAfter time.Duration
	}{
		{172 * time.Hour, 12 * time.Hour},
		{6 * time.Hour, 3 * time.Hour},
	} {
		t.Run(fmt.Sprintf("query-ingesters-within %s", c.ingestersWithin), func(t *testing.T) {
			h := boundsServer(t, blocks, perBlockGateway("1.1.1.1", counts, nil), ing, ingestersWithinLimit(c.ingestersWithin), c.storeAfter, now)
			rec := httpRecord(t, h, fmt.Sprintf("start=0&end=%d&mode=bounds", 200*hour/1000))
			require.Equal(t, http.StatusOK, rec.StatusCode)
			var out struct {
				Ranges []map[string]any `json:"ranges"`
			}
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&out))
			require.NotEmpty(t, out.Ranges)
			band := now.Add(-c.ingestersWithin).UnixMilli()
			inBand := 0
			for _, r := range out.Ranges {
				end := int64(r["end"].(float64))
				if end > band {
					inBand++
					assert.Equal(t, true, r["incomplete"], "the range ending at %dh is in the ingester band", end/hour)
				} else {
					assert.NotEqual(t, true, r["incomplete"], "the range ending at %dh is before the band", end/hour)
				}
			}
			assert.NotZero(t, inBand, "the layout has ranges in the band")
		})
	}
}

// A4: a label access policy adds matchers in the handler, and bounds mode refuses any matcher, so a
// tenant with a policy can't use bounds mode, with an error about matchers it did not send. The target
// behaviour is not decided; this test pins a refusal that names the policy.
func TestTierA_A4_BoundsUnderLabelAccessPolicy(t *testing.T) {
	b := shardBlock(1, 0, dayMs, "")
	counts := map[ulid.ULID]map[string]int64{b.ID: {"up": 2}}
	finder := &blocksFinderMock{}
	finder.On("GetBlocks", mock.Anything, "user-1", mock.Anything, mock.Anything).Return(bucketindex.Blocks{b}, &bucketindex.Metadata{}, nil)
	q := &BlocksStoreQueryable{compartments: []blocksStoreCompartment{{finder: finder, stores: &blocksStoreSetMock{mockedResponses: []interface{}{
		map[BlocksStoreClient][][]ulid.ULID{perBlockGateway("1.1.1.1", counts, nil): {{b.ID}}},
	}}}}}
	e := NewCardinalityEstimator(q, nil, ingestersWithinLimit(13*time.Hour))
	e.now = func() time.Time { return time.UnixMilli(10 * dayMs) }
	h := NewCardinalityEstimateHandler(e, CardinalityEstimateConfig{}, true)

	set := labelaccess.LabelPolicySet{"user-1": {{Selector: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "namespace", "a")}}}}
	ctx := labelaccess.InjectLabelMatchersContext(context.Background(), set)
	r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/prometheus/api/v1/cardinality/estimate?start=0&end=%d&mode=bounds", dayMs/1000), nil)
	r = r.WithContext(user.InjectOrgID(ctx, "user-1"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)

	assert.NotEqual(t, http.StatusOK, rec.Code, "bounds mode can't apply the policy's matchers to the offsets tables")
	assert.Contains(t, rec.Body.String(), "access polic", "the refusal names the policy, not matchers the caller did not send")
}

// countingHead is headMock counting the label values cardinality calls.
type countingHead struct {
	headMock
	calls atomic.Int64
}

func (m *countingHead) LabelValuesCardinality(ctx context.Context, names []model.LabelName, matchers []*labels.Matcher, method cardinality.CountMethod) (uint64, *client.LabelValuesCardinalityResponse, error) {
	m.calls.Inc()
	return m.headMock.LabelValuesCardinality(ctx, names, matchers, method)
}

// A5: on the largest tenant the head path, LabelValuesCardinality through the distributor, has
// OOMKilled queriers. When a block of the request is refused for size, the head rows must not be
// asked (or must be capped): the answer is a refusal either way.
func TestTierA_A5_HeadRowsOnARefusedLargeTenant(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	now := time.UnixMilli(100 * hour)
	b := shardBlock(1, 48*hour, 72*hour, "")
	refusing := &storeGatewayClientMock{remoteAddr: "1.1.1.1", mockedBlockSeriesCounts: func(*storegatewaypb.BlockSeriesCountsRequest) ([]*storegatewaypb.BlockSeriesCountsResponse, error) {
		return nil, cardinality.Refusalf(cardinality.LimitMemory, "block %s's postings offsets table holds 640000000 bytes, more than the memory limit 268435456", b.ID)
	}}
	ing := &countingHead{headMock: headMock{inMemory: map[string]uint64{"up": 9}, active: map[string]uint64{"up": 9}, ingestStorage: true}}
	h := boundsServer(t, bucketindex.Blocks{b}, refusing, ing, ingestersWithinLimit(13*time.Hour), 12*time.Hour, now)
	rec := httpRecord(t, h, fmt.Sprintf("start=%d&end=%d&mode=bounds", 50*hour/1000, 100*hour/1000))
	require.Equal(t, http.StatusUnprocessableEntity, rec.StatusCode)
	assert.Zero(t, ing.calls.Load(), "the head rows were asked although the blocks were refused for size")
}
