// SPDX-License-Identifier: AGPL-3.0-only

package querier

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/cardinality/cardinalitypb"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketindex"
	"github.com/grafana/mimir/pkg/storegateway/storegatewaypb"
)

// topKOf answers a block's counts as a store-gateway does for top_k: the k values with the most
// series, ties to the smaller value, and what the rest left out.
func topKOf(counts map[string]int64, k int64) (map[string]int64, blockTopK) {
	type vc struct {
		v string
		n int64
	}
	all := make([]vc, 0, len(counts))
	var total int64
	for v, n := range counts {
		all = append(all, vc{v, n})
		total += n
	}
	slices.SortFunc(all, func(a, b vc) int {
		if a.n != b.n {
			return int(b.n - a.n)
		}
		return strings.Compare(a.v, b.v)
	})
	if k <= 0 || int64(len(all)) <= k {
		return counts, blockTopK{}
	}
	kept := make(map[string]int64, k)
	var sent int64
	for _, x := range all[:k] {
		kept[x.v] = x.n
		sent += x.n
	}
	return kept, blockTopK{kthCount: all[k-1].n, seriesLeftOut: total - sent}
}

// topKBounds folds each block's top k, as the querier does with a store-gateway's answer.
func topKBounds(blocks bucketindex.Blocks, counts map[ulid.ULID]map[string]int64, k int64) []*BoundsRange {
	ranges, byID := planBounds(blocks, map[ulid.ULID]struct{}{})
	counted := map[ulid.ULID]bool{}
	markedBlocks := map[ulid.ULID]markedBlock{}
	for id, c := range counts {
		kept, tk := topKOf(c, k)
		byID[id].fold(kept, tk, markedBlocks)
		counted[id] = true
	}
	return finishBounds(ranges, counted, markedBlocks)
}

// skewedShards is a day of 8 disjoint shard blocks and 8 out-of-order blocks repeating a tenth of
// each shard's series. Name i has about 20,000/(i+1)^1.1 series, so the top names are far apart and the
// tail is flat. Series sit in shards by a hash of their identity, as the split compactor puts them.
func skewedShards(names int) (bucketindex.Blocks, map[ulid.ULID]map[string]int64, map[string]int64) {
	const shards = 8
	var blocks bucketindex.Blocks
	counts := map[ulid.ULID]map[string]int64{}
	main := make([]*bucketindex.Block, shards)
	ooo := make([]*bucketindex.Block, shards)
	for s := 0; s < shards; s++ {
		shard := sharding.FormatShardIDLabelValue(uint64(s), shards)
		main[s] = shardBlock(uint64(100+s), 0, dayMs, shard)
		ooo[s] = oooBlock(uint64(200+s), 0, dayMs, shard)
		blocks = append(blocks, main[s], ooo[s])
		counts[main[s].ID] = map[string]int64{}
		counts[ooo[s].ID] = map[string]int64{}
	}
	truth := map[string]int64{}
	for i := 0; i < names; i++ {
		name := fmt.Sprintf("metric_%05d", i)
		n := int64(20000/math.Pow(float64(i+1), 1.1)) + 1
		truth[name] = n
		for j := int64(0); j < n; j++ {
			h := fnv.New32a()
			_, _ = fmt.Fprintf(h, "%s/%d", name, j)
			sum := h.Sum32()
			s := sum % shards
			counts[main[s].ID][name]++
			if sum/shards%10 == 0 {
				counts[ooo[s].ID][name]++
			}
		}
	}
	for id, c := range counts {
		if len(c) == 0 {
			delete(counts, id)
		}
	}
	return blocks, counts, truth
}

// topNByLower is the first n rows of a range, sorted as serveBounds sorts them.
func topNByLower(r *BoundsRange, n int) []boundsGroup {
	var rows []boundsGroup
	for v, u := range r.Upper {
		rows = append(rows, boundsGroup{Value: v, Lower: r.Lower[v], Upper: u})
	}
	slices.SortFunc(rows, func(a, b boundsGroup) int {
		if a.Lower != b.Lower {
			return compareByUpper(a.Lower, b.Lower, a.Value, b.Value)
		}
		return compareByUpper(a.Upper, b.Upper, a.Value, b.Value)
	})
	return rows[:min(n, len(rows))]
}

func TestBounds_TopKSkewedShards(t *testing.T) {
	blocks, counts, truth := skewedShards(5000)
	full := boundsOf(blocks, map[ulid.ULID]struct{}{}, counts)
	require.Len(t, full, 1)
	trueTop := map[string]bool{}

	for _, n := range []int{20, 100, 500} {
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			k := int64(boundsTopKPerLimit * n)
			ranges := topKBounds(blocks, counts, k)
			require.Len(t, ranges, 1)
			r := ranges[0]
			require.True(t, r.MainSet)
			assert.Positive(t, r.TopKError, "the blocks hold more than k values")
			assert.LessOrEqual(t, len(r.Upper), 16*int(k), "the querier holds at most k values per block")

			// Every row is a bound; every value left out is within the error.
			var trueErr int64
			for name, n := range truth {
				if _, ok := r.Upper[name]; !ok {
					assert.LessOrEqual(t, n, r.TopKError, "%s left out with %d series", name, n)
					continue
				}
				assert.LessOrEqual(t, r.Lower[name], n, name)
				assert.GreaterOrEqual(t, r.Upper[name], n, name)
				trueErr = max(trueErr, n-r.Lower[name])
			}
			assert.LessOrEqual(t, trueErr, r.TopKError, "the reported error covers the true error")
			assert.Equal(t, full[0].LowerTotal, r.LowerTotal, "lower_total counts the main set's series left out")
			assert.Equal(t, full[0].UpperTotal, r.UpperTotal, "upper_total counts the series left out")

			// Every true top-N name is in the answer or within the error of the N-th.
			names := make([]string, 0, len(truth))
			for name := range truth {
				names = append(names, name)
			}
			slices.SortFunc(names, func(a, b string) int { return compareByUpper(truth[a], truth[b], a, b) })
			clear(trueTop)
			for _, name := range names[:n] {
				trueTop[name] = true
			}
			got := topNByLower(r, n)
			answered := map[string]bool{}
			for _, g := range got {
				answered[g.Value] = true
			}
			nth := got[len(got)-1].Lower
			for name := range trueTop {
				if !answered[name] {
					assert.LessOrEqual(t, truth[name], nth+r.TopKError, "true top-%d name %s missing beyond the error", n, name)
				}
			}
		})
	}
}

func TestBounds_TopKFlatTiesKeepTheSameNames(t *testing.T) {
	const shards = 8
	var blocks bucketindex.Blocks
	counts := map[ulid.ULID]map[string]int64{}
	for s := 0; s < shards; s++ {
		b := shardBlock(uint64(1+s), 0, dayMs, sharding.FormatShardIDLabelValue(uint64(s), shards))
		blocks = append(blocks, b)
		counts[b.ID] = map[string]int64{}
		for i := 0; i < 1000; i++ {
			counts[b.ID][fmt.Sprintf("m%04d", i)] = 1
		}
	}
	ranges := topKBounds(blocks, counts, 10)
	require.Len(t, ranges, 1)
	r := ranges[0]
	require.Len(t, r.Upper, 10, "every shard keeps the same names on ties, so the querier holds k")
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("m%04d", i)
		assert.Equal(t, int64(8), r.Lower[name], name)
		assert.Equal(t, int64(8), r.Upper[name], name)
	}
	assert.Equal(t, int64(8), r.TopKError)
	assert.Equal(t, int64(8000), r.UpperTotal)
	assert.Equal(t, int64(8000), r.LowerTotal)
}

// topKGateway is perBlockGateway answering only each block's top_k values when asked.
func topKGateway(addr string, counts map[ulid.ULID]map[string]int64, got **storegatewaypb.BlockSeriesCountsRequest) *storeGatewayClientMock {
	return &storeGatewayClientMock{remoteAddr: addr, mockedBlockSeriesCounts: func(req *storegatewaypb.BlockSeriesCountsRequest) ([]*storegatewaypb.BlockSeriesCountsResponse, error) {
		if got != nil {
			*got = req
		}
		var resps []*storegatewaypb.BlockSeriesCountsResponse
		for _, id := range req.BlockIds {
			kept, tk := topKOf(counts[ulid.MustParse(id)], req.TopK)
			resp := &storegatewaypb.BlockSeriesCountsResponse{BlockId: id, KthCount: tk.kthCount, SeriesLeftOut: tk.seriesLeftOut}
			for v, n := range kept {
				resp.Groups = append(resp.Groups, &cardinalitypb.SeriesCountGroup{Value: v, Count: n})
			}
			resps = append(resps, resp)
		}
		resps[0].BlocksFromOffsetsTable = int64(len(req.BlockIds))
		return resps, nil
	}}
}

func TestCardinalityEstimateHandler_BoundsTopK(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	now := time.UnixMilli(100 * hour)
	s1, s2 := shardBlock(1, 48*hour, 72*hour, "1_of_2"), shardBlock(2, 48*hour, 72*hour, "2_of_2")
	o1 := oooBlock(3, 48*hour, 72*hour, "1_of_2")
	blocks := bucketindex.Blocks{s1, s2, o1}
	counts := map[ulid.ULID]map[string]int64{
		s1.ID: {"a": 9, "b": 7, "c": 5, "d": 1},
		s2.ID: {"a": 8, "b": 2, "c": 6, "e": 3},
		o1.ID: {"c": 1, "d": 1},
	}
	var got *storegatewaypb.BlockSeriesCountsRequest
	h := boundsServer(t, blocks, topKGateway("1.1.1.1", counts, &got), nil, ingestersWithinLimit(13*time.Hour), 12*time.Hour, now)

	rec := httpRecord(t, h, fmt.Sprintf("start=%d&end=%d&mode=bounds&limit=1", 48*hour/1000, 72*hour/1000))
	require.Equal(t, http.StatusOK, rec.StatusCode)
	require.NotNil(t, got)
	assert.Equal(t, int64(2), got.TopK, "each block is asked for 2 x limit values")
	var out boundsResponse
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&out))
	require.Len(t, out.Ranges, 1)
	r := out.Ranges[0]
	// s1 keeps a, b (K-th 7, left out 6), s2 keeps a, c (K-th 6, left out 5), o1 keeps c, d (all).
	assert.Equal(t, int64(2), r.TopK)
	assert.Equal(t, int64(13), r.TopKError)
	assert.True(t, r.HasMore)
	assert.Equal(t, 4, r.GroupCount, "a, b and c from the main set, d from the out-of-order block")
	assert.Equal(t, []boundsGroup{{Value: "a", Lower: 17, Upper: 17}}, r.Groups, "sorted by lower")
	assert.Equal(t, int64(17+7+6)+6+5, r.LowerTotal, "the main set's rows plus the series they left out")
	assert.Equal(t, int64(17+7+6+2)+6+5, r.UpperTotal, "every block's series")

	// Without a limit nothing is cut and no error is reported.
	h = boundsServer(t, blocks, topKGateway("1.1.1.1", counts, &got), nil, ingestersWithinLimit(13*time.Hour), 12*time.Hour, now)
	rec = httpRecord(t, h, fmt.Sprintf("start=%d&end=%d&mode=bounds", 48*hour/1000, 72*hour/1000))
	require.Equal(t, http.StatusOK, rec.StatusCode)
	assert.Zero(t, got.TopK)
	out = boundsResponse{}
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&out))
	r = out.Ranges[0]
	assert.Zero(t, r.TopKError)
	assert.Equal(t, int64(41), r.LowerTotal)
	assert.Equal(t, int64(43), r.UpperTotal)
}
