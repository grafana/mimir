// SPDX-License-Identifier: AGPL-3.0-only

package storegateway

import (
	"fmt"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/cardinality"
	"github.com/grafana/mimir/pkg/cardinality/cardinalitypb"
	streamindex "github.com/grafana/mimir/pkg/storage/indexheader/index"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/storegateway/storegatewaypb"
)

// offsetsOf builds a postings offsets table, in value order, whose lists hold counts[i] series.
func offsetsOf(values []string, counts []int64) []streamindex.PostingListOffset {
	var out []streamindex.PostingListOffset
	var at int64
	for i, v := range values {
		end := at + 4 + 4*counts[i]
		out = append(out, streamindex.PostingListOffset{LabelValue: v, Off: index.Range{Start: at, End: end}})
		at = end
	}
	return out
}

func topKTestBlock(series int64) *countBlock {
	return &countBlock{b: &bucketBlock{meta: &block.Meta{BlockMeta: tsdb.BlockMeta{ULID: ulid.MustNew(1, nil)}}}, seriesCount: series}
}

func TestTopKPerBlock(t *testing.T) {
	values := []string{"a", "b", "c", "d", "e", "f"}
	counts := []int64{5, 9, 5, 1, 9, 5}
	c := &seriesCountsState{opts: cardinality.CounterOptions{GroupBy: "__name__"}}

	for _, tc := range []struct {
		k             int64
		want          []*cardinalitypb.SeriesCountGroup
		kth, left     int64
		groupsLeftOut int64
	}{
		// Ties at 5 go to the smaller values.
		{k: 3, want: groups("a", 5, "b", 9, "e", 9), kth: 5, left: 11, groupsLeftOut: 3},
		{k: 4, want: groups("a", 5, "b", 9, "c", 5, "e", 9), kth: 5, left: 6, groupsLeftOut: 2},
		{k: 6, want: groups("a", 5, "b", 9, "c", 5, "d", 1, "e", 9, "f", 5)},
		{k: 10, want: groups("a", 5, "b", 9, "c", 5, "d", 1, "e", 9, "f", 5)},
	} {
		t.Run(fmt.Sprintf("k=%d", tc.k), func(t *testing.T) {
			var resp storegatewaypb.BlockSeriesCountsResponse
			require.NoError(t, topKPerBlock(c, topKTestBlock(34), offsetsOf(values, counts), tc.k, &resp))
			assert.Equal(t, tc.want, resp.Groups, "the top k, in value order")
			assert.Equal(t, tc.kth, resp.KthCount)
			assert.Equal(t, tc.left, resp.SeriesLeftOut)
			assert.Equal(t, tc.groupsLeftOut, resp.GroupsLeftOut)
		})
	}

	t.Run("series without the label are the value \"\"", func(t *testing.T) {
		var resp storegatewaypb.BlockSeriesCountsResponse
		require.NoError(t, topKPerBlock(c, topKTestBlock(34+20), offsetsOf(values, counts), 2, &resp))
		assert.Equal(t, groups("", 20, "b", 9), resp.Groups)
		assert.Equal(t, int64(9), resp.KthCount)
		assert.Equal(t, int64(34-9), resp.SeriesLeftOut)
	})

	t.Run("every block keeps the same values on a flat table", func(t *testing.T) {
		var flat []string
		var ones []int64
		for i := 0; i < 1000; i++ {
			flat = append(flat, fmt.Sprintf("m%04d", i))
			ones = append(ones, 1)
		}
		var resp storegatewaypb.BlockSeriesCountsResponse
		require.NoError(t, topKPerBlock(c, topKTestBlock(1000), offsetsOf(flat, ones), 3, &resp))
		assert.Equal(t, groups("m0000", 1, "m0001", 1, "m0002", 1), resp.Groups)
	})

	t.Run("refused over max_groups", func(t *testing.T) {
		var resp storegatewaypb.BlockSeriesCountsResponse
		err := topKPerBlock(&seriesCountsState{opts: c.opts, maxGroups: 5}, topKTestBlock(34), offsetsOf(values, counts), 2, &resp)
		require.Error(t, err)
	})
}

func groups(kv ...any) []*cardinalitypb.SeriesCountGroup {
	var out []*cardinalitypb.SeriesCountGroup
	for i := 0; i < len(kv); i += 2 {
		out = append(out, &cardinalitypb.SeriesCountGroup{Value: kv[i].(string), Count: int64(kv[i+1].(int))})
	}
	return out
}
