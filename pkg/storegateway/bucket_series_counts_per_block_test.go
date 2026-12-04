// SPDX-License-Identifier: AGPL-3.0-only

package storegateway

import (
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/grafana/mimir/pkg/cardinality"
	"github.com/grafana/mimir/pkg/cardinality/cardinalitypb"
	"github.com/grafana/mimir/pkg/storegateway/storegatewaypb"
)

// BlockSeriesCounts answers every block from its offsets table alone, whatever its time range,
// one response per block, and reads no postings and no series entries.
func TestBucketStore_BlockSeriesCounts(t *testing.T) {
	for name, opts := range countIndexHeaderVersions {
		t.Run(name, func(t *testing.T) {
			store, b1, b2 := prepareSeriesCountsStore(t, opts...)
			ctx := t.Context()
			fetched := func(dataType string) float64 {
				return testutil.ToFloat64(store.metrics.cardinalityEstimateFetchedBytes.WithLabelValues(dataType))
			}
			byBlock := func(resps []*storegatewaypb.BlockSeriesCountsResponse) map[string]map[string]int64 {
				out := map[string]map[string]int64{}
				for _, r := range resps {
					if out[r.BlockId] == nil {
						out[r.BlockId] = map[string]int64{}
					}
					for _, g := range r.Groups {
						out[r.BlockId][g.Value] = g.Count
					}
				}
				return out
			}

			// upA is in both blocks: per block it counts in each.
			resps, err := store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b1.String(), b2.String()}})
			require.NoError(t, err)
			assert.Equal(t, map[string]map[string]int64{
				b1.String(): {"up": 3, "errors_total": 1},
				b2.String(): {"up": 2},
			}, byBlock(resps))
			require.Len(t, resps, 2)
			assert.Equal(t, int64(2), resps[0].BlocksFromOffsetsTable)
			assert.Equal(t, int64(6), resps[0].SeriesCounted)
			assert.Positive(t, resps[0].PostingsOffsetsTableBytes)
			assert.Zero(t, resps[0].IndexBytes)
			assert.Zero(t, resps[1].SeriesCounted, "the totals are on the first response only")
			assert.Zero(t, fetched("postings"))
			assert.Zero(t, fetched("series"))

			// Another label: the series without it count under the empty value.
			resps, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b1.String()}, GroupBy: "pod"})
			require.NoError(t, err)
			assert.Equal(t, map[string]map[string]int64{b1.String(): {"p1": 2, "p2": 1, "p3": 1}}, byBlock(resps))

			// Blocks this store-gateway does not hold leave one empty response.
			resps, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{ulid.MustNew(99, nil).String()}})
			require.NoError(t, err)
			assert.Equal(t, []*storegatewaypb.BlockSeriesCountsResponse{{}}, resps)

			// max_groups applies to each block.
			_, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b1.String(), b2.String()}, MaxGroups: 1})
			require.Error(t, err)
			assert.Equal(t, cardinality.LimitMaxGroups, cardinality.RefusedBy(err))
			resps, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b2.String()}, MaxGroups: 1})
			require.NoError(t, err)
			require.Len(t, resps, 1)
			assert.Len(t, resps[0].Groups, 1)

			_, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b1.String()}, MaxGroups: -1})
			assert.Equal(t, codes.InvalidArgument, status.Code(err))

			// The groups are charged to the memory limit; the postings a walk would read are not.
			store.countMaxMemoryBytes = func() uint64 { return 10 }
			_, err = store.countBlockSeries(ctx, &storegatewaypb.BlockSeriesCountsRequest{BlockIds: []string{b1.String()}})
			require.Error(t, err)
			assert.Equal(t, cardinality.LimitMemory, cardinality.RefusedBy(err))
			store.countMaxMemoryBytes = nil
		})
	}
}

// A block counted from postings for a group-by label it does not hold puts every matching series in
// the empty value.
func TestBucketStore_SeriesCountsFromPostingsWithoutTheGroupByLabel(t *testing.T) {
	store, b1, _ := prepareSeriesCountsStore(t)
	up := []cardinalitypb.LabelMatcher{{Type: labels.MatchEqual, Name: "__name__", Value: "up"}}
	resp, err := store.countSeries(t.Context(), &storegatewaypb.SeriesCountsRequest{BlockIds: []string{b1.String()}, Matchers: up, StartMs: 0, EndMs: 4 * hourMs, GroupBy: "absent"})
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"": 3}, countsByGroup(resp))
}
