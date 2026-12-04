// SPDX-License-Identifier: AGPL-3.0-only

package storegatewaypb

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/grafana/mimir/pkg/cardinality/cardinalitypb"
)

type seriesCountsStreamMock struct {
	grpc.ServerStream
	sent []*SeriesCountsResponse
}

func (m *seriesCountsStreamMock) Send(r *SeriesCountsResponse) error {
	m.sent = append(m.sent, r)
	return nil
}

func (m *seriesCountsStreamMock) Context() context.Context { return context.Background() }

type seriesCountsRecvMock struct {
	grpc.ClientStream
	msgs []*SeriesCountsResponse
}

func (m *seriesCountsRecvMock) Recv() (*SeriesCountsResponse, error) {
	if len(m.msgs) == 0 {
		return nil, ioEOF()
	}
	r := m.msgs[0]
	m.msgs = m.msgs[1:]
	return r, nil
}

func TestSendSeriesCountsResponse(t *testing.T) {
	t.Run("an empty answer is one message with every other field", func(t *testing.T) {
		s := &seriesCountsStreamMock{}
		require.NoError(t, SendSeriesCountsResponse(s, &SeriesCountsResponse{BlockIds: []string{"a"}, SeriesCounted: 3, BlocksFromOffsetsTable: 1}))
		require.Len(t, s.sent, 1)
		assert.Equal(t, []string{"a"}, s.sent[0].BlockIds)
		assert.Equal(t, int64(1), s.sent[0].BlocksFromOffsetsTable)
	})

	t.Run("groups are sent in order, in batches of at most cardinalitypb.MessageGroups, the other fields on the first", func(t *testing.T) {
		resp := &SeriesCountsResponse{BlockIds: []string{"a"}, SeriesCounted: 7}
		for i := range 2*cardinalitypb.MessageGroups + 1 {
			resp.Groups = append(resp.Groups, &cardinalitypb.SeriesCountGroup{Value: fmt.Sprintf("v%06d", i), Count: 1})
		}
		s := &seriesCountsStreamMock{}
		require.NoError(t, SendSeriesCountsResponse(s, resp))
		require.Len(t, s.sent, 3)
		assert.Equal(t, int64(7), s.sent[0].SeriesCounted)
		assert.Empty(t, s.sent[1].BlockIds)
		var values []string
		for _, msg := range s.sent {
			assert.LessOrEqual(t, len(msg.Groups), cardinalitypb.MessageGroups)
			for _, g := range msg.Groups {
				values = append(values, g.Value)
			}
		}
		require.Len(t, values, len(resp.Groups))
		assert.IsIncreasing(t, values)

		got, err := cardinalitypb.ReceiveGroups((&seriesCountsRecvMock{msgs: s.sent}).Recv, nil)
		require.NoError(t, err)
		assert.Equal(t, resp.Groups, got.Groups)
		assert.Equal(t, int64(7), got.SeriesCounted)
	})

	t.Run("groups of hashes are split by size", func(t *testing.T) {
		resp := &SeriesCountsResponse{}
		hashes := make([]uint64, 60_000) // about 600 KB a group: 10 bytes a hash
		for i := range hashes {
			hashes[i] = ^uint64(i)
		}
		for i := range 3 {
			resp.Groups = append(resp.Groups, &cardinalitypb.SeriesCountGroup{Value: fmt.Sprint(i), Hashes: hashes})
		}
		s := &seriesCountsStreamMock{}
		require.NoError(t, SendSeriesCountsResponse(s, resp))
		assert.Equal(t, 3, len(s.sent), "two groups would pass cardinalitypb.MessageBytes")
	})

	t.Run("a group of hashes over cardinalitypb.MessageBytes is sent in parts that hold all its hashes", func(t *testing.T) {
		hashes := make([]uint64, 250_000) // about 2.5 MB at 10 bytes a hash
		for i := range hashes {
			hashes[i] = ^uint64(i)
		}
		resp := &SeriesCountsResponse{Groups: []*cardinalitypb.SeriesCountGroup{{Value: "up", Hashes: hashes}}}
		s := &seriesCountsStreamMock{}
		require.NoError(t, SendSeriesCountsResponse(s, resp))
		require.Greater(t, len(s.sent), 2)
		for _, msg := range s.sent {
			assert.LessOrEqual(t, msg.Size(), cardinalitypb.MessageBytes)
		}
		got, err := cardinalitypb.ReceiveGroups((&seriesCountsRecvMock{msgs: s.sent}).Recv, nil)
		require.NoError(t, err)
		var all []uint64
		for _, g := range got.Groups {
			assert.Equal(t, "up", g.Value)
			all = append(all, g.Hashes...)
		}
		assert.Equal(t, hashes, all)
	})
}

func ioEOF() error { return io.EOF }

func TestSeriesCountsStats_Add(t *testing.T) {
	s := SeriesCountsStats{PostingsFetchedBytes: 1, SeriesFetchedBytes: 2, IndexBytes: 3, PostingsOffsetsTableBytes: 4, BlocksFromOffsetsTable: 5}
	s.Add(SeriesCountsStats{PostingsFetchedBytes: 10, SeriesFetchedBytes: 20, IndexBytes: 30, PostingsOffsetsTableBytes: 40, BlocksFromOffsetsTable: 50})
	assert.Equal(t, SeriesCountsStats{PostingsFetchedBytes: 11, SeriesFetchedBytes: 22, IndexBytes: 33, PostingsOffsetsTableBytes: 44, BlocksFromOffsetsTable: 55}, s)
}

// Every message of a block carries its block_id, a block without groups still sends one, and the totals go on the
// first message only.
func TestSendBlockSeriesCounts(t *testing.T) {
	g := func(v string) *cardinalitypb.SeriesCountGroup {
		return &cardinalitypb.SeriesCountGroup{Value: v, Count: 1}
	}
	var sent []*BlockSeriesCountsResponse
	err := sendBlockSeriesCounts(func(m *BlockSeriesCountsResponse) error {
		sent = append(sent, m)
		return nil
	}, []*BlockSeriesCountsResponse{
		{BlockId: "b1", Groups: []*cardinalitypb.SeriesCountGroup{g("a"), g("b"), g("c")}, SeriesCounted: 3, SeriesCountsStats: SeriesCountsStats{BlocksFromOffsetsTable: 2}},
		{BlockId: "b2"},
	}, 2, 1<<20)
	require.NoError(t, err)
	require.Len(t, sent, 3)
	assert.Equal(t, []string{"b1", "b1", "b2"}, []string{sent[0].BlockId, sent[1].BlockId, sent[2].BlockId})
	assert.Len(t, sent[0].Groups, 2)
	assert.Len(t, sent[1].Groups, 1)
	assert.Empty(t, sent[2].Groups)
	assert.Equal(t, int64(3), sent[0].SeriesCounted)
	assert.Equal(t, int64(2), sent[0].BlocksFromOffsetsTable)
	assert.Zero(t, sent[1].SeriesCounted)
	assert.Zero(t, sent[2].BlocksFromOffsetsTable)
}
