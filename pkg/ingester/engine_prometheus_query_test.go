// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"errors"
	"testing"

	"github.com/prometheus/common/promslog"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/ingester/client"
)

func TestPrometheusEngineQueryStreamFailures(t *testing.T) {
	var querier *trackingChunkQuerier
	openErr := errors.New("open failed")
	opts := tsdb.DefaultOptions()
	opts.BlockChunkQuerierFunc = func(b tsdb.BlockReader, mint, maxt int64) (storage.ChunkQuerier, error) {
		if openErr != nil {
			return nil, openErr
		}
		q, err := tsdb.NewBlockChunkQuerier(b, mint, maxt)
		if err != nil {
			return nil, err
		}
		querier = &trackingChunkQuerier{ChunkQuerier: q}
		return querier, nil
	}
	db, err := tsdb.Open(t.TempDir(), promslog.NewNopLogger(), nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	app := db.AppenderV2(t.Context())
	_, err = app.Append(0, labels.FromStrings("__name__", "requests"), 0, 100, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	engine := &prometheusEngine{db: db}
	hints := initSelectHints(0, 200)
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "requests")}
	_, err = engine.queryStream(hints, matchers, nil, false, 1, &mockQueryStreamServer{ctx: t.Context()})
	require.ErrorIs(t, err, openErr)
	openErr = nil

	for _, stage := range []string{"series", "chunks"} {
		t.Run(stage, func(t *testing.T) {
			sendErr := errors.New("send failed")
			stream := &failingQueryStream{mockQueryStreamServer: mockQueryStreamServer{ctx: t.Context()}}
			stream.send = func(resp *client.QueryStreamResponse) error {
				require.Zero(t, querier.closes)
				if stage == "series" {
					require.NotEmpty(t, resp.StreamingSeries)
				} else if len(resp.StreamingSeriesChunks) == 0 {
					return nil
				}
				return sendErr
			}
			_, err := engine.queryStream(hints, matchers, nil, false, 1, stream)
			require.ErrorIs(t, err, sendErr)
			require.Equal(t, 1, querier.closes)
		})
	}
}

type trackingChunkQuerier struct {
	storage.ChunkQuerier
	closes int
}

func (q *trackingChunkQuerier) Close() error {
	q.closes++
	return q.ChunkQuerier.Close()
}

type failingQueryStream struct {
	mockQueryStreamServer
	send func(*client.QueryStreamResponse) error
}

func (s *failingQueryStream) Send(resp *client.QueryStreamResponse) error {
	return s.send(resp)
}
