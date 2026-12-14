// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"context"
	"sync"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/stretchr/testify/require"
)

func TestWriteShardRanges(t *testing.T) {
	tests := []struct {
		name         string
		activeSeries int
		parallelism  int
		expected     [][2]int
	}{
		{"evenly divisible", 1000, 4, [][2]int{{0, 250}, {250, 500}, {500, 750}, {750, 1000}}},
		{"remainder is spread over the first shards", 10, 3, [][2]int{{0, 4}, {4, 7}, {7, 10}}},
		{"fewer series than shards", 2, 5, [][2]int{{0, 1}, {1, 2}}},
		{"no series", 0, 5, nil},
		{"no parallelism", 5, 0, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, writeShardRanges(tc.activeSeries, tc.parallelism))
		})
	}
}

func TestWriteShardRanges_CoversExactlyActiveSeries(t *testing.T) {
	for activeSeries := 1; activeSeries <= 50; activeSeries++ {
		for parallelism := 1; parallelism <= 12; parallelism++ {
			shards := writeShardRanges(activeSeries, parallelism)
			require.LessOrEqual(t, len(shards), parallelism)

			next := 0
			for _, shard := range shards {
				require.Equal(t, next, shard[0], "series=%d parallelism=%d", activeSeries, parallelism)
				require.Greater(t, shard[1], shard[0])
				next = shard[1]
			}
			require.Equal(t, activeSeries, next, "series=%d parallelism=%d", activeSeries, parallelism)
		}
	}
}

type recordingWriteClient struct {
	mtx       sync.Mutex
	instances []string
}

func (r *recordingWriteClient) Store(_ context.Context, compressed []byte, _ int) (remote.WriteResponseStats, error) {
	data, err := snappy.Decode(nil, compressed)
	if err != nil {
		return remote.WriteResponseStats{}, err
	}
	var req prompb.WriteRequest
	if err := proto.Unmarshal(data, &req); err != nil {
		return remote.WriteResponseStats{}, err
	}

	r.mtx.Lock()
	defer r.mtx.Unlock()
	for _, ts := range req.Timeseries {
		for _, l := range ts.Labels {
			if l.Name == "instance" {
				r.instances = append(r.instances, l.Value)
			}
		}
	}
	return remote.WriteResponseStats{}, nil
}

func (r *recordingWriteClient) Name() string     { return "recording" }
func (r *recordingWriteClient) Endpoint() string { return "recording" }

func TestLoadgenRunScrape_DoesNotSendSeriesBeyondShard(t *testing.T) {
	client := &recordingWriteClient{}
	c := &LoadgenCommand{
		batchSize:   100,
		metricName:  "test_metric",
		writeClient: client,
		writeRequestDuration: promauto.With(prometheus.NewRegistry()).NewHistogramVec(prometheus.HistogramOpts{
			Name: "loadgen_write_request_duration_seconds",
		}, []string{"success"}),
	}

	// The shard size is not a multiple of the batch size.
	c.runScrape(0, 250)

	require.Len(t, client.instances, 250)
}
