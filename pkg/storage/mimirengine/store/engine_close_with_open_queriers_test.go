// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"math"
	"runtime/debug"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/chunks"
)

// A querier's chunks point into the chunk files: closing the engine while a querier still reads them, as an ingester
// that closes its tenants while a query streams their chunks does, must leave them mapped until the querier is closed.
func TestEngineCloseKeepsTheChunkFilesOfOpenQueriersMapped(t *testing.T) {
	e, err := OpenEngine(t.TempDir(), "user", EngineOptions{Shards: 1})
	require.NoError(t, err)
	series := promlabels.FromStrings("__name__", "metric", "n", "0")
	for ts := int64(0); ts < 2*time.Hour.Milliseconds(); ts += 15 * time.Second.Milliseconds() {
		app := e.Appender(context.Background())
		_, err := app.Append(0, series, 0, ts, float64(ts), nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
	}

	q, err := e.ChunkQuerier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	selected, err := q.(*engineChunkQuerier).SelectStreamed(nil, promlabels.MustNewMatcher(promlabels.MatchEqual, "n", "0"))
	require.NoError(t, err)
	require.Len(t, selected, 1)
	diskBacked := 0
	for _, c := range selected[0].Chunks {
		if c.DiskBacked {
			diskBacked++
		}
	}
	require.Greater(t, diskBacked, 0, "the querier has chunks in the mapped chunk files")
	// A read of an unmapped chunk file faults, which would kill the test binary.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	decode := func() (times []int64, err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("reading the querier's chunks: %v", r)
			}
		}()
		for _, c := range selected[0].Chunks {
			samples, err := chunks.Decode(c.Encoding, c.Data)
			if err != nil {
				return nil, err
			}
			for _, s := range samples {
				times = append(times, s.T)
			}
		}
		return times, nil
	}
	before, err := decode()
	require.NoError(t, err)

	require.NoError(t, e.Close())
	after, err := decode()
	require.NoError(t, err, "the querier's chunks after the engine closed")
	require.Equal(t, before, after)
	require.NoError(t, q.Close())
}
