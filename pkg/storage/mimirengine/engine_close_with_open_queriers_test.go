// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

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

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/chunks"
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
	for _, c := range selected[0].Chunks(nil) {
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
		for _, c := range selected[0].Chunks(nil) {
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

// Label lookups read the cold blocks' mapped files: closing the engine while a label querier is open, as an ingester
// that closes its tenants while a label request is served does, must leave them mapped until the querier is closed,
// and a querier asked for after Close is refused.
func TestEngineCloseKeepsTheColdBlocksOfOpenLabelQueriersMapped(t *testing.T) {
	const minute = int64(60_000)
	base := int64(10) * 60 * minute
	e, err := OpenEngine(t.TempDir(), "user", EngineOptions{Shards: 1, IdleEvictionMs: 25 * minute, SecondaryHashFunction: secondaryHash})
	require.NoError(t, err)
	app := e.Appender(context.Background())
	_, err = app.Append(0, promlabels.FromStrings("__name__", "metric", "pod", "idle"), 0, base, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	_, err = app.Append(0, promlabels.FromStrings("__name__", "metric", "pod", "current"), 0, base+35*minute, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NoError(t, e.Compact(context.Background()))
	require.Equal(t, uint64(1), e.NumSeries(), "the idle series is only in a cold block")

	q, err := e.Querier(math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	// A read of an unmapped cold block faults, which would kill the test binary.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	lookup := func() (values []string, err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("looking the label values up: %v", r)
			}
		}()
		values, _, err = q.LabelValues(context.Background(), "pod", nil, promlabels.MustNewMatcher(promlabels.MatchEqual, "__name__", "metric"))
		return values, err
	}
	before, err := lookup()
	require.NoError(t, err)
	require.Equal(t, []string{"current", "idle"}, before)

	require.NoError(t, e.Close())
	after, err := lookup()
	require.NoError(t, err, "the querier's lookups after the engine closed")
	require.Equal(t, before, after)
	require.NoError(t, q.Close())

	_, err = e.Querier(math.MinInt64, math.MaxInt64)
	require.ErrorIs(t, err, errEngineClosed)
}
