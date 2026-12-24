// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// Each metric has few labels, but their union is wide and repeated across shards.
func BenchmarkLabelNamesWide(b *testing.B) {
	const hour = int64(3600000)
	e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: 32, TimelyCompaction: true})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	const metrics = 256
	for _, ts := range []int64{0, hour, 3 * hour, 5 * hour, 6 * hour} {
		app := e.Appender(b.Context())
		for n := range 32768 {
			metric := n % metrics
			ls := promlabels.FromStrings("__name__", fmt.Sprintf("metric_%d", metric), "pod", fmt.Sprint(n), "job", fmt.Sprint(n%8), fmt.Sprintf("dim_%d", 2*metric), "a", fmt.Sprintf("dim_%d", 2*metric+1), "b")
			_, err = app.Append(0, ls, 0, ts, 1, nil, nil, storage.AppendV2Options{})
			if err != nil {
				b.Fatal(err)
			}
		}
		require.NoError(b, app.Commit())
		require.NoError(b, e.Compact(b.Context()))
	}
	const all = 2*metrics + 3
	for _, tc := range []struct {
		name       string
		start, end int64
		count      int
	}{
		{"unfiltered-recent", 6*hour - 300000, 6 * hour, all},
		{"unfiltered-history", 0, 6 * hour, all},
		{"oldest", 0, 300000, all},
		{"metric", 6*hour - 300000, 6 * hour, 5},
		{"cross-metric", 0, 6 * hour, 2*metrics/8 + 3},
	} {
		b.Run(tc.name, func(b *testing.B) {
			selectors := make([][]*promlabels.Matcher, metrics)
			for i := range selectors {
				switch tc.name {
				case "metric":
					selectors[i] = []*promlabels.Matcher{eq("__name__", fmt.Sprintf("metric_%d", i))}
				case "cross-metric":
					selectors[i] = []*promlabels.Matcher{eq("job", fmt.Sprint(i%8))}
				}
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				q, err := e.Querier(tc.start, tc.end)
				if err != nil {
					b.Fatal(err)
				}
				names, _, err := q.LabelNames(b.Context(), nil, selectors[i%metrics]...)
				if err != nil || len(names) != tc.count {
					b.Fatalf("got %d names, want %d, err %v", len(names), tc.count, err)
				}
				if err = q.Close(); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}
