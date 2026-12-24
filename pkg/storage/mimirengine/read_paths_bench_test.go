// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/exemplars"
	"github.com/grafana/mimir/pkg/storage/mimirengine/internal/labels"
)

func BenchmarkReadPaths(b *testing.B) {
	b.Run("ranges", func(b *testing.B) {
		for _, stride := range []int{0, 1, 8} {
			b.Run(fmt.Sprint(stride), func(b *testing.B) {
				lists := make([][]string, 8)
				for i := range lists {
					for j := range 8000 {
						lists[i] = append(lists[i], fmt.Sprintf("value_%06d", j*max(1, stride)+i*min(1, stride)))
					}
				}
				for b.Loop() {
					mergeSorted(lists, 0)
				}
			})
		}
	})
	b.Run("exemplars", func(b *testing.B) {
		const n = 65536
		e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: 4, MaxExemplars: n})
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, e.Close()) })
		ex := e.tenantExemplars()
		makeLabels := func(i int) labels.Labels {
			return labels.FromSorted([][2]string{{"__name__", fmt.Sprintf("metric_%d", i%8192)}, {"pod", fmt.Sprint(i)}})
		}
		for i := range n {
			ex.Add(uint64(i), func() labels.Labels { return makeLabels(i) }, exemplars.Exemplar{TimestampMs: 1}, 0)
		}
		q, _ := e.ExemplarQuerier(b.Context())
		selector := []*promlabels.Matcher{eq("__name__", "metric_20")}
		b.Run("metric", func(b *testing.B) {
			for b.Loop() {
				out, err := q.Select(0, 2, selector)
				if err != nil || len(out) != 8 {
					b.Fatal(len(out), err)
				}
			}
		})
		b.Run("churn", func(b *testing.B) {
			i := n
			for b.Loop() {
				ex.Add(uint64(i), func() labels.Labels { return makeLabels(i) }, exemplars.Exemplar{TimestampMs: 1}, 0)
				i++
			}
		})
	})
	b.Run("active", func(b *testing.B) {
		e, err := OpenEngine(b.TempDir(), "synthetic", EngineOptions{Shards: 16})
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, e.Close()) })
		app := e.Appender(b.Context())
		for i := range 20000 {
			ls := promlabels.FromStrings("__name__", "wide", "job", fmt.Sprint(i%10), "cluster", fmt.Sprint(i%200), "pod", fmt.Sprint(i), "region", "west")
			_, err = app.Append(0, ls, 0, 1, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(b, err)
		}
		require.NoError(b, app.Commit())
		m := eq("__name__", "wide")
		for b.Loop() {
			ix := &engineIndex{e: e}
			names, err := ix.LabelNames(b.Context(), m)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for _, name := range names {
				values, err := ix.LabelValues(b.Context(), name, nil, m)
				if err != nil {
					b.Fatal(err)
				}
				for _, v := range values {
					if ok, _ := ix.IsLabelValueActive(b.Context(), name, v); ok {
						count++
					}
				}
			}
			if count != 20212 {
				b.Fatal(count)
			}
		}
	})
	b.Run("cross_metric", func(b *testing.B) {
		var selected []rawSeries
		for i := range 32768 {
			pairs := [][2]string{{"__name__", fmt.Sprintf("metric_%04d", i%2048)}, {"id", fmt.Sprint(i)}}
			for j := range 10 {
				pairs = append(pairs, [2]string{fmt.Sprintf("label_%d", j), "shared_value"})
			}
			selected = append(selected, rawSeries{stored: labels.FromSorted(pairs)})
		}
		r := rand.New(rand.NewPCG(1, 2))
		r.Shuffle(len(selected), func(i, j int) { selected[i], selected[j] = selected[j], selected[i] })
		shuffled := slices.Clone(selected)
		for b.Loop() {
			copy(selected, shuffled)
			sortByLabels(selected)
		}
	})
}

// A slow scheduling interval can admit even a one-series query to the
// selector cache. Measure both paths without depending on the wall clock.
func BenchmarkStreamedSelectionCache(b *testing.B) {
	old := minGeneralBuild
	b.Cleanup(func() { minGeneralBuild = old })
	b.Run("cached", func(b *testing.B) { minGeneralBuild = 0; BenchmarkStreamedSelection(b) })
	b.Run("uncached", func(b *testing.B) { minGeneralBuild = time.Hour; BenchmarkStreamedSelection(b) })
}
