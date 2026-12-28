// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"fmt"
	"slices"
	"testing"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

const (
	labelCrawlFamilies       = 500
	labelCrawlLabelsByFamily = 4
)

// A metadata client walks every label name of a tenant, asking each one's values over short windows without matchers:
// far more names than a block keeps value indexes for, each held by a few of the block's series.
func BenchmarkEngineLabelValuesCrawl(b *testing.B) {
	names := labelCrawlNames()
	for _, backend := range benchEngines {
		b.Run(backend, func(b *testing.B) {
			head := labelCrawlHead(b, backend, 50_000)
			for _, tc := range labelCrawlWindows() {
				for _, crawled := range []int{8, 256} {
					b.Run(fmt.Sprintf("%s/names%d", tc.name, crawled), func(b *testing.B) {
						b.ReportAllocs()
						for b.Loop() {
							for _, name := range names[:crawled] {
								q, err := head.Querier(tc.start, tc.end)
								if err != nil {
									b.Fatal(err)
								}
								if _, _, err = q.LabelValues(b.Context(), name, nil); err != nil {
									b.Fatal(err)
								}
								if err = q.Close(); err != nil {
									b.Fatal(err)
								}
							}
						}
					})
				}
				// Labels most series have: over a short window, most of a block's series of each value have no data in
				// it.
				b.Run(tc.name+"/shared", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						for _, name := range []string{"cluster", "__name__"} {
							q, err := head.Querier(tc.start, tc.end)
							if err != nil {
								b.Fatal(err)
							}
							if _, _, err = q.LabelValues(b.Context(), name, &storage.LabelHints{Limit: 10000}); err != nil {
								b.Fatal(err)
							}
							if err = q.Close(); err != nil {
								b.Fatal(err)
							}
						}
					}
				})
			}
		})
	}
}

func TestEngineLabelValuesCrawlMatchesPrometheus(t *testing.T) {
	heads := []headUnderTest{labelCrawlHead(t, "prometheus", 2_000), labelCrawlHead(t, "mimirengine", 2_000)}
	names := labelCrawlNames()
	for _, tc := range labelCrawlWindows() {
		t.Run(tc.name, func(t *testing.T) {
			// Twice, so the second pass reads what the first one left behind.
			for range 2 {
				for _, name := range names[:64] {
					var got [2][]string
					for i, h := range heads {
						q, err := h.Querier(tc.start, tc.end)
						require.NoError(t, err)
						got[i], _, err = q.LabelValues(t.Context(), name, nil)
						require.NoError(t, err)
						require.NoError(t, q.Close())
					}
					require.True(t, slices.Equal(got[0], got[1]), "%s: TSDB: %v; engine: %v", name, got[0], got[1])
				}
			}
		})
	}
}

// labelCrawlNames interleaves the families, so that names next to each other are held by different series.
func labelCrawlNames() []string {
	names := make([]string, 0, labelCrawlFamilies*labelCrawlLabelsByFamily)
	for k := range labelCrawlLabelsByFamily {
		for family := range labelCrawlFamilies {
			names = append(names, fmt.Sprintf("family_%d_label_%d", family, k))
		}
	}
	return names
}

func labelCrawlWindows() []labelRequestCase {
	const hour = int64(3_600_000)
	return []labelRequestCase{
		{name: "history", start: 100 * 60_000, end: 110 * 60_000},
		{name: "recent", start: 6*hour - 10*60_000, end: 6 * hour},
	}
}

// labelCrawlHead is labelRequestHead's generations of pods, each series with the labels of its metric's family.
func labelCrawlHead(t testing.TB, backend string, seriesCount int) headUnderTest {
	const hour = int64(3_600_000)
	var head headUnderTest
	if backend == "prometheus" {
		head = openPrometheus(t, t.TempDir(), differentialOptions{timely: true}, nil)
	} else {
		e, err := OpenEngine(t.TempDir(), "tenant", EngineOptions{Shards: 4, TimelyCompaction: true, IdleEvictionMs: 30 * 60_000, SecondaryHashFunction: secondaryHash})
		require.NoError(t, err)
		head = e
	}
	t.Cleanup(func() { require.NoError(t, head.Close()) })
	builder := promlabels.NewScratchBuilder(4 + labelCrawlLabelsByFamily)
	for generation := range 4 {
		for sample := range 6 {
			app := head.Appender(t.Context())
			for n := range seriesCount {
				family := n % labelCrawlFamilies
				builder.Reset()
				builder.Add("__name__", fmt.Sprintf("metric_%d", family))
				builder.Add("cluster", fmt.Sprintf("cluster-%d", n%20))
				builder.Add("pod", fmt.Sprintf("pod-%d-%d", generation, n))
				for k := range labelCrawlLabelsByFamily {
					// From a handful of values to one of each series.
					cardinality := []int{4, 32, 256, 1 << 30}[k]
					builder.Add(fmt.Sprintf("family_%d_label_%d", family, k), fmt.Sprintf("value-%d", (n/labelCrawlFamilies)%cardinality))
				}
				builder.Sort()
				_, err := app.Append(0, builder.Labels(), 0, int64(generation)*90*60_000+int64(sample)*15*60_000, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
			}
			require.NoError(t, app.Commit())
			require.NoError(t, head.Compact(t.Context()))
		}
	}
	app := head.Appender(t.Context())
	_, err := app.Append(0, promlabels.FromStrings("__name__", "fresh"), 0, 6*hour, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NoError(t, head.Compact(t.Context()))
	return head
}
