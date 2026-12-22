// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"fmt"
	"testing"
	"time"

	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

// discardCost is a cost attribution that keeps nothing.
type discardCost struct{}

func (discardCost) Increment(promlabels.Labels, time.Time, int) {}
func (discardCost) Decrement(promlabels.Labels, int)            {}

// BenchmarkEngineActiveSeriesPass times the ingester's periodic active series pass with cost attribution, and how
// long it holds the shards' write locks, which the appends and the queries behind them wait for.
func BenchmarkEngineActiveSeriesPass(b *testing.B) {
	const series = 200_000
	for _, changed := range []int{0, 1} {
		b.Run(fmt.Sprintf("changed=%d%%", changed), func(b *testing.B) {
			engine, err := OpenEngine(b.TempDir(), "tenant", EngineOptions{Shards: 16, SecondaryHashFunction: secondaryHash})
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, engine.Close()) })
			engine.SetActiveTrackers(ActiveTrackers{Count: 4, Match: func(lset promlabels.Labels) []uint16 {
				return []uint16{uint16(len(lset.Get("namespace")) % 4)}
			}})
			app := engine.Appender(context.Background())
			ingested := make([][]IngestedSeries, 100)
			for n := range series {
				ref, err := app.Append(0, realisticLabels(n), 0, 0, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(b, err)
				ingested[n%100] = append(ingested[n%100], IngestedSeries{Ref: ref, HistogramBuckets: -1})
			}
			require.NoError(b, app.Commit())
			// A hundredth of the series per second, so that moving the cutoff by one flips that many.
			for at, refs := range ingested {
				engine.MarkIngested(refs, int64(at+1)*1000, false)
			}
			engine.SetCostAttribution(discardCost{})
			engine.ActiveSeries(2000)
			engine.ActiveSeries(1000)

			SetLockObserver(discardLockObserver{})
			b.Cleanup(func() { SetLockObserver(nil) })
			// The pass's own holds: the engine's background work holds the shards' locks too.
			writeHeld := func() (held time.Duration) {
				LockTotals(func(phase string, _ int64, h, _ time.Duration) {
					if phase == "active_series" || phase == "cost_attribution" {
						held += h
					}
				})
				return held
			}
			before := writeHeld()
			b.ResetTimer()
			for i := range b.N {
				cutoff := int64(1000)
				if changed > 0 && i%2 == 0 {
					cutoff = 2000
				}
				engine.ActiveSeries(cutoff)
			}
			b.StopTimer()
			b.ReportMetric(float64(writeHeld()-before)/float64(b.N), "write-held-ns/op")
		})
	}
}
