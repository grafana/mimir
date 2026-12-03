// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A native histogram that is both invalid and older than the appendable window is rejected as invalid, like
// Prometheus's head appender, which validates it before its bounds: the ingester reports it as an invalid native
// histogram, not as a sample too old.
func TestEngineInvalidHistogramOutOfBoundsMatchesPrometheus(t *testing.T) {
	const hour = int64(3_600_000)
	base := 10 * hour
	invalid := map[string]func() (*histogram.Histogram, *histogram.FloatHistogram){
		"count mismatch": func() (*histogram.Histogram, *histogram.FloatHistogram) {
			return &histogram.Histogram{Count: 5, Sum: 1, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{3}}, nil
		},
		"spans and buckets mismatch": func() (*histogram.Histogram, *histogram.FloatHistogram) {
			return &histogram.Histogram{Count: 3, Sum: 1, PositiveSpans: []histogram.Span{{Offset: 0, Length: 2}}, PositiveBuckets: []int64{3}}, nil
		},
		"negative float bucket": func() (*histogram.Histogram, *histogram.FloatHistogram) {
			return nil, &histogram.FloatHistogram{Count: 1, Sum: 1, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []float64{-1}}
		},
	}
	for _, oooWindow := range []int64{0, hour} {
		for name, histogramOf := range invalid {
			t.Run(fmt.Sprintf("%s, out-of-order window %d", name, oooWindow), func(t *testing.T) {
				ctx := context.Background()
				opts := differentialOptions{oooWindowMs: oooWindow}
				engine := openEngine(t, t.TempDir(), opts, nil)
				t.Cleanup(func() { require.NoError(t, engine.Close()) })
				reference := openPrometheus(t, t.TempDir(), opts, nil)
				t.Cleanup(func() { require.NoError(t, reference.db.Close()) })
				lset := promlabels.FromStrings("__name__", "metric")
				var errs [2]string
				for side, head := range [2]headUnderTest{reference, engine} {
					app := head.Appender(ctx)
					for _, ts := range []int64{base, base + 3*hour} {
						_, err := app.Append(0, lset, 0, ts, 1, nil, nil, storage.AppendV2Options{})
						require.NoError(t, err)
					}
					require.NoError(t, app.Commit())

					app = head.Appender(ctx)
					// Older than the appendable window, and the out-of-order window.
					h, fh := histogramOf()
					_, err := app.Append(0, lset, 0, base, 0, h, fh, storage.AppendV2Options{})
					errs[side] = fmt.Sprint(err)
					require.NoError(t, app.Rollback())
				}
				assert.Equal(t, errs[0], errs[1], "the error of an invalid histogram older than the appendable window")
			})
		}
	}
}
