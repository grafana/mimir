// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase05a inspects representative query 5a (histogram aggregation and quantiles).
func TestZZGPCase05a(t *testing.T) {
	les := []string{"0.1", "0.5", "1", "2", "5", "+Inf"}
	// Cumulative bucket shares per version class: p95 lands below 1, in (2, 5], and in (1, 2].
	cdfs := [][]float64{
		{0.5, 0.97, 1, 1, 1, 1},
		{0.1, 0.3, 0.6, 0.9, 0.99, 1},
		{0.2, 0.5, 0.8, 0.96, 1, 1},
	}
	var known, late []storage.Series
	for v := range 120 {
		for p := range 3 {
			for j, le := range les {
				for _, span := range []string{"GET /api/v2/items/{id}/details", "GET /api/v2/items"} {
					series := gpCounter(gpLabels("__name__", "duration_seconds", "env", "production", "service_name", "search.http-svc",
						"span_kind", "SPAN_KIND_SERVER", "span_name", span, "version", fmt.Sprintf("v%03d", v), "pod", fmt.Sprintf("search-%d", p), "le", le),
						10*cdfs[v%3][j])
					if v >= 115 {
						late = append(late, series)
					} else {
						known = append(known, series)
					}
				}
			}
		}
	}

	gpRun(t, gpCase{
		id:    "5a",
		title: "Histogram aggregation and quantiles",
		query: `histogram_quantile(0.95, sum by (le, version) (rate(duration_seconds{env="production",service_name="search.http-svc",span_kind="SPAN_KIND_SERVER",span_name="GET /api/v2/items/{id}/details"}[10m]))) > 1`,
		known: known,
		late:  late,
	})
}
