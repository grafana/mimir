// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase11a inspects representative query 11a (repeated histogram range requests).
func TestZZGPCase11a(t *testing.T) {
	les := []string{"0.1", "0.5", "1", "+Inf"}
	cdf := []float64{0.3, 0.7, 0.95, 1}
	spans := []string{"GET /ready", "GET /metrics", "/health"}
	for s := range 150 {
		spans = append(spans, fmt.Sprintf("GET /api/op-%03d", s))
	}
	var known, late []storage.Series
	for i, span := range spans {
		for _, source := range []string{"tempo", "other-generator"} {
			for _, service := range []string{"web-frontend", "web-batch"} {
				base := []string{"span_kind", "SPAN_KIND_SERVER", "source", source, "service", service, "span_name", span}
				var series []storage.Series
				for j, le := range les {
					series = append(series, gpCounter(gpLabels(append([]string{"__name__", "traces_spanmetrics_latency_bucket", "le", le}, base...)...), float64(1+i%4)*cdf[j]))
				}
				if i >= len(spans)-5 {
					late = append(late, series...)
				} else {
					known = append(known, series...)
				}
			}
		}
	}
	// Native histograms for a disjoint set of span names, so that the "or" adds them.
	for s := range 50 {
		series := gpNativeHistogram(gpLabels("__name__", "traces_spanmetrics_latency", "span_kind", "SPAN_KIND_SERVER", "source", "tempo",
			"service", "web-frontend", "span_name", fmt.Sprintf("GET /api/native-%03d", s)), float64(1+s%3))
		if s >= 47 {
			late = append(late, series)
		} else {
			known = append(known, series)
		}
	}

	gpRun(t, gpCase{
		id:    "11a",
		title: "Repeated histogram range requests with truncated parameters",
		query: `histogram_quantile(0.9, sum by(le,span_name) (rate(traces_spanmetrics_latency_bucket{span_kind="SPAN_KIND_SERVER", source=~"(tempo|metrics-generator)", service="web-frontend", span_name!="HTTP GET - debug_pprof", span_name!="HTTP GET - metrics", span_name!="HTTP GET - ready", span_name!="GET /ready", span_name!="GET /metrics", span_name!="GET /livez", span_name!="GET /debug/pprof", span_name!="/ready", span_name!="/metrics", span_name!="/health", span_name!="/debug/pprof", span_name!="grpc.health.v1.Health/Check", span_name!="pluginv2.Diagnostics/CheckHealth", span_name!="pluginv2.Diagnostics/CollectMetrics", span_name!="GET /actuator/health", span_name!="GET /actuator/metrics", span_name!="GET /actuator/prometheus"}[300s])))                or histogram_quantile(0.9, sum by(span_name) (rate(traces_spanmetrics_latency{span_kind="SPAN_KIND_SERVER", source=~"(tempo|metrics-generator)", service="web-frontend", span_name!="HTTP GET - debug_pprof", span_name!="HTTP GET - metrics", span_name!="HTTP GET - ready", span_name!="GET /ready", span_name!="GET /metrics", span_name!="GET /livez", span_name!="GET /debug/pprof", span_name!="/ready", span_name!="/metrics", span_name!="/health", span_name!="/debug/pprof", span_name!="grpc.health.v1.Health/Check", span_name!="pluginv2.Diagnostics/CheckHealth", span_name!="pluginv2.Diagnostics/CollectMetrics", span_name!="GET /actuator/health", span_name!="GET /actuator/metrics", span_name!="GET /actuator/prometheus"}[300s])))`,
		known: known,
		late:  late,
	})
}
