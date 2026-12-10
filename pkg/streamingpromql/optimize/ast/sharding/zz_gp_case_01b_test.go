// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase01b inspects representative query 1b (nested aggregation).
func TestZZGPCase01b(t *testing.T) {
	var known, late []storage.Series
	for _, env := range []string{"prod", "dev"} {
		for _, svc := range []string{"rest-proxy", "billing"} {
			for p := range 5 {
				for s := range 150 {
					for _, code := range []string{"STATUS_CODE_OK", "STATUS_CODE_ERROR"} {
						series := gpCounter(gpLabels("__name__", "traces_span_metrics_calls_total", "metric_source", "spanmetrics", "env", env,
							"service_name", svc, "pod", fmt.Sprintf("rest-proxy-%d", p), "span_name", fmt.Sprintf("span-%03d", s), "status_code", code), float64(1+s%5))
						if s >= 145 {
							late = append(late, series)
						} else {
							known = append(known, series)
						}
					}
				}
			}
		}
	}
	for s := range 3 {
		known = append(known, gpCounter(gpLabels("__name__", "traces_span_metrics_calls_total", "metric_source", "spanmetrics", "env", "prod",
			"service_name", "rest-proxy", "span_name", fmt.Sprintf("span-%03d", s), "status_code", "STATUS_CODE_OK"), 1))
	}

	gpRun(t, gpCase{
		id:    "1b",
		title: "Nested aggregation",
		query: `count(sum without(pod)(count_over_time(traces_span_metrics_calls_total{metric_source="spanmetrics",env="prod",service_name="rest-proxy",pod!=""}[1h])))`,
		known: known,
		late:  late,
	})
}
