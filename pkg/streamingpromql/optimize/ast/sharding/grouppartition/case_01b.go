// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case01b(w window) Case {
	var known, late []storage.Series
	for _, env := range []string{"prod", "dev"} {
		for _, svc := range []string{"rest-proxy", "billing"} {
			for p := range 5 {
				for s := range 150 {
					for _, code := range []string{"STATUS_CODE_OK", "STATUS_CODE_ERROR"} {
						series := w.counter(lbls("__name__", "traces_span_metrics_calls_total", "metric_source", "spanmetrics", "env", env,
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
		known = append(known, w.counter(lbls("__name__", "traces_span_metrics_calls_total", "metric_source", "spanmetrics", "env", "prod",
			"service_name", "rest-proxy", "span_name", fmt.Sprintf("span-%03d", s), "status_code", "STATUS_CODE_OK"), 1))
	}

	return Case{
		ID:    "1b",
		Title: "Nested aggregation",
		Query: `count(sum without(pod)(count_over_time(traces_span_metrics_calls_total{metric_source="spanmetrics",env="prod",service_name="rest-proxy",pod!=""}[1h])))`,
		Known: known,
		Late:  late,
	}
}
