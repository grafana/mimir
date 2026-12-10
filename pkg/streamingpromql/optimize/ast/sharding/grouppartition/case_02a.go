// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case02a(w window) Case {
	var known, late []storage.Series
	for s := range 250 {
		for svc := range 4 {
			for i := range 3 {
				series := w.counter(lbls("__name__", "otel_spanmetrics_calls_total", "span_name", fmt.Sprintf("op-%03d", s),
					"service_name", fmt.Sprintf("svc-%d", svc), "instance", fmt.Sprintf("collector-%d", i)), float64(1+(s+svc)%7))
				if s >= 240 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
	}
	for s := range 10 {
		known = append(known, w.counter(lbls("__name__", "otel_spanmetrics_calls_total", "__ignore_usage__", "true", "span_name", fmt.Sprintf("op-%03d", s), "service_name", "svc-0", "instance", "collector-0"), 1))
	}

	return Case{
		ID:    "2a",
		Title: "Wide grouping",
		Query: `sum by (span_name) (rate(otel_spanmetrics_calls_total{__ignore_usage__="", }[4m0s]))`,
		Known: known,
		Late:  late,
	}
}
