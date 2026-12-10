// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase02a inspects representative query 2a (wide grouping).
func TestZZGPCase02a(t *testing.T) {
	var known, late []storage.Series
	for s := range 250 {
		for svc := range 4 {
			for i := range 3 {
				series := gpCounter(gpLabels("__name__", "otel_spanmetrics_calls_total", "span_name", fmt.Sprintf("op-%03d", s),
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
		known = append(known, gpCounter(gpLabels("__name__", "otel_spanmetrics_calls_total", "__ignore_usage__", "true", "span_name", fmt.Sprintf("op-%03d", s), "service_name", "svc-0", "instance", "collector-0"), 1))
	}

	gpRun(t, gpCase{
		id:    "2a",
		title: "Wide grouping",
		query: `sum by (span_name) (rate(otel_spanmetrics_calls_total{__ignore_usage__="", }[4m0s]))`,
		known: known,
		late:  late,
	})
}
