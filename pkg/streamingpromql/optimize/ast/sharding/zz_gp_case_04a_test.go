// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase04a inspects representative query 4a (grouped or late top-k).
func TestZZGPCase04a(t *testing.T) {
	var known, late []storage.Series
	for c := range 400 {
		for i := range 3 {
			// Distinct values per correlation ID so that topk has no ties.
			v := float64(1000 + (c*7919+i*104729)%5_000_000)
			series := gpGauge(gpLabels("__name__", "rules_engine_latency_1m", "CORRELATION_ID", fmt.Sprintf("corr-%04d", c), "instance", fmt.Sprintf("rules-%d", i)), v)
			if c >= 390 {
				late = append(late, series)
			} else {
				known = append(known, series)
			}
		}
	}

	gpRun(t, gpCase{
		id:    "4a",
		title: "Grouped or late top-k",
		query: `topk(50,max by (CORRELATION_ID) (max_over_time(rules_engine_latency_1m[345599s]) < 3600000) > 5000) / 1000`,
		known: known,
		late:  late,
	})
}
