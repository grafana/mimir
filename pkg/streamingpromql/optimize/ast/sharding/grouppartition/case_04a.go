// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case04a(w window) Case {
	var known, late []storage.Series
	for c := range 400 {
		for i := range 3 {
			// Distinct values per correlation ID so that topk has no ties.
			v := float64(1000 + (c*7919+i*104729)%5_000_000)
			series := w.gauge(lbls("__name__", "rules_engine_latency_1m", "CORRELATION_ID", fmt.Sprintf("corr-%04d", c), "instance", fmt.Sprintf("rules-%d", i)), v)
			if c >= 390 {
				late = append(late, series)
			} else {
				known = append(known, series)
			}
		}
	}

	return Case{
		ID:    "4a",
		Title: "Grouped or late top-k",
		Query: `topk(50,max by (CORRELATION_ID) (max_over_time(rules_engine_latency_1m[345599s]) < 3600000) > 5000) / 1000`,
		Known: known,
		Late:  late,
	}
}
