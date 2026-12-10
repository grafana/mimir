// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case01a(w window) Case {
	var known, late []storage.Series
	for _, cluster := range []string{"cluster-a", "cluster-b"} {
		for p := range 120 {
			for c := range 3 {
				for _, le := range []string{"0.1", "1", "10", "100", "+Inf"} {
					s := w.gauge(lbls("__name__", "worker_job_state_duration_seconds_bucket", "cluster", cluster,
						"pod", fmt.Sprintf("worker-%03d", p), "component", fmt.Sprintf("comp-%d", c), "le", le), float64(p+c))
					if p >= 115 {
						late = append(late, s)
					} else {
						known = append(known, s)
					}
				}
			}
		}
	}
	for c := range 3 {
		known = append(known, w.gauge(lbls("__name__", "worker_job_state_duration_seconds_bucket", "cluster", "cluster-a", "component", fmt.Sprintf("comp-%d", c), "le", "+Inf"), 1))
	}

	return Case{
		ID:    "1a",
		Title: "Nested aggregation",
		Query: `count(count without (component) (worker_job_state_duration_seconds_bucket{cluster="cluster-a"}))`,
		Known: known,
		Late:  late,
	}
}
