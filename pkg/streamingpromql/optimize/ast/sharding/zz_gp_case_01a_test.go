// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase01a inspects representative query 1a (nested aggregation).
func TestZZGPCase01a(t *testing.T) {
	var known, late []storage.Series
	for _, cluster := range []string{"cluster-a", "cluster-b"} {
		for p := range 120 {
			for c := range 3 {
				for _, le := range []string{"0.1", "1", "10", "100", "+Inf"} {
					s := gpGauge(gpLabels("__name__", "worker_job_state_duration_seconds_bucket", "cluster", cluster,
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
		known = append(known, gpGauge(gpLabels("__name__", "worker_job_state_duration_seconds_bucket", "cluster", "cluster-a", "component", fmt.Sprintf("comp-%d", c), "le", "+Inf"), 1))
	}

	gpRun(t, gpCase{
		id:    "1a",
		title: "Nested aggregation",
		query: `count(count without (component) (worker_job_state_duration_seconds_bucket{cluster="cluster-a"}))`,
		known: known,
		late:  late,
	})
}
