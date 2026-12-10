// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase09a inspects representative query 9a (fine-step ranges with empty host-label matchers).
func TestZZGPCase09a(t *testing.T) {
	var known, late []storage.Series
	for n := range 200 {
		for cpu := range 4 {
			for m, mode := range []string{"idle", "user", "system"} {
				series := gpCounter(gpLabels("__name__", "node_cpu_seconds_total", "instance", fmt.Sprintf("node-%03d:9100", n), "cpu", fmt.Sprint(cpu), "mode", mode),
					float64(5+(n+cpu+m)%20))
				if n >= 195 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
	}
	for n := range 10 {
		known = append(known, gpCounter(gpLabels("__name__", "node_cpu_seconds_total", "agent_hostname", fmt.Sprintf("agent-%d", n), "instance", fmt.Sprintf("agent-node-%d", n), "cpu", "0", "mode", "idle"), 10))
	}

	gpRun(t, gpCase{
		id:    "9a",
		title: "Fine-step ranges with empty host-label matchers",
		query: `(1 - avg(rate(node_cpu_seconds_total{agent_hostname=~"",mode="idle"}[5m])) by (instance))*100`,
		known: known,
		late:  late,
	})
}
