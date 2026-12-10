// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case09a(w window) Case {
	var known, late []storage.Series
	for n := range 200 {
		for cpu := range 4 {
			for m, mode := range []string{"idle", "user", "system"} {
				series := w.counter(lbls("__name__", "node_cpu_seconds_total", "instance", fmt.Sprintf("node-%03d:9100", n), "cpu", fmt.Sprint(cpu), "mode", mode),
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
		known = append(known, w.counter(lbls("__name__", "node_cpu_seconds_total", "agent_hostname", fmt.Sprintf("agent-%d", n), "instance", fmt.Sprintf("agent-node-%d", n), "cpu", "0", "mode", "idle"), 10))
	}

	return Case{
		ID:    "9a",
		Title: "Fine-step ranges with empty host-label matchers",
		Query: `(1 - avg(rate(node_cpu_seconds_total{agent_hostname=~"",mode="idle"}[5m])) by (instance))*100`,
		Known: known,
		Late:  late,
	}
}
