// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase10a inspects representative query 10a (high-memory sharded instant aggregation).
func TestZZGPCase10a(t *testing.T) {
	var known, late []storage.Series
	for n := range 200 {
		for cpu := range 4 {
			for m, mode := range []string{"idle", "iowait", "steal", "user", "system"} {
				series := gpCounter(gpLabels("__name__", "node_cpu_seconds_total", "job", "node-exporter", "instance", fmt.Sprintf("node-%03d:9100", n),
					"cpu", fmt.Sprint(cpu), "mode", mode), float64(1+(n+cpu+m)%9))
				if n >= 195 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
	}
	for n := range 20 {
		known = append(known, gpCounter(gpLabels("__name__", "node_cpu_seconds_total", "job", "other", "instance", fmt.Sprintf("other-%02d", n), "cpu", "0", "mode", "idle"), 3))
	}

	gpRun(t, gpCase{
		id:    "10a",
		title: "High-memory sharded instant aggregation",
		query: `1 - avg without (cpu) (sum without (mode) (rate(node_cpu_seconds_total{job="node-exporter",mode=~"idle|iowait|steal"}[5m])))`,
		known: known,
		late:  late,
	})
}
