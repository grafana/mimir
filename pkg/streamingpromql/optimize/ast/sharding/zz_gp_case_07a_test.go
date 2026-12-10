// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase07a inspects representative query 7a (generated expressions and repeated branches).
func TestZZGPCase07a(t *testing.T) {
	var known, late []storage.Series
	for g := range 150 {
		// Groups have 14, 21 or 9 recording-rule series; only the first two kinds survive the filters.
		n := []int{14, 21, 9}[g%3]
		for i := range n {
			series := gpGauge(gpLabels("__name__", fmt.Sprintf("slo:metric_%02d", i), "sloth_id", fmt.Sprintf("sloth-%03d", g),
				"sloth_slo", fmt.Sprintf("slo-%03d", g), "owner_id", fmt.Sprintf("owner-%03d", g/2), "technical_service", fmt.Sprintf("tech-svc-%d", g%10)), 1)
			if g >= 145 {
				late = append(late, series)
			} else {
				known = append(known, series)
			}
		}
		known = append(known, gpGauge(gpLabels("__name__", "other_metric", "sloth_id", fmt.Sprintf("sloth-%03d", g)), 1))
	}

	gpRun(t, gpCase{
		id:    "7a",
		title: "Generated expressions and repeated branches",
		query: `count by (owner_id, sloth_id, sloth_slo, technical_service) ({__name__ =~ "slo:.+"}) == 14 or count by (owner_id, sloth_id, sloth_slo, technical_service) ({__name__ =~ "slo:.+"}) == 21`,
		known: known,
		late:  late,
	})
}
