// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case07a(w window) Case {
	var known, late []storage.Series
	for g := range 150 {
		// Groups have 14, 21 or 9 recording-rule series; only the first two kinds survive the filters.
		n := []int{14, 21, 9}[g%3]
		for i := range n {
			series := w.gauge(lbls("__name__", fmt.Sprintf("slo:metric_%02d", i), "sloth_id", fmt.Sprintf("sloth-%03d", g),
				"sloth_slo", fmt.Sprintf("slo-%03d", g), "owner_id", fmt.Sprintf("owner-%03d", g/2), "technical_service", fmt.Sprintf("tech-svc-%d", g%10)), 1)
			if g >= 145 {
				late = append(late, series)
			} else {
				known = append(known, series)
			}
		}
		known = append(known, w.gauge(lbls("__name__", "other_metric", "sloth_id", fmt.Sprintf("sloth-%03d", g)), 1))
	}

	return Case{
		ID:    "7a",
		Title: "Generated expressions and repeated branches",
		Query: `count by (owner_id, sloth_id, sloth_slo, technical_service) ({__name__ =~ "slo:.+"}) == 14 or count by (owner_id, sloth_id, sloth_slo, technical_service) ({__name__ =~ "slo:.+"}) == 21`,
		Known: known,
		Late:  late,
	}
}
