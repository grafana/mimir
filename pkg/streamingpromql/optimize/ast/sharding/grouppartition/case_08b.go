// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case08b(w window) Case {
	var known []storage.Series
	for _, account := range []string{"123456789012", "210987654321"} {
		for i := range 20 {
			known = append(known, w.gauge(lbls("__name__", "aws_ec2_cpuutilization_average", "account_id", account, "instance_id", fmt.Sprintf("i-%04d", i)), float64(i)))
		}
	}

	return Case{
		ID:    "8b",
		Title: "Bare selectors and raw range vectors",
		Query: `{account_id="123456789012"}[31d]`,
		Known: known,
	}
}
