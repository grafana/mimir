// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase08b inspects representative query 8b (raw range vectors).
func TestZZGPCase08b(t *testing.T) {
	var known []storage.Series
	for _, account := range []string{"123456789012", "210987654321"} {
		for i := range 20 {
			known = append(known, gpGauge(gpLabels("__name__", "aws_ec2_cpuutilization_average", "account_id", account, "instance_id", fmt.Sprintf("i-%04d", i)), float64(i)))
		}
	}

	gpRun(t, gpCase{
		id:    "8b",
		title: "Bare selectors and raw range vectors",
		query: `{account_id="123456789012"}[31d]`,
		known: known,
	})
}
