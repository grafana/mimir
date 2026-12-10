// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase08a inspects representative query 8a (bare selectors).
func TestZZGPCase08a(t *testing.T) {
	var known []storage.Series
	for s := range 50 {
		for i := range 10 {
			for _, state := range []string{"running", "stopped"} {
				v := 0.0
				if (s+i)%2 == 0 == (state == "running") {
					v = 1
				}
				known = append(known, gpGauge(gpLabels("__name__", "windows_service_state", "name", fmt.Sprintf("svc-%02d", s), "instance", fmt.Sprintf("win-%d", i), "state", state), v))
			}
		}
	}

	gpRun(t, gpCase{
		id:    "8a",
		title: "Bare selectors and raw range vectors",
		query: `windows_service_state{

}`,
		known: known,
	})
}
