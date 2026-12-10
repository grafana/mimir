// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case08a(w window) Case {
	var known []storage.Series
	for s := range 50 {
		for i := range 10 {
			for _, state := range []string{"running", "stopped"} {
				v := 0.0
				if ((s+i)%2 == 0) == (state == "running") {
					v = 1
				}
				known = append(known, w.gauge(lbls("__name__", "windows_service_state", "name", fmt.Sprintf("svc-%02d", s), "instance", fmt.Sprintf("win-%d", i), "state", state), v))
			}
		}
	}

	return Case{
		ID:    "8a",
		Title: "Bare selectors and raw range vectors",
		Query: `windows_service_state{

}`,
		Known: known,
	}
}
