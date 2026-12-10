// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case06a(w window) Case {
	subtypes := []string{"heartbeat_event", "debug_event", "trace_event_v2"}
	for s := range 30 {
		subtypes = append(subtypes, fmt.Sprintf("subtype-%02d", s))
	}
	var known, late []storage.Series
	for i, subtype := range subtypes {
		for pt := range 2 {
			for k, svc := range []string{"converter-app", "matcher-app-a", "matcher-app-b"} {
				series := w.wave(lbls("__name__", "queue_message_consume_success", "payload_subtype", subtype,
					"payload_type", fmt.Sprintf("type-%d", pt), "app", svc), int64(i*3+pt+k), 13)
				if i >= len(subtypes)-2 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
	}

	return Case{
		ID:    "6a",
		Title: "Long lookbacks and dense subqueries",
		Query: `min_over_time(
  (
    sum by(payload_subtype, payload_type) (
      avg_over_time(
        queue_message_consume_success{payload_subtype!="heartbeat_event", payload_subtype!="debug_event", payload_subtype!~"trace_event.*", app="converter-app"}[1s]
      )
    )
    -
    sum by(payload_subtype, payload_type) (
      avg_over_time(
        queue_message_consume_success{payload_subtype!="heartbeat_event", payload_subtype!="debug_event", payload_subtype!~"trace_event.*", app=~"matcher-app.*"}[1s]
      )
    )
  )[1d:1s]
)`,
		Known: known,
		Late:  late,
	}
}
