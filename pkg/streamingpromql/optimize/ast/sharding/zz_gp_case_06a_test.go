// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase06a inspects representative query 6a (long lookbacks and dense subqueries).
func TestZZGPCase06a(t *testing.T) {
	subtypes := []string{"heartbeat_event", "debug_event", "trace_event_v2"}
	for s := range 30 {
		subtypes = append(subtypes, fmt.Sprintf("subtype-%02d", s))
	}
	var known, late []storage.Series
	for i, subtype := range subtypes {
		for pt := range 2 {
			for k, svc := range []string{"converter-app", "matcher-app-a", "matcher-app-b"} {
				series := gpWave(gpLabels("__name__", "queue_message_consume_success", "payload_subtype", subtype,
					"payload_type", fmt.Sprintf("type-%d", pt), "app", svc), int64(i*3+pt+k), 13)
				if i >= len(subtypes)-2 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
	}

	gpRun(t, gpCase{
		id:    "6a",
		title: "Long lookbacks and dense subqueries",
		query: `min_over_time(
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
		known: known,
		late:  late,
	})
}
