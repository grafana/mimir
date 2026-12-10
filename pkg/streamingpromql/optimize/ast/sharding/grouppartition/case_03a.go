// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"fmt"

	"github.com/prometheus/prometheus/storage"
)

func case03a(w window) Case {
	var known, late []storage.Series
	resources := []string{"SecurityAgentClient"}
	for r := range 30 {
		resources = append(resources, fmt.Sprintf("service-%02d", r))
	}
	for h := range 150 {
		host := fmt.Sprintf("host-%03d", h)
		for r, resource := range resources {
			for _, env := range []string{"prod", "dev"} {
				series := w.gauge(lbls("__name__", "inventory_service_state", "instance", host, "resource_name", resource, "env", env), float64((h+r)%10))
				if r >= 29 {
					late = append(late, series)
				} else {
					known = append(known, series)
				}
			}
		}
		if h%3 != 0 {
			os := "Microsoft Windows Server 2019"
			if h%3 == 2 {
				os = "Linux"
			}
			for agent := range 2 {
				known = append(known, w.gauge(lbls("__name__", "security_agent_host_info", "ci", host, "ci_os", os, "agent", fmt.Sprintf("agent-%d", agent)), 1))
			}
		}
	}

	return Case{
		ID:    "3a",
		Title: "Metadata joins",
		Query: `avg by (ci, resource_name) (
  label_replace(
    inventory_service_state{instance=~".+", resource_name!~"(?i).*securityagent.*", env="prod"},
    "ci", "$1", "instance", "(.*)"
  )
  * on (ci) group_left()
  max by (ci) (security_agent_host_info{ci_os=~".*indows.*"})
) < 7`,
		Known: known,
		Late:  late,
	}
}
