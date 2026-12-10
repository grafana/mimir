// SPDX-License-Identifier: AGPL-3.0-only

package sharding

import (
	"fmt"
	"testing"

	"github.com/prometheus/prometheus/storage"
)

// TestZZGPCase12a inspects representative query 12a (wide instant results with pod-label joins).
func TestZZGPCase12a(t *testing.T) {
	var known, late []storage.Series
	for _, cluster := range []string{"eu-1", "eu-2", "us-1"} {
		for ns := range 5 {
			for p := range 40 {
				idx := ns*40 + p
				pod := fmt.Sprintf("pod-%03d", idx)
				common := []string{"cluster", cluster, "namespace", fmt.Sprintf("ns-%d", ns), "pod", pod, "env", "prod", "metricsource", "openshift"}
				var series []storage.Series
				for c := range 2 {
					series = append(series, gpGauge(gpLabels(append([]string{"__name__", "container_memory_rss", "image", "registry/app:1", "job", "kubelet", "container", fmt.Sprintf("c-%d", c)}, common...)...), float64(1000+idx*10+c)))
				}
				// cAdvisor pod-level series without image are excluded by image!="".
				series = append(series, gpGauge(gpLabels(append([]string{"__name__", "container_memory_rss", "job", "kubelet"}, common...)...), 1))
				series = append(series, gpGauge(gpLabels(append([]string{"__name__", "kube_pod_info", "node", fmt.Sprintf("node-%02d", idx%15)}, common...)...), 1))
				if idx >= 195 {
					late = append(late, series...)
				} else {
					known = append(known, series...)
				}
			}
		}
	}

	gpRun(t, gpCase{
		id:    "12a",
		title: "Wide instant results with pod-label joins",
		query: `container_memory_rss{cluster=~"eu.*",env="prod",image!="",job!="",metricsource="openshift"} * on (cluster, namespace, pod, env, metricsource) group_left (node) topk by (cluster, namespace, pod, env, metricsource) (1, max by (cluster, namespace, pod, node, env, metricsource) (kube_pod_info{cluster=~"eu.*",env="prod",metricsource="openshift",node!=""}))`,
		known: known,
		late:  late,
	})
}
