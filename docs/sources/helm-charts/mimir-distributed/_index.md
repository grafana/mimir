---
title: "Grafana mimir-distributed Helm chart documentation"
menuTitle: "Grafana mimir-distributed Helm chart"
description: "Technical documentation for the mimir-distributed Helm chart"
weight: 1
keywords:
  - Grafana Mimir
  - Grafana metrics
cascade:
  MIMIR_VERSION: "v3.3.x"
  ALLOY_VERSION: "latest"
---

# Grafana mimir-distributed Helm chart documentation

The mimir-distributed Helm chart allows you to install, configure, and upgrade [Grafana Mimir](https://grafana.com/docs/mimir/<MIMIR_VERSION>/) within a Kubernetes cluster.

{{< admonition type="note" >}}
Version 6.3 is the last release of the `mimir-distributed` Helm chart from the Grafana Mimir team. Future development of the chart moves to [grafana-community/helm-charts](https://github.com/grafana-community/helm-charts). For details, refer to [grafana/mimir#17112](https://github.com/grafana/mimir/issues/17112).
{{< /admonition >}}

{{< section menuTitle="true" >}}

To learn more about Helm, refer to the [Helm home page](https://helm.sh/).
