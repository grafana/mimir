---
aliases:
  - ../operators-guide/reference-http-api/
description: Use the HTTP API to write and query time-series data, and to operate a Grafana Mimir cluster.
keywords:
  - Mimir API
  - Mimir endpoints
  - Mimir communication
  - Mimir querying
menuTitle: HTTP API
title: Grafana Mimir HTTP API
weight: 120
---

# Grafana Mimir HTTP API

Grafana Mimir exposes an HTTP API that you can use to write and query time series data, and operate the cluster.

This document groups API endpoints by service. Note that the API endpoints are exposed when you run Grafana Mimir in microservices mode and monolithic mode:

- Microservices mode: Each service exposes its own endpoints.
- Monolithic mode: The Grafana Mimir instance exposes all API endpoints.

## Endpoints

{{% responsive-table %}}
| API | Service | Endpoint |
| ------------------------------------------------------------------------------------- | ------------------------------ | ------------------------------------------------------------------------- |
| [Index page](#index-page) | _All services_ | `GET /` |
| [Configuration](#configuration) | _All services_ | `GET /config` |
| [Status Configuration](#status-configuration) | _All services_ | `GET /api/v1/status/config` |
| [Status Flags](#status-flags) | _All services_ | `GET /api/v1/status/flags` |
| [Runtime Configuration](#runtime-configuration) | _All services_ | `GET /runtime_config` |
| [Services' status](#services-status) | _All services_ | `GET /services` |
| [Readiness probe](#readiness-probe) | _All services_ | `GET /ready` |
| [Metrics](#metrics) | _All services_ | `GET /metrics` |
| [Pprof](#pprof) | _All services_ | `GET /debug/pprof` |
| [Fgprof](#fgprof) | _All services_ | `GET /debug/fgprof` |
| [Build information](#build-information) | _All services_ | `GET /api/v1/status/buildinfo` |
| [Memberlist cluster](#memberlist-cluster) | _All services_ | `GET /memberlist` |
| [Get tenant limits](#get-tenant-limits) | _All services_ | `GET /api/v1/user_limits` |
| [Remote write](#remote-write) | Distributor | `POST /api/v1/push` |
| [OTLP](#otlp) | Distributor | `POST /otlp/v1/metrics` |
| [Influx](#influx) | Distributor | `POST /api/v1/push/influx/write` |
| [Tenants stats](#tenants-stats) | Distributor | `GET /distributor/all_user_stats` |
| [HA tracker status](#ha-tracker-status) | Distributor | `GET /distributor/ha_tracker` |
| [Flush blocks](#flush-blocks) | Ingester | `GET,POST /ingester/flush` |
| [Prepare for Shutdown](#prepare-for-shutdown) | Ingester | `GET,POST,DELETE /ingester/prepare-shutdown` |
| [Shutdown](#shutdown) | Ingester | `POST /ingester/shutdown` |
| [Prepare Partition Downscale](#prepare-partition-downscale) | Ingester | `GET,POST,DELETE /ingester/prepare-partition-downscale` |
| [Prepare Instance Ring Downscale](#prepare-instance-ring-downscale) | Ingester | `GET,POST,DELETE /ingester/prepare-instance-ring-downscale` |
| [Ingesters ring status](#ingesters-ring-status) | Distributor,Ingester | `GET /ingester/ring` |
| [Ingester tenants](#ingester-tenants) | Ingester | `GET /ingester/tenants` |
| [Ingester tenant TSDB](#ingester-tenant-tsdb) | Ingester | `GET /ingester/tsdb/{tenant}` |
| [Ingester tenant label churn page](#ingester-tenant-label-churn-page) | Ingester | `GET /ingester/tsdb/{tenant}/label_churn` |
| [Ingester tenant label churn](#ingester-tenant-label-churn) | Ingester | `GET /ingester/tsdb/{tenant}/label_churn.json` |
| [Instant query](#instant-query) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/query` |
| [Range query](#range-query) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/query_range` |
| [Query cost](#query-cost) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/query_cost`, `GET,POST <prometheus-http-prefix>/api/v1/query_range_cost` |
| [Exemplar query](#exemplar-query) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/query_exemplars` |
| [Get series by label matchers](#get-series-by-label-matchers) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/series` |
| [Get active series by selector](#get-active-series-by-selector) | Query-frontend | `GET, POST <prometheus-http-prefix>/api/v1/cardinality/active_series` |
| [Get label names](#get-label-names) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/labels` |
| [Get label values](#get-label-values) | Query-frontend | `GET <prometheus-http-prefix>/api/v1/label/{name}/values` |
| [Search metric names](#search-metric-names) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/search/metric_names` |
| [Search label names](#search-label-names) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/search/label_names` |
| [Search label values](#search-label-values) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/search/label_values` |
| [Search metadata](#search-metadata) | Query-frontend | `GET,POST <prometheus-http-prefix>/api/v1/search/metadata` |
| [Get metric metadata](#get-metric-metadata) | Query-frontend | `GET <prometheus-http-prefix>/api/v1/metadata` |
| [Remote read](#remote-read) | Query-frontend | `POST <prometheus-http-prefix>/api/v1/read` |
| [Label names cardinality](#label-names-cardinality) | Query-frontend | `GET, POST <prometheus-http-prefix>/api/v1/cardinality/label_names` |
| [Label values cardinality](#label-values-cardinality) | Query-frontend | `GET, POST <prometheus-http-prefix>/api/v1/cardinality/label_values` |
| [Build information](#build-information) | Query-frontend, Ruler | `GET <prometheus-http-prefix>/api/v1/status/buildinfo` |
| [Format query](#format-query) | Query-frontend | `GET, POST <prometheus-http-prefix>/api/v1/format_query` |
| [Get tenant ingestion stats](#get-tenant-ingestion-stats) | Querier | `GET /api/v1/user_stats` |
| [Query-scheduler ring status](#query-scheduler-ring-status) | Query-scheduler | `GET /query-scheduler/ring` |
| [Ruler ring status](#ruler-ring-status) | Ruler | `GET /ruler/ring` |
| [Ruler rules ](#ruler-rules) | Ruler | `GET /ruler/rule_groups` |
| [List Prometheus rules](#list-prometheus-rules) | Ruler | `GET <prometheus-http-prefix>/api/v1/rules` |
| [List Prometheus alerts](#list-prometheus-alerts) | Ruler | `GET <prometheus-http-prefix>/api/v1/alerts` |
| [List rule groups](#list-rule-groups) | Ruler | `GET <prometheus-http-prefix>/config/v1/rules` |
| [Get rule groups by namespace](#get-rule-groups-by-namespace) | Ruler | `GET <prometheus-http-prefix>/config/v1/rules/{namespace}` |
| [Get rule group](#get-rule-group) | Ruler | `GET <prometheus-http-prefix>/config/v1/rules/{namespace}/{groupName}` |
| [Set rule group](#set-rule-group) | Ruler | `POST <prometheus-http-prefix>/config/v1/rules/{namespace}` |
| [Delete rule group](#delete-rule-group) | Ruler | `DELETE <prometheus-http-prefix>/config/v1/rules/{namespace}/{groupName}` |
| [Delete namespace](#delete-namespace) | Ruler | `DELETE <prometheus-http-prefix>/config/v1/rules/{namespace}` |
| [Delete tenant configuration](#delete-tenant-configuration) | Ruler | `POST /ruler/delete_tenant_config` |
| [Alertmanager status](#alertmanager-status) | Alertmanager | `GET /multitenant_alertmanager/status` |
| [Alertmanager configs](#alertmanager-configs) | Alertmanager | `GET /multitenant_alertmanager/configs` |
| [Alertmanager ring status](#alertmanager-ring-status) | Alertmanager | `GET /multitenant_alertmanager/ring` |
| [Alertmanager API](#alertmanager-api) | Alertmanager | `GET,POST,DELETE <alertmanager-http-prefix>` |
| [Build Information](#build-information) | Alertmanager | `GET <alertmanager-http-prefix>/api/v1/status/buildinfo` |
| [Alertmanager Delete Tenant Configuration](#alertmanager-delete-tenant-configuration) | Alertmanager | `POST /multitenant_alertmanager/delete_tenant_config` |
| [Get Alertmanager configuration](#get-alertmanager-configuration) | Alertmanager | `GET /api/v1/alerts` |
| [Set Alertmanager configuration](#set-alertmanager-configuration) | Alertmanager | `POST /api/v1/alerts` |
| [Delete Alertmanager configuration](#delete-alertmanager-configuration) | Alertmanager | `DELETE /api/v1/alerts` |
| [Store-gateway ring status](#store-gateway-ring-status) | Store-gateway | `GET /store-gateway/ring` |
| [Store-gateway tenants](#store-gateway-tenants) | Store-gateway | `GET /store-gateway/tenants` |
| [Store-gateway tenant blocks](#store-gateway-tenant-blocks) | Store-gateway | `GET /store-gateway/tenant/{tenant}/blocks` |
| [Prepare for Shutdown](#prepare-for-shutdown) | Store-gateway | `GET,POST,DELETE /store-gateway/prepare-shutdown` |
| [Compactor ring status](#compactor-ring-status) | Compactor | `GET /compactor/ring` |
| [Start block upload](#start-block-upload) | Compactor | `POST /api/v1/upload/block/{block}/start` |
| [Upload block file](#upload-block-file) | Compactor | `POST /api/v1/upload/block/{block}/files?path={path}` |
| [Complete block upload](#complete-block-upload) | Compactor | `POST /api/v1/upload/block/{block}/finish` |
| [Check block upload](#check-block-upload) | Compactor | `GET /api/v1/upload/block/{block}/check` |
| [Tenant delete request](#tenant-delete-request) | Compactor | `POST /compactor/delete_tenant` |
| [Tenant delete status](#tenant-delete-status) | Compactor | `GET /compactor/delete_tenant_status` |
| [Compactor tenants](#compactor-tenants) | Compactor | `GET /compactor/tenants` |
| [Compactor tenant planned jobs](#compactor-tenant-planned-jobs) | Compactor | `GET /compactor/tenant/{tenant}/planned_jobs` |
| [Overrides-exporter ring status](#overrides-exporter-ring-status) | Overrides-exporter | `GET /overrides-exporter/ring` |
{{% /responsive-table %}}

### Path prefixes

The following table provides usage of placeholder path prefixes, for prefixes that are configurable.

| Prefix                       | Default         | CLI flag                         | YAML configuration               |
| ---------------------------- | --------------- | -------------------------------- | -------------------------------- |
| `<prometheus-http-prefix>`   | `/prometheus`   | `-http.prometheus-http-prefix`   | `api > prometheus_http_prefix`   |
| `<alertmanager-http-prefix>` | `/alertmanager` | `-http.alertmanager-http-prefix` | `api > alertmanager_http_prefix` |

### Authentication

Endpoints that require authentication must be called with the `X-Scope-OrgID` HTTP request header specified to the tenant ID.

If you disable multi-tenancy, Grafana Mimir doesn't require any request to include the `X-Scope-OrgID` header.

Multi-tenancy can be enabled and disabled via the `-auth.multitenancy-enabled` flag or its respective YAML configuration option.

For more information about authentication and authorization, refer to [Authentication and Authorization](../../manage/secure/authentication-and-authorization/).

## All services

The following API endpoints are exposed by all services.

### Index page

```
GET /
```

This endpoint displays an index page with links to other web pages exposed by Grafana Mimir.

### Configuration

```
GET /config
```

This endpoint displays the configuration currently applied to Grafana Mimir including default values and settings via CLI flags. This endpoint provides the configuration in YAML format and masks sensitive data.

{{< admonition type="note" >}}
The exported configuration doesn't include the per-tenant overrides.
{{< /admonition >}}

#### Different modes

```
GET /config?mode=diff
```

This endpoint displays the differences between the Grafana Mimir default configuration and the current configuration.

```
GET /config?mode=defaults
```

This endpoint displays the default configuration values.

### Status Configuration

```
GET /api/v1/status/config
```

This endpoint displays empty configuration settings, it exists only to be compatible with the Prometheus `/api/v1/status/config` API.

### Status Flags

```
GET /api/v1/status/flags
```

This endpoint displays empty configuration flags, it exists only to be compatible with the Prometheus `/api/v1/status/flags` API.

### Runtime Configuration

```
GET /runtime_config
```

This endpoint displays the [runtime configuration](../../configure/about-runtime-configuration/) currently applied to Grafana Mimir, in YAML format, including default values.
The endpoint is only available if Grafana Mimir is configured with the `-runtime-config.file` option.

#### Different modes

```
GET /runtime_config?mode=diff
```

This endpoint displays the differences between the Grafana Mimir default runtime configuration and the current runtime configuration.

### Services' status

```
GET /services
```

This endpoint displays a web page with the status of internal Grafana Mimir services.

### Readiness probe

```
GET /ready
```

This endpoint returns 200 when Grafana Mimir is ready to serve traffic.

### Metrics

```
GET /metrics
```

This endpoint returns the metrics for the running Grafana Mimir service in the Prometheus exposition format.

### Pprof

```
GET /debug/pprof/heap
GET /debug/pprof/block
GET /debug/pprof/profile
GET /debug/pprof/trace
GET /debug/pprof/goroutine
GET /debug/pprof/mutex
```

These endpoints return runtime profiling data in the format expected by the pprof visualization tool. There are many things that can be profiled using this endpoint, including heap, trace, goroutine, and so on.

For more information about pprof, refer to [pprof](https://golang.org/pkg/net/http/pprof/).

### Fgprof

```
GET /debug/fgprof
```

This endpoint returns the sampling Go profiling data that you can use to analyze On-CPU and Off-CPU (for example, I/O) time.

For more information about fgprof, refer to [fgprof](https://github.com/felixge/fgprof).

### Build information

```
GET /api/v1/status/buildinfo
GET <prometheus-http-prefix>/api/v1/status/buildinfo
GET <alertmanager-http-prefix>/api/v1/status/buildinfo
```

This endpoint returns in JSON format information about the build and enabled features. The format returned is not identical, but is similar to the [Prometheus Build Information endpoint](https://prometheus.io/docs/prometheus/latest/querying/api/#build-information).

### Format query

```
GET <prometheus-http-prefix>/api/v1/format_query?query={query}
POST <prometheus-http-prefix>/api/v1/format_query
```

Formats the PromQL query.

This endpoint is compatible with the Prometheus format query endpoint.

For more information about formatting queries, refer to [Prometheus' documentation](https://prometheus.io/docs/prometheus/latest/querying/api/#formatting-query-expressions).

### Memberlist cluster

```
GET /memberlist
```

This admin page shows information about Memberlist cluster (list of nodes and their health) and KV store (keys and values in the KV store).

If memberlist message history is enabled, this page also shows all received and sent messages stored in the buffers.
This can be useful for troubleshooting memberlist cluster.
To enable message history buffers use `-memberlist.message-history-buffer-bytes` CLI flag or the corresponding YAML configuration parameter.

### Get tenant limits

```
GET /api/v1/user_limits
```

Returns realtime limits for the authenticated tenant, in `JSON` format.

Requires [authentication](#authentication).

The endpoint is only available if Grafana Mimir is configured with the `-runtime-config.file` option.

## Distributor

The following endpoints relate to the [distributor](../architecture/components/distributor/).

### Remote write

```
POST /api/v1/push
```

Entrypoint for the [Prometheus remote write](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#remote_write).

This endpoint accepts an HTTP POST request with a body that contains a request encoded with [Protocol Buffers](https://developers.google.com/protocol-buffers) and compressed with [Snappy](https://github.com/google/snappy).
You can find the definition of the protobuf message in [pkg/mimirpb/mimir.proto](https://github.com/grafana/mimir/blob/main/pkg/mimirpb/mimir.proto).
The HTTP request must contain the header `X-Prometheus-Remote-Write-Version` set to `0.1.0`.

To skip the label name validation, perform the following actions:

- Enable API's flag `-api.skip-label-name-validation-header-enabled=true`
- Ensure that the request is sent with the header `X-Mimir-SkipLabelNameValidation: true`

This feature supports the writes from non-standard downstream clients that have metric name not Prometheus compliant.

For more information, refer to Prometheus [Remote storage integrations](https://prometheus.io/docs/prometheus/latest/storage/#remote-storage-integrations).

Requires [authentication](#authentication).

### OTLP

```
POST /otlp/v1/metrics
```

{{% admonition type="note" %}}
To send OTLP data to Grafana Cloud, refer to [Send data using OpenTelemetry Protocol (OTLP)](https://grafana.com/docs/grafana-cloud/send-data/otlp/send-data-otlp/).
{{% /admonition %}}

Entrypoint for the [OTLP HTTP](https://github.com/open-telemetry/opentelemetry-proto/blob/main/docs/specification.md).

This endpoint accepts an HTTP POST request with a body that contains a request encoded with [Protocol Buffers](https://developers.google.com/protocol-buffers) and optionally compressed with [GZIP](https://www.gnu.org/software/gzip/).
You can find the definition of the protobuf message in [metrics.proto](https://github.com/open-telemetry/opentelemetry-proto/blob/main/opentelemetry/proto/metrics/v1/metrics.proto).

Requires [authentication](#authentication).

### Influx

```
POST /api/v1/push/influx/write
```

{{% admonition type="note" %}}
To send Influx data to Grafana Cloud, refer to [Send or visualize InfluxDB metrics](https://grafana.com/docs/grafana-cloud/send-data/metrics/metrics-influxdb/).
{{% /admonition %}}

Entry point for the [Influx HTTP](https://docs.influxdata.com/influxdb/v1/tools/api/#write-http-endpoint).

This endpoint accepts an HTTP POST request with a body that contains a request encoded in `text/plain` and is optionally compressed with [GZIP](https://www.gnu.org/software/gzip/).
You can find more information on the protocol in [InfluxDB line protocol](https://docs.influxdata.com/influxdb/v1/write_protocols/line_protocol_tutorial/).

This endpoint requires [authentication](#authentication).

### Distributor ring status

```
GET /distributor/ring
```

This endpoint displays a web page with the distributor hash ring status, including the state, and the health and last heartbeat time of each distributor.

### Tenants stats

```
GET /distributor/all_user_stats
```

This endpoint displays a web page that shows per-tenant statistics updated in real time, including the total number of active series across all ingesters and the current ingestion rate displayed in samples per second.

{{< admonition type="note" >}}
This endpoint requires all ingesters to be `ACTIVE` in the ring for a successful response.
{{< /admonition >}}

### HA tracker status

```
GET /distributor/ha_tracker
```

This endpoint displays a web page with the current status of the HA tracker, including the elected replica for each Prometheus HA cluster.

## Ingester

The following endpoints relate to the [ingester](../architecture/components/ingester/).

### Flush blocks

```
GET,POST /ingester/flush
```

This endpoint triggers a flush of the in-memory series time series data to the long-term storage.
This endpoint also triggers the flush when `-blocks-storage.tsdb.flush-blocks-on-shutdown` is disabled.

This endpoint accepts a `tenant` parameter to specify the tenant whose blocks are compacted and shipped.
This parameter might be specified multiple times to select more tenants.
If no tenant is specified, all tenants are flushed.

The flush endpoint also accepts a `wait=true` parameter, which makes the call synchronous, and only returns a status code after flushing completes.

{{< admonition type="note" >}}
The returned status code doesn't reflect the result of flush operation.
{{< /admonition >}}

### Prepare for Shutdown

```
GET,POST,DELETE /ingester/prepare-shutdown
```

This endpoint inspects or changes in-memory ingester configuration to prepare for permanently stopping an ingester
instance but does not actually stop any part of the ingester.

After a `POST` to the `prepare-shutdown` endpoint returns, when the ingester process is stopped with `SIGINT` / `SIGTERM`,
the ingester will be unregistered from the ring and in-memory time series data will be flushed to long-term storage.
This endpoint causes the ingester to be unregistered from the ring when stopped even if you disable
`-ingester.ring.unregister-on-shutdown`.

A `GET` to the `prepare-shutdown` endpoint returns the status of this configuration, either `set` or `unset`.

A `DELETE` to the `prepare-shutdown` endpoint reverts the configuration of the ingester to its previous state
(with respect to unregistering on shutdown and flushing of in-memory time series data to long-term storage).

This API endpoint is usually used by Kubernetes-specific scale down automations such as the
[rollout-operator](https://github.com/grafana/rollout-operator).

### Shutdown

```
POST /ingester/shutdown
```

This endpoint flushes in-memory time series data from ingesters to the long-term storage, and then shuts down the ingester service.
After the shutdown endpoint returns, the operator or any automation that's used terminates the process with a `SIGINT` / `SIGTERM` signal.
During this time, `/ready` does not return 200.
This endpoint unregisters the ingester from the ring even if you disable `-ingester.ring.unregister-on-shutdown`.

This API endpoint is usually used by scale down automations.

### Prepare partition downscale

```
GET,POST,DELETE /ingester/prepare-partition-downscale
```

{{< admonition type="note" >}}
This endpoint is only available in ingest storage architecture. In classic architecture, use [Prepare instance ring downscale](#prepare-instance-ring-downscale) instead. For more information about the supported architectures in Grafana Mimir, refer to [Grafana Mimir architecture](https://grafana.com/docs/mimir/<MIMIR_VERSION>/get-started/about-grafana-mimir-architecture/).
{{< /admonition >}}

This endpoint prepares the ingester's partition for downscaling by setting it to the `INACTIVE` state.

A `GET` call to this endpoint returns a timestamp of when the partition was switched to the `INACTIVE` state, or 0, if the partition is not in the `INACTIVE` state.

A `POST` call switches this ingester's partition to the `INACTIVE` state, if it isn't `INACTIVE` already, and returns the timestamp of when the switch to the `INACTIVE` state occurred.

A `DELETE` call sets the partition back from the `INACTIVE` to the `ACTIVE` state.

If the ingester is not configured to use ingest-storage, any call to this endpoint fails with `405 Method Not Allowed`.

This API endpoint is usually used by scale down automation, e.g. rollout-operator.

### Prepare instance ring downscale

```
GET,POST,DELETE /ingester/prepare-instance-ring-downscale
```

{{< admonition type="note" >}}
This endpoint is only available in classic architecture. In ingest storage architecture, use [Prepare partition downscale](#prepare-partition-downscale) instead. For more information about the supported architectures in Grafana Mimir, refer to [Grafana Mimir architecture](https://grafana.com/docs/mimir/<MIMIR_VERSION>/get-started/about-grafana-mimir-architecture/).
{{< /admonition >}}

This endpoint prepares the ingester for downscaling by setting it to read-only mode.

A `GET` call to this endpoint returns a timestamp of when the ingester was switched to read-only mode, or 0, if the ingester is not in read-only mode.

A `POST` call switches this ingester's partition to read-only mode, if it isn't read-only already, and returns the timestamp of when the switch to read-only mode occurred.

A `DELETE` call sets the ingester back to read-write mode.

If the ingester is configured to use ingest-storage, any call to this endpoint fails with `405 Method Not Allowed`.

This API endpoint is usually used by scale down automation, e.g. rollout-operator.

### Prepare for unregister

```
GET,PUT,DELETE /ingester/unregister-on-shutdown
```

This endpoint controls whether an ingester should unregister from the ring on its next termination, that is, the next time it receives a `SIGINT` or `SIGTERM` signal.
Via this endpoint, Mimir operators can dynamically control an ingester's `-ingester.ring.unregister-on-shutdown` state without having to restart the ingester.

A `PUT` sets the ingester's unregister state. When invoked with the `PUT` method, the endpoint takes a request body:

```
{"unregister": true}
```

A `GET` returns the ingester's current unregister state.

A `DELETE` resets the ingester's unregister state to the value that was passed via the `-ingester.ring.unregister-on-shutdown`
configuration option.

Regardless of the HTTP method used, the endpoint always returns a response body with the ingester's current unregister state:

```
{"unregister": true}
```

### TSDB Metrics

```
GET /ingester/tsdb_metrics
```

This endpoint returns low-level metrics exposed by per-tenant TSDB. This can be useful for troubleshooting.
Difference from `/metrics` is that metrics returned in `/metrics` are aggregated across all open TSDBs, while this
endpoint returns TSDB metrics only for specific tenant.

Requires [authentication](#authentication), authenticated tenant is one whose TSDB metrics are returned.

### Ingesters ring status

```
GET /ingester/ring
```

This endpoint displays a web page with the ingesters hash ring status, including the state, health, and last heartbeat time of each ingester.
Each ingester links to its tenants page. To change the link, for example to go through a proxy, set `-ingester.ring.status-page-ingester-link-template`.

### Ingester tenants

```
GET /ingester/tenants
```

Displays a web page with the list of tenants with open TSDB on given ingester, sorted by the number of head series.

### Ingester tenant TSDB

```
GET /ingester/tsdb/{tenant}
```

Displays a web page with details about tenant's open TSDB on given ingester.
With `-ingester.label-churn-enabled`, the page links to the label churn page of the tenant.

### Ingester tenant label churn page

```
GET /ingester/tsdb/{tenant}/label_churn
```

Displays a web page with the label names whose new values created the most new series for the tenant on given ingester, in the lookback window.
The page explains how the ingester collects the scores and how to read them, and links to the same scores as JSON.
It accepts the same `lookback` and `limit` parameters as the [label churn endpoint](#ingester-tenant-label-churn).

This page is an [experimental feature](../../configure/about-versioning/#experimental-features).
To enable it, set `-ingester.label-churn-enabled`.

### Ingester tenant label churn

```
GET /ingester/tsdb/{tenant}/label_churn.json
```

Returns, as JSON, the label names whose new values created the most new series for the tenant on given ingester, in the lookback window.
The score of a label name is the number of series that have a new value of the label.
For each label name, the response also includes the metric names of a sample of the new series.

The optional `lookback` parameter sets the start of the lookback window. The default is `30m`.
The optional `limit` parameter sets the maximum number of returned label names. The default is `30`. `0` returns all label names.

The endpoint returns `503 Service Unavailable` when the ingester has no record in the lookback window yet, or when a head compaction recently removed series. Retry later, or use a shorter lookback.

This endpoint is an [experimental feature](../../configure/about-versioning/#experimental-features).
To enable it, set `-ingester.label-churn-enabled`.

## Query-frontend

The following endpoints are exposed by the [query-frontend](../architecture/components/query-frontend/).

### Instant query

```
GET,POST <prometheus-http-prefix>/api/v1/query
```

This endpoint is compatible with the Prometheus instant query endpoint.

For more information about Prometheus instant queries, refer to Prometheus [instant query](https://prometheus.io/docs/prometheus/latest/querying/api/#instant-queries).

Requires [authentication](#authentication).

### Range query

```
GET,POST <prometheus-http-prefix>/api/v1/query_range
```

This endpoint is compatible with the Prometheus range query endpoint. When a client sends a request through the query-frontend, the query-frontend uses caching and execution parallelization to accelerate the query.

For more information about Prometheus range queries, refer to Prometheus [range query](https://prometheus.io/docs/prometheus/latest/querying/api/#range-queries).

Requires [authentication](#authentication).

### Query cost

```
GET,POST <prometheus-http-prefix>/api/v1/query_cost
GET,POST <prometheus-http-prefix>/api/v1/query_range_cost
```

These experimental endpoints estimate the storage input of an instant or range query without evaluating the PromQL expression. Enable them on queriers with `-querier.experimental-query-cost-api-enabled=true`. They are disabled by default and return HTTP 404 when disabled.

The endpoints accept the corresponding [instant query](#instant-query) or [range query](#range-query) parameters, including `query`, `time`, `start`, `end`, `step`, and `lookback_delta`. POST requests use `application/x-www-form-urlencoded`. The response follows the [Prometheus query cost API](https://prometheus.io/docs/prometheus/latest/querying/api/#query-cost):

```json
{
  "status": "success",
  "data": {
    "estimate": {
      "seriesTouched": 10,
      "samplesRead": 100
    }
  }
}
```

`seriesTouched` counts matching series for each explicit selector. `samplesRead` estimates the samples read during evaluation, rather than peak memory usage. Both values can overestimate or underestimate actual cost. Repeated selectors can count the same series more than once, and runtime-dependent selections such as those made by `info()` are omitted with a warning.

Mimir enumerates matching series and uses dedicated ingester and store-gateway RPCs to sample their density and native histogram size. Sampling returns measurements rather than sample data and does not evaluate PromQL. Each backend RPC admits at most 50 series, 50 chunks, and 1 MiB of encoded chunk payload. Store-gateways sample at most eight blocks, preferring recent blocks within the selector's time window. These budgets apply per backend request; total sampling work scales with distributed fanout. Index lookups, series enumeration, and object-store cache read amplification are outside the chunk payload budget.

Ingesters sample native TSDB readers. Windows requiring merged readers or out-of-order data, non-Prometheus tenant engines, multi-tenant federated queries, requests restricted by label-based access control, older backends without the sampling RPC, and windows without usable samples fall back to the configured interval and float-sized points, with a warning. The fallback interval is set by `-querier.query-cost-estimated-scrape-interval` (default `1m`, minimum `1ms`). When a sample measures point size but contains no timestamp interval, the configured interval is still used. Set it to a representative scrape interval for your data.

Measurements are approximate and may not represent all series or gaps in the requested window. Partial samples never cap the estimated total sample count. Backend failures and per-tenant chunk or chunk-byte query limit violations remain errors rather than producing a partial estimate.

The query-frontend applies the same tenant limits to estimates as to queries, including `blocked_queries`, `max_total_query_length`, and `max_query_expression_size_bytes`. The querier enumerates series as the [series endpoint](#get-series-by-label-matchers) does, so two series endpoint limits can lower an estimate instead of rejecting the request: `-store.max-labels-query-length` moves the start of the time range without a warning, and `-querier.max-series-query-limit` caps the number of series with a warning.

Estimation can be expensive for high-cardinality selectors or long time ranges. Requests use the querier worker queue, like queries, and are forwarded without query splitting, sharding, or result caching. The `-querier.timeout` deadline covers storage enumeration. A shorter `timeout` or `max_query_duration` request parameter can reduce this deadline. A `timeout` longer than `-querier.timeout` has no effect, and a `max_query_duration` longer than a positive `-querier.timeout` returns HTTP 400. An expired deadline returns an error without a partial estimate.

When the endpoints are enabled, `-querier.timeout` must not be negative, and must be positive with the Prometheus engine. With the Mimir query engine, zero disables the configured deadline; a request can still set a positive `timeout` or `max_query_duration` to bound estimation.

The `limit`, `stats`, `cost`, `max_series`, and `max_samples_read` parameters do not change the estimate. An invalid `limit`, `cost`, `max_series`, or `max_samples_read` value returns HTTP 400, as on the query endpoints. Prometheus execution cost reporting (`cost=true` on normal queries) and execution cost limits are not enabled by this feature.

Requires [authentication](#authentication).

### Exemplar query

```
GET,POST <prometheus-http-prefix>/api/v1/query_exemplars
```

This endpoint is compatible with the Prometheus exemplar query endpoint.

For more information about Prometheus exemplar queries, refer to Prometheus [exemplar query](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-exemplars).

Requires [authentication](#authentication).

### Get series by label matchers

```
GET,POST <prometheus-http-prefix>/api/v1/series
```

For more information, refer to Prometheus [series endpoint](https://prometheus.io/docs/prometheus/latest/querying/api/#finding-series-by-label-matchers).

Requires [authentication](#authentication).

### Get active series by selector

```
GET,POST <prometheus-http-prefix>/api/v1/cardinality/active_series
```

Returns the label sets of all active series matching a PromQL selector.

This endpoint is similar to the [series endpoint](#get-series-by-label-matchers) but operates on the set of series considered _active_ at the time of query processing.
A series is considered active if any data has been written for it within the period specified by `-ingester.active-series-metrics-idle-timeout`.

This endpoint is disabled by default; you can enable it via the `-querier.cardinality-analysis-enabled` CLI flag (or its respective YAML configuration option).

Requires [authentication](#authentication).

#### Query parameters

- **selector** - _mandatory_ - PromQL selector used to filter the result set.

#### Headers

- `Sharding-Control` - _optional_ - Integer value specifying how many shards to use for request execution.
- `X-Mimir-Response-Query-Stats` - _optional_ - Boolean value specifying if the response must have query stats in the `Server-Timing` header.

#### Response headers

- `Server-Timing` - _optional_ - Contains query execution stats if the `X-Mimir-Response-Query-Stats` header is set to `true`.
  The content of the header is a comma-separated list of key-value pairs, where the key is the name of the metric and the value is the metric value.
  The contents of this header might change without notice. For example: `Server-Timing: encode_time_seconds;dur=0.041, estimated_series_count;val=31950, fetched_chunk_bytes;val=23791904, fetched_chunks_count;val=329964, fetched_index_bytes;val=28647863, fetched_series_count;val=29906, query_wall_time_seconds;dur=6259.888, queue_time_seconds;dur=0.020, response_size_bytes;val=118, response_time;dur=6267.381, results_cache_hit_bytes;val=0, results_cache_miss_bytes;val=0, sharded_queries;val=0, split_queries;val=0`
  - Metrics:
    - `encode_time_seconds`: The time, in seconds, spent at the frontend encoding the query's final results. This value does not include time spent serializing results at the querier.
    - `estimated_series_count`: The estimated number of series to be fetched for the query.
    - `fetched_chunk_bytes`: The number of bytes of the chunks fetched for the query, after any deduplication.
    - `fetched_chunks_count`: The number of chunks fetched for the query, after any deduplication.
    - `fetched_index_bytes`: The number of index bytes fetched on the store-gateway for the query.
    - `fetched_series_count`: The number of series fetched for the query.
    - `root_query_id`: Identifies this query in the query-frontend and related sub-requests in the query-scheduler and querier logs.
    - `query_wall_time_seconds`: The sum of all wall time, in seconds, spent in the querier to run the query.
    - `queue_time_seconds`: The sum of durations, in seconds, that the query spent in the queue, before being handled by querier.
    - `response_size_bytes`: The number of bytes of the response.
    - `response_time`: The time, in milliseconds, spent processing the query.
    - `results_cache_hit_bytes`: The number of results cache hits.
    - `results_cache_miss_bytes`: The number of results cache misses.
    - `sharded_queries`: The number of sharded queries run. Set to `0` if sharding is disabled, or if the query can't be sharded.
    - `split_queries`: The number of split partial queries run. Set to `0` if splitting is disabled, or if the query can't be split.

#### Response format

The response format is a subset of the [series endpoint](#get-series-by-label-matchers) format including only the `data` field.
The following shows an example request/response pair for this endpoint. Each item in the `data` array corresponds to a matched series.

```shell
$ curl 'http://localhost:9090/api/v1/cardinality/active_series' \
    --header 'Sharding-Control: 4' \ # optional
    --data-urlencode 'selector=up'
```

```shell
{
   "data" : [
      {
         "__name__" : "up",
         "job" : "prometheus",
         "instance" : "localhost:9090"
      },
      {
         "__name__" : "up",
         "job" : "node",
         "instance" : "localhost:9091"
      },
      {
         "__name__" : "process_start_time_seconds",
         "job" : "prometheus",
         "instance" : "localhost:9090"
      }
   ]
}
```

#### Caching

Responses for the active series endpoint are never cached.

### Get label names

```
GET,POST <prometheus-http-prefix>/api/v1/labels
```

For more information, refer to Prometheus [get label names](https://prometheus.io/docs/prometheus/latest/querying/api/#getting-label-names).

Requires [authentication](#authentication).

#### Caching

The query-frontend can return a stale response fetched from the query results cache if `-query-frontend.cache-results` is enabled and `-query-frontend.results-cache-ttl-for-labels-query` set to a value greater than `0`.

### Get label values

```
GET <prometheus-http-prefix>/api/v1/label/{name}/values
```

For more information, refer to Prometheus [get label values](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-label-values).

Requires [authentication](#authentication).

#### Caching

The query-frontend can return a stale response fetched from the query results cache if `-query-frontend.cache-results` is enabled and `-query-frontend.results-cache-ttl-for-labels-query` set to a value greater than `0`.

### Streaming search API

{{< admonition type="note" >}}
The streaming search API is an [experimental feature](../../configure/about-versioning/#experimental-features).
{{< /admonition >}}

The streaming search API provides four endpoints. Three of them return metric names, label names, and label values matching fuzzy search terms and series selectors. The fourth returns metric names and their metadata matching a search expression.
Unlike the [get label names](#get-label-names) and [get label values](#get-label-values) endpoints, which buffer the full result set and respond with a single JSON document, the search endpoints stream their results as [newline-delimited JSON (NDJSON)](https://github.com/ndjson/ndjson-spec): the response is a sequence of JSON objects separated by newlines, allowing a client to begin processing results before the request completes.

These endpoints mirror the experimental search API proposed in Prometheus [pull request #18573](https://github.com/prometheus/prometheus/pull/18573), except `search/metadata`, which only Mimir provides.

These endpoints are disabled by default.
To enable them, set the `-querier.experimental-search-api-enabled` CLI flag (or its respective YAML configuration option) to `true`.
When the feature is disabled, the endpoints respond with HTTP `404 Not Found` and a `feature_not_enabled` error body.

Each endpoint requires [authentication](#authentication).

#### Search metric names

```bash
GET,POST <prometheus-http-prefix>/api/v1/search/metric_names
```

Returns metric names (the values of the `__name__` label) matching the request's [query parameters](#search-query-parameters).

When `include_metadata=true`, each result can also carry the metric's `type`, `help`, and `unit` metadata, when available.

Metadata is served only by ingesters, which hold it in memory keyed by metric name and sourced from the metadata records included in remote write requests. It isn't served by store-gateways, so metric names returned from long-term storage carry no metadata. As a result, metadata is returned for only a subset of the returned metric names.

Metadata is matched by the exact metric name first, then by the metric family name for suffixes supported by that family's type:

- `_total` for counters.
- `_bucket`, `_sum`, and `_count` for histograms.
- `_bucket`, `_sum`, `_count`, `_gsum`, and `_gcount` for gauge histograms.
- `_sum` and `_count` for summaries.
- `_info` for info metrics.

A metric family name that already ends with `_total` or `_info` isn't matched for the same suffix again. For example, `requests_total_total` doesn't get the metadata of a `requests_total` counter.

The returned `type`, `help`, and `unit` describe the metric family, not the individual series. For example, `http_request_duration_seconds_bucket` is reported with type `histogram`.

When a metric family has more than one metadata record, Mimir uses one record for the family, and picks the same record for every request. A record whose type supports a suffix in the preceding list comes first. Then a record with a `help` comes before a record without one, and a record with a `unit` comes before a record without one. Then the record with the alphabetically first `help`, then `type`, then `unit` comes first. A suffixed metric name doesn't match when the record that Mimir picks has a type that doesn't support the suffix.

Ingesters can hold different records of a family for a short time, for example after a failed write. A request reads only some of the ingesters that hold a family, so the record can then change between requests.

If Mimir can't fetch the metadata, the results don't have metadata, and the response trailer includes a warning. With tenant federation, if Mimir can't fetch the metadata of a tenant, the results still have the metadata of the other tenants. So a metric name that more than one tenant has can show the metadata record of a different tenant.

#### Search label names

```bash
GET,POST <prometheus-http-prefix>/api/v1/search/label_names
```

Returns label names matching the request's [query parameters](#search-query-parameters).

#### Search label values

```bash
GET,POST <prometheus-http-prefix>/api/v1/search/label_values
```

Returns the values of a single label, named by the mandatory `label` parameter, matching the request's [query parameters](#search-query-parameters).

#### Search metadata

```bash
GET,POST <prometheus-http-prefix>/api/v1/search/metadata
```

Returns the metric family names whose name and metadata help text, searched together, match the request's `search` expression, together with the family's `type`, `help`, and `unit` metadata. Each term can match in the name or in the help text.
A metric family name can differ from the series names: for a classic histogram family `x`, the result is `x`, and the series are `x_bucket`, `x_sum`, and `x_count`. For example, `ingester AND ratio` matches a metric that has `ingester` only in its name and `ratio` only in its help text. A negated term excludes a metric when it matches in the name or in any help text of the metric.

Metadata is served only by ingesters, as described in [search metric names](#search-metric-names), so this endpoint searches only the metadata that ingesters hold. The `type`, `help`, and `unit` in each result come from the same record choice as in [search metric names](#search-metric-names), so the returned `help` can differ from the help text that matched.

If Mimir can't fetch the metadata of the results, the request fails. A failure before the first batch returns an HTTP 500. A failure after the first batch ends the response with an error trailer.
An ingester can remove the metadata of a result after the search. Then the result has no `type`, `help`, or `unit`, and the response trailer includes a warning.

This endpoint accepts the following parameters, supplied either as URL query parameters (`GET`) or as a URL-encoded form body (`POST`):

- **search** - _mandatory_ - a [search expression](#search-expressions) to match the metric name and help text against. Each term matches as a substring only, so `threshold` doesn't apply. A request without `search`, or with an empty value, returns an HTTP 400. A value with only spaces isn't empty, so Mimir returns an error for it. If the request repeats `search`, Mimir uses only the first value.
- **algorithm** - _optional_ - the matching algorithm. The only value is `substring`, which is the default. Any other value returns an HTTP 400.
- **case_sensitive** - _optional_ - whether term matching is case-sensitive. Defaults to `true`.
- **sort_by** - _optional_ - the result ordering. The only value is `alpha`, which is the default and sorts alphabetically. Any other value, including `score`, returns an HTTP 400.
- **sort_dir** - _optional_ - the sort direction. Either `asc` (the default) or `dsc`.
- **limit** - _optional_ - the maximum number of results in one page. It doesn't limit the total number of results across pages. It must be a positive integer. Defaults to `100`, or to the `-querier.max-search-limit` per-tenant limit when that limit is positive and smaller than `100`. When `-querier.max-search-limit` is positive, requests with a larger `limit` return an HTTP 400. Setting `-querier.max-search-limit` to `0` (the default) disables the maximum.
- **batch_size** - _optional_ - the maximum number of results carried in each streamed NDJSON batch. Defaults to `100`, and must not exceed `10000`. This parameter controls only the response framing, not the total number of results.
- **cursor** - _optional_ - the `next_cursor` value from the trailer of the previous page. Refer to [Search pagination](#search-pagination).

Mimir ignores any other parameter, and the response trailer includes a warning that names it.
If the request fails with HTTP 400, the error message names the unknown parameters instead.

These requests return an HTTP 400:

- A request without a `search` expression, or with an empty one.
- A request with a `search` expression that isn't valid or isn't valid UTF-8, or with a term that contains a newline.
- A request with an `algorithm` other than `substring`, or a `sort_by` other than `alpha`.
- A request with a `case_sensitive`, `sort_dir`, `limit`, or `batch_size` value that isn't valid.
- A request with a `limit` larger than `-querier.max-search-limit`, when `-querier.max-search-limit` is positive.
- A request with a `cursor` that isn't valid, or with `cursor` and another parameter from this list.
- A request for more than one tenant.

If an ingester runs a version that doesn't support this endpoint, the request fails.

To get the metadata of all metrics, use the [get metric metadata](#get-metric-metadata) endpoint.

#### Search query parameters

The search endpoints accept the following parameters, supplied either as URL query parameters (`GET`) or as a URL-encoded form body (`POST`). The `search/metadata` endpoint has its own parameters, described in [search metadata](#search-metadata).
Mimir ignores any other parameter, and the response trailer includes a warning that names it.
If the request fails with HTTP 400, the error message names the unknown parameters instead.
The values of `label`, `search` and `match[]` must be valid UTF-8, or the request fails with HTTP 400.

- **label** - _mandatory for `search/label_values` only; not used by the other endpoints_ - the name of the label whose values are returned.
- **search** - _mandatory for `search/metric_names` and `search/label_names`; optional for `search/label_values`_ - a [search expression](#search-expressions) to match candidate names or values against. A `search/metric_names` or `search/label_names` request without `search` returns an HTTP 400. For `search/label_values`, when no `search` is supplied, all values that match the other parameters are returned. An empty value counts as absent. A value with only spaces isn't empty, so Mimir returns an error for it. If the request repeats `search`, Mimir uses only the first value.
- **match[]** - _optional_ - a PromQL series selector that restricts the candidates to those present in matching series. Repeat the parameter to supply multiple selectors, which are combined with `OR` semantics. A maximum of 32 selectors is allowed per request.
- **start** - _optional_ - the start of the time range to search, as a Unix timestamp (in seconds, with optional decimal places) or RFC 3339 timestamp. Defaults to one hour before the current time. If you set the `-querier.metadata-default-time-range` per-tenant limit, the default is `end` minus the limit. The response trailer then includes a warning that shows the default range.
- **end** - _optional_ - the end of the time range to search, in the same formats as `start`. Defaults to the current time. The value must not be before `start`.
- **case_sensitive** - _optional_ - whether `search` term matching is case-sensitive. Defaults to `true`.
- **algorithm** - _optional_ - the matching algorithm used to match and score `search` terms. One of:
  - `subsequence` (the default) - a fuzzy match of the term as a subsequence of the candidate.
  - `jarowinkler` - a fuzzy match by Jaro-Winkler similarity.
  - `substring` - a candidate matches when it contains the term. Every match scores `1`.
  - `substring_left` - a candidate matches when it contains the term. A match nearer the start of the candidate scores higher.
- **threshold** - _optional_ - the minimum match score a candidate must reach to be returned, as an integer between `0` and `100`. Defaults to `0`. A higher score indicates a better relevance match. `100` is an exact match. The `substring` and `substring_left` algorithms ignore this parameter.
- **sort_by** - _optional_ - the result ordering. Either `alpha` (the default), which sorts alphabetically, or `score`, which sorts by descending relevance score. Using `score` requires `search`.
- **sort_dir** - _optional_ - the sort direction when `sort_by=alpha`. Either `asc` (the default) or `dsc`. Cannot be combined with `sort_by=score`.
- **limit** - _optional_ - the maximum number of results in one page. It doesn't limit the total number of results across pages. It must be a positive integer. Defaults to `100`, or to the `-querier.max-search-limit` per-tenant limit when that limit is positive and smaller than `100`. When `-querier.max-search-limit` is positive, requests with a larger `limit` return an HTTP 400. Setting `-querier.max-search-limit` to `0` (the default) disables the maximum. For a request with more than one tenant, the smallest non-zero per-tenant limit applies. To get the next page, use the `next_cursor` value from the trailer. Each page from a cursor uses the `limit` of the first request. If `-querier.max-search-limit` changes to a positive value smaller than that `limit`, the next pages use `-querier.max-search-limit` and don't return an HTTP 400. Refer to [Search pagination](#search-pagination).
- **batch_size** - _optional_ - the maximum number of results carried in each streamed NDJSON batch. Defaults to `100`, and must not exceed `10000`. This parameter controls only the response framing, not the total number of results.
- **include_score** - _optional_ - whether to include the relevance `score` of each result in the response. Defaults to `false`.
- **include_metadata** - _optional_ - whether to attach metric metadata (`type`, `help`, and `unit`) to each result. Only meaningful for the `search/metric_names` endpoint; ignored by the others. Defaults to `false`.
- **cursor** - _optional_ - the `next_cursor` value from the trailer of the previous page. Refer to [Search pagination](#search-pagination).

#### Search expressions

A `search` expression combines terms with `NOT`, `AND`, `OR`, and parentheses.
`NOT` binds more tightly than `AND`, and `AND` binds more tightly than `OR`.
Operators are case-insensitive.
Write each operator explicitly: `http requests` isn't valid, but `http AND requests` is.
To search for a term that contains a space, a parenthesis, or an operator word, put it in double quotes.
Inside quotes, `\"` and `\\` are the only escapes.

A positive term has an even number of `NOT` operators above it.
A negated term has an odd number, so in `NOT NOT http` the term `http` is positive.
Every accepting path must contain a positive term, so `NOT http` alone isn't valid.
An expression can have at most 4096 bytes, 32 terms, and 16 nesting levels.
Each `NOT` and each parenthesized group adds one nesting level.

A positive term uses `algorithm`, `threshold`, and `case_sensitive`.
A negated term excludes only the values that contain the term as a substring.
A fuzzy match of a negated term never excludes a value.
The score of a result is the highest mean score of the positive terms on any path that accepts the value.

For example, this request returns metric names that contain `http` but not `bucket`:

```bash
curl -G '<prometheus-http-prefix>/api/v1/search/metric_names' --data-urlencode 'search=http AND NOT bucket' --data-urlencode 'algorithm=substring'
```

#### Search response format

A successful response has HTTP status `200` and the `Content-Type: application/x-ndjson; charset=utf-8` header.
The body is a sequence of newline-delimited JSON objects.

Result objects are streamed first, each wrapping a batch of up to `batch_size` results in a `results` array:

```json
{ "results": [{ "name": "up" }, { "name": "go_goroutines" }] }
```

For the `search/label_values` endpoint, each result uses a `value` key instead of `name`:

```json
{ "results": [{ "value": "prometheus" }, { "value": "node" }] }
```

When `include_score=true`, each result also carries a `score` field. When `include_metadata=true` on the `search/metric_names` endpoint, each result can also carry `type`, `help`, and `unit` fields. Each `search/metadata` result can carry `type`, `help`, and `unit` fields.

The stream always ends with a single trailer object reporting the final status:

```json
{ "status": "success", "has_more": false, "returned": 2 }
```

- **status** - `success` when iteration completed without error.
- **has_more** - `true` when more results match than this page holds, because the page reached `limit`.
- **returned** - the number of results in this response, across all `results` batches.
- **next_cursor** - _optional_ - the `cursor` parameter for the next page. Refer to [Search pagination](#search-pagination).
- **warnings** - _optional_ - an array of non-fatal warning messages. For example, Mimir applied the `-querier.metadata-default-time-range` default range, Mimir ignored an unknown parameter, or Mimir couldn't fetch the metric metadata.

#### Search pagination

When `has_more` is `true`, the trailer has a `next_cursor` field.
To get the next page, send the same endpoint a request with only the `cursor` parameter, set to that value.
The cursor holds every search parameter of the request that returned it, so it's valid only for that search.
A request with `cursor` and a parameter from [Search query parameters](#search-query-parameters) returns HTTP 400.
For `search/metadata`, the parameters are those of [search metadata](#search-metadata).
Some clients add their own parameters to every request, so a request with `cursor` can also have parameters that aren't in that list.
Mimir ignores these parameters, and the response trailer includes a warning that names them.

The cursor is unsigned.
Mimir validates every field of a cursor in the same way as the parameters of a new request.
A page from a cursor uses the time range of the first request, so it gets no default time range warning.

The trailer has a warning instead of `next_cursor` when the cursor would exceed 16384 bytes, when the last result isn't valid UTF-8, or when the last result is an empty string.

With `sort_by=score`, the results sort by score, highest first, and then by name or value.
The cursor resumes after the score and the name or value of the last result.
In rare cases, a name or value can appear twice in the results or be missing from them.

Upgrade ingesters and store-gateways before queriers.
A cursor request fails when an earlier ingester or store-gateway returns results without applying the cursor.
The querier logs a warning that names that instance.
If Mimir hasn't streamed any results yet, the response is HTTP 500.
Otherwise, the response is HTTP 200, and the stream ends with an error trailer object.
During a querier rollout, a cursor request can reach an earlier querier.
An earlier querier doesn't read `cursor`, so it returns an HTTP 400 error or results that ignore the cursor.
Before the rename to `search`, `algorithm` and `threshold`, queriers used `search[]`, `search_expr`, `fuzz_alg` and `fuzz_threshold`.
A querier returns an HTTP 400 error for a cursor from a querier with the other parameter names.
To continue, send the first request again.
A querier also ignores the search parameter names of the other version.
Then `search/metric_names` and `search/label_names` return HTTP 400.
`search/label_values` returns every value that matches `match[]`, `start` and `end`, up to the `limit`, and only the trailer warning shows that it ignored the search.

#### Search errors

If the request is rejected before any results are streamed, the endpoint responds with a standard single-document JSON error and an appropriate HTTP status code, rather than an NDJSON stream:

- `400 Bad Request` with error type `bad_data` for an invalid parameter.
- `404 Not Found` with error type `feature_not_enabled` when `-querier.experimental-search-api-enabled` is not set.
- `503 Service Unavailable`, `499`, or `500 Internal Server Error` for query timeouts, client cancellations, and internal errors respectively.

If an error occurs after one or more result batches have already been streamed, the HTTP status is already `200` and the error is instead reported as the final NDJSON trailer object:

```json
{
  "status": "error",
  "errorType": "timeout",
  "error": "context deadline exceeded"
}
```

If Mimir applied the `-querier.metadata-default-time-range` default range, the error trailer object also has a `warnings` array with the range warning, because the streamed results come from that range.
If Mimir ignored an unknown parameter, the error trailer object also has that warning, because the streamed results come from a request without that parameter.

### Get metric metadata

```
GET <prometheus-http-prefix>/api/v1/metadata
```

Prometheus-compatible metric metadata endpoint.

For more information, refer to Prometheus [metric metadata](https://prometheus.io/docs/prometheus/latest/querying/api/#querying-metric-metadata).

With `limit_per_metric=1` and no `limit`, Mimir returns the same record for every request when a metric family has more than one record. Mimir picks the record in the same order as [search metric names](#search-metric-names). The ingesters that answer must hold the same records. With `limit`, the families and their records can change between requests.

Requires [authentication](#authentication).

### Remote read

```
POST <prometheus-http-prefix>/api/v1/read
```

Prometheus-compatible [remote read](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#remote_read) endpoint.

For more information, refer to Prometheus [Remote storage integrations](https://prometheus.io/docs/prometheus/latest/storage/#remote-storage-integrations).

Requires [authentication](#authentication).

### Label names cardinality

```
GET,POST <prometheus-http-prefix>/api/v1/cardinality/label_names
```

Returns label names cardinality across all ingesters, for the authenticated tenant, in `JSON` format.
It counts distinct label values per label name.

The items in the field `cardinality` are sorted by `label_values_count` in DESC order and by `label_name` in ASC order.
The count of items is limited by `limit` request param.

This endpoint is disabled by default and can be enabled via the `-querier.cardinality-analysis-enabled` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

#### Count series by `inmemory` or `active`

Two methods of counting are available: `inmemory` and `active`. To choose one, use the `count_method` parameter.

The `inmemory` method counts the labels in currently opened TSDBs in Mimir's ingesters.
Two subsequent calls might return completely different results if an ingester cut a block between calls.
This method of counting is most useful for understanding ingester memory usage.

The `active` method also counts labels in currently opened TSDBs in Mimir's ingesters, but filters out values that have not received a sample within a configurable duration of time.
To configure this duration, use the `-ingester.active-series-metrics-idle-timeout` parameter.
This method of counting is most useful for understanding what label values are represented in the samples ingested by Mimir in the last `-ingester.active-series-metrics-idle-timeout`.
Two subsequent calls will likely return similar results, because this window of time is not related to the block cutting on ingesters.
Values will change only as a result of changes in the data ingested by Mimir.

#### Caching

The query-frontend can return a stale response fetched from the query results cache if `-query-frontend.cache-results` is enabled and `-query-frontend.results-cache-ttl-for-cardinality-query` set to a value greater than `0`.

#### Request params

- **selector** - _optional_ - specifies PromQL selector that will be used to filter series that must be analyzed.
- **count_method** - _optional_ - specifies which series counting method will be used. (default="inmemory", available options=["inmemory", "active"])
- **limit** - _optional_ - specifies max count of items in field `cardinality` in response (default=20, min=0, max=500)

#### Response schema

```json
{
  "label_values_count_total": <number>,
  "label_names_count": <number>,
  "cardinality": [
    {
      "label_name": <string>,
      "label_values_count": <number>
    }
  ]
}
```

### Label values cardinality

```
GET,POST <prometheus-http-prefix>/api/v1/cardinality/label_values
```

Returns label values cardinality associated to request param `label_names[]` across all ingesters, for the authenticated tenant, in `JSON` format.
It returns the series count per label value associated to request param `label_names[]`.

The items in the field `labels` are sorted by `series_count` in descending order and by `label_name` in ascending order.
The items in the field `cardinality` are sorted by `series_count` in DESC order and by `label_value` in ASC order.
The count of `cardinality` items is limited by request parameter `limit`.

This endpoint is disabled by default; you can enable it via the `-querier.cardinality-analysis-enabled` CLI flag (or its respective YAML configuration option).

Requires [authentication](#authentication).

#### Count series by `inmemory` or `active`

Two methods of counting are available: `inmemory` and `active`. To choose one, use the `count_method` parameter.

The `inmemory` method counts the number of series in currently opened TSDBs in Mimir's ingesters.
Two subsequent calls might return completely different results if an ingester cut a block between calls.
This method of counting is most useful for understanding ingester memory usage.

The `active` method also counts series in currently opened TSDBs in Mimir's ingesters, but filters out series that have not received a sample within a configurable duration of time.
To configure this duration, use the `-ingester.active-series-metrics-idle-timeout` parameter.
This method of counting is most useful for understanding what label values are represented in the samples ingested by Mimir in the last `-ingester.active-series-metrics-idle-timeout`.
Two subsequent calls will likely return similar results, because this window of time is not related to the block cutting on ingesters.
Values will change only as a result of changes in the data ingested by Mimir.

#### Caching

The query-frontend can return a stale response fetched from the query results cache if `-query-frontend.cache-results` is enabled and `-query-frontend.results-cache-ttl-for-cardinality-query` set to a value greater than `0`.

#### Request params

- **label_names[]** - _required_ - specifies labels for which cardinality must be provided.
- **selector** - _optional_ - specifies PromQL selector that will be used to filter series that must be analyzed.
- **count_method** - _optional_ - specifies which series counting method will be used. (default="inmemory", available options=["inmemory", "active"])
- **limit** - _optional_ - specifies max count of items in field `cardinality` in response (default=20, min=0, max=500).

#### Response schema

```json
{
  "series_count_total": <number>,
  "labels": [
    {
      "label_name": <string>,
      "label_values_count": <number>,
      "series_count": <number>,
      "cardinality": [
        {
          "label_value": <string>,
          "series_count": <number>
        }
      ]
    }
  ]
}
```

- **series_count_total** - total number of series across opened TSDBs in all ingesters
- **labels[].label_name** - label name requested via the request param `label_names[]`
- **labels[].label_values_count** - total number of label values for the label name (note that dependent on the `limit` request param it is possible that not all label values are present in `cardinality`)
- **labels[].series_count** - total number of series having `labels[].label_name`
- **labels[].cardinality[].label_value** - label value associated to `labels[].label_name`
- **labels[].cardinality[].series_count** - total number of series having `label_value` for `label_name`

## Querier

### Get tenant ingestion stats

```
GET /api/v1/user_stats
```

Returns realtime ingestion rate, for the authenticated tenant, in `JSON` format.

Requires [authentication](#authentication).

## Query-scheduler

### Query-scheduler ring status

```
GET /query-scheduler/ring
```

Displays a web page with the query-scheduler hash ring status, including the state, healthy and last heartbeat time of each query-scheduler.
The query-scheduler ring is available only when `-query-scheduler.service-discovery-mode` is set to `ring`.

## Ruler

The ruler API endpoints require to configure a backend object storage to store the recording rules and alerts. The ruler API uses the concept of a "namespace" when creating rule groups. This is a stand in for the name of the rule file in Prometheus and rule groups must be named uniquely within a namespace.

### Ruler ring status

```
GET /ruler/ring
```

Displays a web page with the ruler hash ring status, including the state, healthy and last heartbeat time of each ruler.

### Ruler rules

```
GET /ruler/rule_groups
```

List all tenant rules. This endpoint is not part of ruler-API and is always available regardless of whether ruler-API is enabled or not. It should not be exposed to end users. This endpoint returns a YAML dictionary with all the rule groups for each tenant and `200` status code on success.

### List Prometheus rules

```
GET <prometheus-http-prefix>/api/v1/rules?type={alert|record}&file={}&rule_group={}&rule_name={}&exclude_alerts={true|false}
```

Prometheus-compatible rules endpoint to list alerting and recording rules that are currently loaded.

The `type` parameter is optional. If set, only the specified type of rule is returned.

The `file`, `rule_group` and `rule_name` parameters are optional, and can accept multiple values. If set, the response content is filtered accordingly. The parameters can also be provided as `file[]`, `rule_group[]` and `rule_name[]` - if both are provided e.g `file` and `file[]` , `file[]` will take precdent.

The `exclude_alerts` parameter is optional. If set, it only returns rules and excludes active alerts.

The `group_limit` and `group_next_token` parameters are optional. If `group_limit` is set, it will limit the number of rule groups returned in a single response. If the total number of rule groups exceeds this value, the response will contain a `groupNextToken`.
This can be passed into subsequent requests via `group_next_token` to paginate over the remaining groups. The final response will not contain a token.
For more information, refer to Prometheus [rules](https://prometheus.io/docs/prometheus/latest/querying/api/#rules).

If both alerting and recording rule evaluation are disabled for the tenant, the endpoint returns an error with HTTP status code `422`. If either alerting or recording rule evaluation is disabled for the tenant, the successful response includes `warnings`, that indicate that.

Requires [authentication](#authentication).

### List Prometheus alerts

```
GET <prometheus-http-prefix>/api/v1/alerts
```

Prometheus-compatible rules endpoint to list all active alerts.

For more information, refer to Prometheus [alerts](https://prometheus.io/docs/prometheus/latest/querying/api/#alerts) documentation.

Requires [authentication](#authentication).

### List rule groups

```
GET <prometheus-http-prefix>/config/v1/rules
```

List all rules configured for the authenticated tenant. This endpoint returns a YAML dictionary with all the rule groups for each namespace and `200` status code on success.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To list all rule groups from Mimir, use [`mimirtool rules list` command](../../manage/tools/mimirtool/#list-rules).
{{< /admonition >}}

**Example response**

```yaml
---
<namespace1>:
- name: <string>
  interval: <duration;optional>
  source_tenants:
    - <string>
  rules:
  - record: <string>
      expr: <string>
  - alert: <string>
      expr: <string>
      for: <duration>
      annotations:
        <annotation_name>: <string>
      labels:
        <label_name>: <string>
- name: <string>
  interval: <duration;optional>
  source_tenants:
    - <string>
  rules:
  - record: <string>
      expr: <string>
  - alert: <string>
      expr: <string>
      for: <duration>
      annotations:
        <annotation_name>: <string>
      labels:
        <label_name>: <string>
<namespace2>:
- name: <string>
  interval: <duration;optional>
  source_tenants:
    - <string>
  rules:
  - record: <string>
      expr: <string>
  - alert: <string>
      expr: <string>
      for: <duration>
      annotations:
        <annotation_name>: <string>
      labels:
        <label_name>: <string>
```

### Get rule groups by namespace

```
GET <prometheus-http-prefix>/config/v1/rules/{namespace}
```

Returns the rule groups defined for a given namespace.
Escape the `{namespace}` path segment using percent-encoding, as defined by
[RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986). For example, escape `/` to `%2F`.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

**Example response**

```yaml
name: <string>
interval: <duration;optional>
source_tenants:
  - <string>
rules:
  - record: <string>
    expr: <string>
  - alert: <string>
    expr: <string>
    for: <duration>
    annotations:
      <annotation_name>: <string>
    labels:
      <label_name>: <string>
```

### Get rule group

```
GET <prometheus-http-prefix>/config/v1/rules/{namespace}/{groupName}
```

Returns the rule group matching the request namespace and group name.
Escape the `{namespace}` and `{groupName}` path segments using percent-encoding, as defined by
[RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986). For example, escape `/` to `%2F`.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To retrieve a single rule group from Mimir, use [`mimirtool rules get` command](../../manage/tools/mimirtool/#get-rule-group) .
{{< /admonition >}}

### Set rule group

```
POST <prometheus-http-prefix>/config/v1/rules/{namespace}
```

Creates or updates a rule group.
This endpoint expects a request with `Content-Type: application/yaml` header and the rules group **YAML** definition in the request body, and returns `202` on success.
The request body must contain the definition of one and only one rule group.
Escape the `{namespace}` path segment using percent-encoding, as defined by [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986).
For example, escape `/` to `%2F`.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To load one or more rule groups into Mimir, use [`mimirtool rules load` command](../../manage/tools/mimirtool/#load-rule-group) .
{{< /admonition >}}

{{< admonition type="note" >}}
When using `curl` to send the request body from a file, ensure that you use the `--data-binary` flag instead of `-d`, `--data`, or `--data-ascii`.

The latter options don't preserve carriage returns and newlines.
{{< /admonition >}}

#### Example request body

```yaml
name: MyGroupName
rules:
  - alert: MyAlertName
    expr: up == 0
    labels:
      severity: warning
```

### Delete rule group

```
DELETE <prometheus-http-prefix>/config/v1/rules/{namespace}/{groupName}
```

Deletes a rule group by namespace and group name. This endpoints returns `202` on success.
Escape the `{namespace}` and `{groupName}` path segments using percent-encoding, as defined by [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986).
For example, escape `/` to `%2F`.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To delete a rule group from Mimir, use [`mimirtool rules delete` command](../../manage/tools/mimirtool/#delete-rule-group).
{{< /admonition >}}

### Delete namespace

```
DELETE <prometheus-http-prefix>/config/v1/rules/{namespace}
```

Deletes all the rule groups in a namespace (including the namespace itself). This endpoint returns `202` on success.
Escape the `{namespace}` path segment using percent-encoding, as defined by [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986).
For example, escape `/` to `%2F`.

This endpoint can be disabled via the `-ruler.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

### Delete tenant configuration

```
POST /ruler/delete_tenant_config
```

This deletes all rule groups for a tenant, and returns `200` on success. Calling this endpoint when no rule groups exist for a tenant returns `200`. Authentication is only to identify the tenant.

This is intended as internal API, and not to be exposed to users. This endpoint is enabled regardless of whether `-ruler.enable-api` is enabled or not.

Requires [authentication](#authentication).

## Alertmanager

### Alertmanager status

```
GET /multitenant_alertmanager/status
```

Displays a web page with the current status of the Alertmanager, including the Alertmanager cluster members.

### Alertmanager configs

```
GET /multitenant_alertmanager/configs
```

List all Alertmanager configurations. This endpoint is not part of Alertmanager API and is always available regardless of whether Alertmanager API is enabled or not. It should not be exposed to end users. This endpoint returns a YAML dictionary with all the Alertmanager configurations and `200` status code on success.

### Alertmanager ring status

```
GET /multitenant_alertmanager/ring
```

Displays a web page with the Alertmanager hash ring status, including the state, healthy and last heartbeat time of each Alertmanager instance.

### Alertmanager API

```
GET,POST,DELETE <alertmanager-http-prefix>
```

Manage the Alertmanager.

Requires [authentication](#authentication).

### Alertmanager Delete Tenant Configuration

```
POST /multitenant_alertmanager/delete_tenant_config
```

This endpoint deletes configuration for a tenant identified by `X-Scope-OrgID` header.
It is internal, available even if Alertmanager API is disabled.
The endpoint returns a status code of `200` if the user's configuration has been deleted, or it didn't exist in the first place.

Requires [authentication](#authentication).

### Get Alertmanager configuration

```
GET /api/v1/alerts
```

Get the current tenant Alertmanager YAML configuration for the authenticated
tenant from the configured object storage. This is Mimir's multi-tenant config
API (enabled with `-alertmanager.enable-api`), not the Alertmanager "list
firing alerts" API.

{{< admonition type="caution" >}}
Do not confuse this path with Alertmanager's own HTTP API under
`<alertmanager-http-prefix>` (default `/alertmanager`). Paths such as
`/alertmanager/api/v1/alerts` are the upstream Alertmanager API; v1 was removed
and returns HTTP 410. For live alerts and silences, use the Alertmanager **v2**
routes under that prefix, or the Ruler's
`<prometheus-http-prefix>/api/v1/alerts` for Prometheus-format alerts.
{{< /admonition >}}

This endpoint doesn't accept any URL query parameter and returns `200` on success.

This endpoint can be enabled and disabled via the `-alertmanager.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To retrieve a tenant's Alertmanager configuration from Mimir, use [`mimirtool alertmanager get` command](../../manage/tools/mimirtool/#get-alertmanager-configuration).
{{< /admonition >}}

### Set Alertmanager configuration

```
POST /api/v1/alerts
```

This is the multi-tenant configuration endpoint (same path family as
[Get Alertmanager configuration](#get-alertmanager-configuration)), not the
Alertmanager API under `<alertmanager-http-prefix>`.

Stores or updates the Alertmanager configuration for the authenticated tenant. The Alertmanager configuration is stored in the configured backend object storage.

This endpoint expects the Alertmanager **YAML** configuration in the request body and returns `201` on success.

The names of the templates in `template_files` must be valid file names and not contain any path separators. For example, both `/templates/my-template.tpl` and `./my-template.tpl` are invalid, whereas `my-template.tpl` is valid.

This endpoint can be enabled and disabled via the `-alertmanager.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To load a tenant's Alertmanager configuration to Mimir, use [`mimirtool alertmanager load` command](../../manage/tools/mimirtool/#load-alertmanager-configuration).
{{< /admonition >}}

{{< admonition type="note" >}}
When using `curl` to send the request body from a file, ensure that you use the `--data-binary` flag instead of `-d`, `--data`, or `--data-ascii`.

The latter options don't preserve carriage returns and newlines.
{{< /admonition >}}

#### Example request body

```yaml
template_files:
  default_template: |
    {{ define "__alertmanager" }}AlertManager{{ end }}
    {{ define "__alertmanagerURL" }}{{ .ExternalURL }}/#/alerts?receiver={{ .Receiver | urlquery }}{{ end }}
alertmanager_config: |
  global:
    smtp_smarthost: 'localhost:25'
    smtp_from: 'youraddress@example.org'
  templates:
    - 'default_template'
  route:
    receiver: example-email
  receivers:
    - name: example-email
      email_configs:
      - to: 'youraddress@example.org'
```

### Delete Alertmanager configuration

```
DELETE /api/v1/alerts
```

This is the multi-tenant configuration endpoint (same path family as
[Get Alertmanager configuration](#get-alertmanager-configuration)), not the
Alertmanager API under `<alertmanager-http-prefix>`.

Deletes the Alertmanager configuration for the authenticated tenant.

This endpoint doesn't accept any URL query parameter and returns `200` on success.

This endpoint can be enabled and disabled via the `-alertmanager.enable-api` CLI flag (or its respective YAML config option).

Requires [authentication](#authentication).

{{< admonition type="note" >}}
To delete a tenant's Alertmanager configuration from Mimir, use [`mimirtool alertmanager delete` command](../../manage/tools/mimirtool/#delete-alertmanager-configuration).
{{< /admonition >}}

## Store-gateway

### Store-gateway ring status

```
GET /store-gateway/ring
```

Displays a web page with the store-gateway hash ring status, including the state, healthy and last heartbeat time of each store-gateway.

### Store-gateway tenants

```
GET /store-gateway/tenants
```

Displays a web page with the list of tenants with blocks in the storage configured for store-gateway.

### Store-gateway tenant blocks

```
GET /store-gateway/tenant/{tenant}/blocks
```

Displays a web page listing the blocks for a given tenant, with filters and pagination.
The list comes from the tenant bucket index, which the compactor updates periodically, so a block uploaded after the last update is not listed.
Set `scan_bucket=on` to read every block of the tenant instead, which is slower but lists every block and fills the size, sample count and chunk count.

### Prepare for Shutdown

```
GET,POST,DELETE /store-gateway/prepare-shutdown
```

This endpoint changes in-memory store-gateway configuration to prepare for permanently stopping a store-gateway
instance but does not actually stop any part of the latter.

After a `POST` to the `prepare-shutdown` endpoint returns, when the store-gateway process is stopped with `SIGINT` / `SIGTERM`,
the store-gateway will be unregistered from the ring.

A `GET` to the `prepare-shutdown` endpoint returns the status of this configuration, either `set` or `unset`.

A `DELETE` to the `prepare-shutdown` endpoint reverts the configuration of the store-gateway to its previous state
(with respect to unregistering).

This API endpoint is usually used by Kubernetes-specific scale down automations such as the
[rollout-operator](https://github.com/grafana/rollout-operator).

## Compactor

### Compactor ring status

```
GET /compactor/ring
```

Displays a web page with the compactor hash ring status, including the state, healthy and last heartbeat time of each compactor. When compactors run in [scheduler mode](../architecture/components/compactor-scheduler/), the compactor ring is only used to shard blocks cleanup.

### Start block upload

```
POST /api/v1/upload/block/{block}/start
```

Starts the uploading of a TSDB block with a given ID to object storage. The client should send the block's
`meta.json` file as the request body. If the complete block already exists in object storage, a
`409` (Conflict) status code gets returned. If the provided `meta.json` file is invalid, a `400` (Bad Request)
status code gets returned. If the block's max time is before the tenant's retention period, a
`422` (Unprocessable Entity) status code gets returned.

The provided `meta.json` file must have a `thanos.files` section with the list of the block's files,
otherwise the request will be rejected.

If the API request succeeds, a sanitized version of the block's `meta.json` file gets uploaded to object storage as
`uploading-meta.json`, and a `200` status code gets returned. Then you can start uploading files, and once
done, you can request completion of the block upload.

Requires [authentication](#authentication).

### Upload block file

```
POST /api/v1/upload/block/{block}/files?path={path}
```

Uploads a file with a given path, for a block with a given ID. The file path has to be one of the following,
otherwise a `400` (Bad Request) status code gets returned:

- `index`
- `chunks/<6-digit number>`

The client must send the content of the file as the body of the request; if the body is empty, a
`400` (Bad Request) status code gets returned. If the complete block already exists in object storage,
a `409` (Conflict) status code gets returned. If an in-flight meta file (`uploading-meta.json`) doesn't
exist in object storage for the block in question, a `404` (Not Found) status code gets returned.

If the API request succeeds, the file gets uploaded with the given path to the block's directory in object storage,
and a `200` status code gets returned.

Requires [authentication](#authentication).

### Complete block upload

```
POST /api/v1/upload/block/{block}/finish
```

Initiates the completion of a TSDB block with a given ID to object storage. If the complete block already
exists in object storage, a `409` (Conflict) status code gets returned. If an in-flight meta file
(`uploading-meta.json`) doesn't exist in object storage for the block in question, a `404` (Not Found)
status code gets returned. If the compactor has reached its limit for the maximum
number of concurrent block upload validations, which is configured with `-compactor.max-block-upload-validation-concurrency`,
a `429` (Too Many Requests) will be returned.

If the API request succeeds, compactor will start the block validation in the background. If the background validation
passes block upload is finished by renaming in-flight meta file to `meta.json` in the block's directory.

This API endpoint returns `200` (OK) at the beginning of the validation. To further check state of the block upload,
use [Check block upload](#check-block-upload) API endpoint.

Requires [authentication](#authentication).

### Check block upload

```
GET /api/v1/upload/block/{block}/check
```

Returns state of the block upload. State is returned as JSON object with field `result`, with following possible values:

- `complete` -- block validation is complete, and block upload is now finished.
- `uploading` -- block is still being uploaded, and [Complete block upload](#complete-block-upload) has not yet been called on the block.
- `validating` -- block is being validated. Validation was started by call to [Complete block upload](#complete-block-upload) API.
- `failed` -- block validation has failed. Error message is available from `error` field of the returned JSON object.

**Example response**

```json
{ "result": "uploading" }
```

**Example response**

```json
{ "result": "failed", "error": "missing index file" }
```

Requires [authentication](#authentication).

### Tenant Delete Request

```
POST /compactor/delete_tenant
```

Request deletion of ALL tenant data for the tenant specified in the `X-Scope-OrgID` header. If authentication is disabled,
then the default `anonymous` tenant is deleted (configurable by `-auth.no-auth-tenant`).

Requires [authentication](#authentication).

### Tenant Delete Status

```
GET /compactor/delete_tenant_status
```

Returns status of tenant deletion.

#### Response schema

```json
{
  "tenant_id": "<id>",
  "blocks_deleted": true
}
```

The `blocks_deleted` field will be set to `true` if all the tenant's blocks have been deleted.

Requires [authentication](#authentication).

### Compactor tenants

```
GET /compactor/tenants
```

Displays a web page with the list of tenants that have blocks in the storage configured for the compactor.

### Compactor tenant planned jobs

```
GET /compactor/tenant/{tenant}/planned_jobs
```

Displays a web page listing planned compaction jobs computed from the bucket index for the given tenant.

## Overrides-exporter

### Overrides-exporter ring status

```
GET /overrides-exporter/ring
```

Displays a web page with the overrides-exporter hash ring status, including the state, healthy and last heartbeat time of each overrides-exporter.
The overrides-exporter ring is available only when `-overrides-exporter.ring.enabled` is set to `true`.
