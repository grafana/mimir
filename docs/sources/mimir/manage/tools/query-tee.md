---
aliases:
  - ../../operators-guide/tools/query-tee/
description: Use query-tee to compare query results and performance between two Grafana Mimir clusters.
menuTitle: Query-tee
title: Query-tee
weight: 30
---

# Query-tee

Query-tee is a standalone tool that you can use for testing purposes when comparing the query results and performance of two Grafana Mimir clusters.
The two Mimir clusters compared by query-tee must ingest the same series and samples.

Query-tee exposes Prometheus-compatible read API endpoints and acts as a proxy.
When query-tee receives a request, it performs the same request against the two backend Grafana Mimir clusters and tracks the response time of each backend, and compares the query results.

## Download query-tee

- Using Docker:

```bash
docker pull "grafana/query-tee:latest"
```

- Using a local binary:

Download the appropriate [release asset](https://github.com/grafana/mimir/releases/latest) for your operating system and architecture and make it executable.

For Linux with the AMD64 architecture, execute the following command:

```bash
curl -Lo query-tee https://github.com/grafana/mimir/releases/latest/download/query-tee-linux-amd64
chmod +x query-tee
```

## Configure query-tee

Query-tee requires the endpoints of the backend Grafana Mimir clusters.
You can configure the backend endpoints by setting the `-backend.endpoints` flag to a comma-separated list of HTTP or HTTPS URLs.

For each incoming request, query-tee clones the request and sends it to each configured backend.

{{< admonition type="note" >}}
You can configure query-tee proxy listening ports via the `-server.http-service-port` flag for the HTTP port and `server.grpc-service-port` flag for the gRPC port.
{{< /admonition >}}

## How query-tee works

This section describes how query-tee tool works.

### API endpoints

Query-tee accepts two types of requests:

1. HTTP requests on the configured `-server.http-service-port` flag (default port 80)
1. [HTTP over gRPC](https://github.com/weaveworks/common/tree/master/httpgrpc) requests on the configured `-server.grpc-service-port` flag (default port: 9095)

The following Prometheus API endpoints are supported by `query-tee`:

- `GET <prefix>/api/v1/query`
- `GET <prefix>/api/v1/query_range`
- `GET <prefix>/api/v1/query_exemplars`
- `GET <prefix>/api/v1/labels`
- `GET <prefix>/api/v1/label/{name}/values`
- `GET <prefix>/api/v1/series`
- `GET <prefix>/api/v1/metadata`
- `GET <prefix>/api/v1/alerts`
- `GET <prefix>/prometheus/config/v1/rules`
- `POST <prefix>/api/v1/read`
- `GET <prefix>/api/v1/format_query`
- `GET <prefix>/api/v1/cardinality/label_names`
- `GET <prefix>/api/v1/cardinality/label_values`
- `GET <prefix>/api/v1/cardinality/active_series`
- `GET <prefix>/api/v1/cardinality/active_native_histogram_metrics`
- `GET <prefix>/api/v1/search/metric_names`
- `GET <prefix>/api/v1/search/label_names`
- `GET <prefix>/api/v1/search/label_values`
- `GET <prefix>/api/v1/search/metadata`

The four cardinality endpoints require a preferred backend configured with `-backend.preferred`. Without a preferred backend, query-tee doesn't register these routes and returns HTTP 404 for requests to them. This prevents query-tee from buffering potentially large cardinality responses.

You can configure the `<prefix>` by setting the `-server.path-prefix` flag, which defaults to an empty string.

### Pass-through requests

Query-tee can optionally act as a transparent proxy for requests to routes not matching any of the supported API endpoints.
You can enable the pass-through support setting `-proxy.passthrough-non-registered-routes=true` and configuring a preferred backend using the `-backend.preferred` flag.
When pass-through is enabled, a request for an unsupported API endpoint is transparently proxied to the configured preferred backend.

### Authentication

Query-tee supports [HTTP basic authentication](https://developer.mozilla.org/en-US/docs/Web/HTTP/Authentication).
Query-tee can merge the HTTP basic authentication in the received request with the username and configured in a backend URL.

A request sent from query-tee to a backend includes HTTP basic authentication when one of the following conditions is met:

- If the backend endpoint URL is configured with both a username and password, then query-tee uses it.
- If the backend endpoint URL is configured only with a username, then query-tee keeps the configured username and injects the password received in the incoming request.
- If the backend endpoint URL is configured without a username and password, then query-tee forwards the authentication credentials found in the incoming request.

### Configure the backend

You can configure individual backend behavior using the `-backend.config-file` flag to specify a YAML or JSON configuration file.
Each key in the configuration file corresponds to a backend hostname, and the value contains the configuration for that backend.

The following configuration options are available for each backend:

- `request_headers`: Additional HTTP headers to send to this backend
- `request_proportion`: Proportion of requests to send to this backend. Set between 0.0 -1.0. This value overrides the global `-proxy.secondary-backends-request-proportion` setting for this backend.
- `min_data_queried_age`: Minimum time threshold for time-based query routing (Go duration format like "24h", "168h", "1h30m"). Default is "0s", which means to serve all queries.
- `exclude_tenants`: List of tenant IDs (as found in the `X-Scope-OrgID` header) whose requests must not be sent to this backend. This setting has no effect on the preferred backend, which always receives all traffic.
- `include_tenants`: List of tenant IDs (as found in the `X-Scope-OrgID` header) whose requests are the only ones sent to this backend. This setting has no effect on the preferred backend, which always receives all traffic. It cannot be combined with `exclude_tenants`.

#### Backend configuration examples

JSON configuration example:

```json
{
  "prometheus-main": {
    "request_headers": {
      "X-Storage-Tier": ["main"]
    }
  },
  "prometheus-hot": {
    "request_headers": {
      "X-Storage-Tier": ["hot"],
      "Cache-Control": ["no-store"]
    },
    "request_proportion": 1.0,
    "min_data_queried_age": "0s"
  },
  "prometheus-cold": {
    "request_headers": {
      "X-Storage-Tier": ["warm"],
      "Cache-Control": ["no-store"]
    },
    "request_proportion": 1.0,
    "min_data_queried_age": "6h"
  }
}
```

YAML configuration example:

```yaml
prometheus-main:
  request_headers:
    X-Storage-Tier: ["main"]
prometheus-hot:
  request_headers:
    X-Storage-Tier: ["hot"]
    Cache-Control: ["no-store"]
  request_proportion: 1.0
  min_data_queried_age: "0s" # serves all queries
prometheus-cold:
  request_headers:
    X-Storage-Tier: ["warm"]
    Cache-Control: ["no-store"]
  request_proportion: 1.0
  min_data_queried_age: "6h" # 6 hours
```

### Select backends

You can use query-tee to either send requests to all backends, or to send a proportion of requests to all backends and the remaining requests to only the preferred backend.

#### Configure request proportion

You can configure request proportions in two ways:

1. Global setting: Use the `-proxy.secondary-backends-request-proportion` CLI flag to set the default proportion for all secondary backends.
2. Per-backend setting: Use the `request_proportion` field in the backend configuration file to override the global setting for individual backends.

For example, if you set the `-proxy.secondary-backends-request-proportion` CLI flag to `1.0`, then all requests are sent to all backends.
Alternatively, if you set the `-proxy.secondary-backends-request-proportion` CLI flag to `0.2`, then 20% of requests are sent to all backends, and the remaining 80% of requests are sent only to your preferred backend.

Per-backend request proportions take precedence over the global setting. In the previous configuration example, `prometheus-warm` would receive 80% of requests and `prometheus-cold` would receive 50% of requests, regardless of the global setting.

#### Configure time-based routing

You can configure backends to only serve queries based on the time range of the requested data using the `min_data_queried_age` setting. This is useful for implementing tiered storage architectures where different backends store data for different time periods.

**How time-based routing works:**

- A backend with `min_data_queried_age: "24h"` only serves queries where the minimum query time is within the last 24 hours.
- A backend with `min_data_queried_age: "0s"`, the default, serves all queries regardless of their time range.
- The preferred backend is always included regardless of its time threshold.
- Range queries, meaning`/api/v1/query_range`, use earliest time between the `start` and `end` parameters.
- Instant queries, meaning `/api/v1/query` use, the `time` parameter or, if not specified, the current time.

Example:

With the preceding configuration example:

- Recent queries (< 6 hours old) are sent to `prometheus-main` and `prometheus-hot` only. This excludes `prometheus-cold`.
- Old queries (> 6 hours old) are sent to all backends, meaning `prometheus-main`, `prometheus-hot`, and `prometheus-cold`.

This allows you to route queries to appropriate storage tiers based on data age, optimizing both performance and cost.

{{< admonition type="note" >}}
The `min_data_queried_age` field supports Go duration format. Valid time units are `ns`, `us` (or `µs`), `ms`, `s`, `m`, `h`. Examples: `"30s"`, `"15m"`, `"24h"`, `"168h"` (7 days), `"1h30m"`. Days are not supported directly; use hours instead (e.g., `"168h"` for 7 days).
{{< /admonition >}}

#### Configure tenant-based routing

You can prevent a backend from receiving requests for specific tenants using the `exclude_tenants` setting, or restrict a backend to specific tenants using the `include_tenants` setting.
The ability to exclude or include certain users in the query-tee is useful when you intend to only mirror a subset of the queries received by a Mimir cluster to another one.

**How tenant-based routing works:**

- query-tee reads the tenant IDs from the incoming request's `X-Scope-OrgID` header. Multiple tenants may be present, separated by `|`.
- A backend with `exclude_tenants: ["1", "2"]` does not receive requests whose tenant is `1` or `2`.
- A request that targets multiple tenants is skipped for a backend only when all of its tenants are excluded. A request mixing excluded and non-excluded tenants is still forwarded.
- A backend with `include_tenants: ["1", "2"]` only receives requests whose tenant is `1` or `2`.
- A request that targets multiple tenants is sent to a backend with `include_tenants` only when all of its tenants are included.
- A backend can set either `exclude_tenants` or `include_tenants`, but not both.
- Requests without an `X-Scope-OrgID` header are sent to all backends, except backends with `include_tenants`.
- The preferred backend always receives all traffic, so `exclude_tenants` and `include_tenants` cannot be set on it.

Example:

```yaml
prometheus-main: {} # preferred backend, receives all tenants
prometheus-secondary:
  exclude_tenants: ["1", "2"] # receives every tenant except 1 and 2
prometheus-tertiary:
  include_tenants: ["3"] # receives only tenant 3
```

### Backend response selection

Query-tee enables you to configure a preferred backend that selects the response to send back to the client.
Query-tee returns the `Content-Type` header, HTTP status code, and body of the response from the preferred backend.
The preferred backend can be configured via `-backend.preferred=<hostname>`.
The value of the preferred backend configuration option must be the hostname of one of the configured backends.

When a preferred backend is configured, query-tee always returns the response from the preferred backend.
If a request is sent only to the preferred backend, or no response comparator is active for the route, query-tee streams the preferred response to the client without buffering the full response body in memory.
Normal HTTP buffering still applies; query-tee does not explicitly flush each response chunk.
When no comparator is active, query-tee reads and discards secondary response bodies while still recording backend status and duration. Secondary requests can finish after the preferred response is returned to the client.
Requests that compare responses from multiple backends, or that have no preferred backend, still buffer response bodies.

When streaming, `-backend.read-timeout` applies to the entire backend request and response transfer, including time spent writing to the client.
A large response or a slow client can exhaust this timeout and interrupt the response, even if the backend is healthy.
If the timeout interrupts a backend body read, query-tee records a backend error and aborts the client response.
Unlike streaming, buffered responses are written to the client after the backend timeout is released.

When a preferred backend is not configured, query-tee uses the following algorithm to select the backend response to send back to the client:

1. If at least one backend response status code is 2xx or 4xx, query-tee selects the first received response whose status code is 2xx or 4xx.
1. If no backend response status code is 2xx or 4xx, query-tee selects the first received response regardless of the status code.

{{< admonition type="note" >}}
Query-tee considers a 4xx response as a valid response to select because a 4xx status code is generally an invalid request and not a server-side issue.
{{< /admonition >}}

### Backend results comparison

You can use query-tee to compare query results received from multiple backends.
The query results comparison can be enabled setting the flag `-proxy.compare-responses=true` and requires that:

1. You've configured at least two backends by setting `-backend.endpoints`.
1. You've configured a preferred backend by setting `-backend.preferred`.

When you enable the query results comparison, query-tee compares the response received from the preferred backend against each secondary backend individually and logs a message for each query whose results don't match. Query-tee keeps track of the number of successful and failed comparison through the metric `cortex_querytee_responses_compared_total`, with separate metrics for each secondary backend.

By default, query-tee considers equivalent error messages as matching, even if they are not exactly the same.
This ensures that comparison does not fail for known situations where error messages are non-deterministic.
Set `-proxy.compare-exact-error-matching=true` to require that error messages match exactly.

{{< admonition type="note" >}}
Query-tee compares floating point sample values with a tolerance that you can configure with the `-proxy.value-comparison-tolerance` option.

The configured tolerance prevents false positives due to differences in floating point values rounding introduced by the non-deterministic series ordering within the Prometheus PromQL engine.
{{< /admonition >}}

{{< admonition type="note" >}}
The default value of `-proxy.compare-skip-recent-samples` is two minutes.
This means points within results with a timestamp within two minutes of the current time aren't compared.
This prevents false positives due to racing with ingestion, and, if the query selects the output of recording rules, rule evaluation.

If either Mimir cluster is running with a non-default value of `-ruler.evaluation-delay-duration`, you should set `-proxy.compare-skip-recent-samples` to one minute more than the value of `-ruler.evaluation-delay-duration`.
{{< /admonition >}}

### Slow query log

You can configure query-tee to log requests that take longer than the fastest backend by setting the flag `-proxy.log-slow-query-response-threshold`.

The default value is `10s` which logs requests that are ten seconds slower than the fastest backend.

To disable slow query logging, set `-proxy.log-slow-query-response-threshold` to `0`.

### Exported metrics

Query-tee exposes the following Prometheus metrics at the `/metrics` endpoint listening on the port configured via the flag `-server.metrics-port`:

```bash
# HELP cortex_querytee_backend_request_duration_seconds Time (in seconds) spent serving requests.
# TYPE cortex_querytee_backend_request_duration_seconds histogram
cortex_querytee_backend_request_duration_seconds_bucket{backend="<hostname>",method="<method>",route="<route>",status_code="<status>",le="<bucket>"}
cortex_querytee_backend_request_duration_seconds_sum{backend="<hostname>",method="<method>",route="<route>",status_code="<status>"}
cortex_querytee_backend_request_duration_seconds_count{backend="<hostname>",method="<method>",route="<route>",status_code="<status>"}

# HELP cortex_querytee_responses_total Total number of responses sent back to the client by the selected backend.
# TYPE cortex_querytee_responses_total counter
cortex_querytee_responses_total{backend="<hostname>",method="<method>",route="<route>"}

# HELP cortex_querytee_responses_compared_total Total number of responses compared per route name by result.
# TYPE cortex_querytee_responses_compared_total counter
cortex_querytee_responses_compared_total{route="<route>",secondary_backend="<hostname>",result="<success|fail|skip>"}
```

When query-tee streams a response from the preferred backend, `cortex_querytee_backend_request_duration_seconds` includes time spent writing to the client.

Additionally, if backend results comparison is configured, two native histograms are available:

- `cortex_querytee_backend_response_relative_duration_seconds{route="<route>",secondary_backend="<hostname>"}`: Time (in seconds) of the secondary backend minus the preferred backend, for each secondary backend.
- `cortex_querytee_backend_response_relative_duration_proportional{route="<route>",secondary_backend="<hostname>"}`: Response time of the secondary backend minus the preferred backend, as a proportion of the preferred backend response time.

### Ruler remote operational mode test

When the ruler is configured with the [remote evaluation mode](../../../references/architecture/components/ruler/) you can use query-tee to compare rule evaluations too.
To test ruler evaluations with query-tee, set the `-ruler.query-frontend.address` CLI flag or its respective YAML configuration parameter for the ruler with query-tee's gRPC address:

```
ruler:
  query_frontend:
    address: "dns://query-tee:9095"
```

When the ruler evaluates a rule, the test flow is the following:

1. ruler sends gRPC request to query-tee
1. query-tee forwards the request to the query-frontend backends configured setting the `-backend.endpoints` CLI flag
1. query-tee receives the response from the query-frontend and forwards the result (based on the preferred backend) to the ruler
