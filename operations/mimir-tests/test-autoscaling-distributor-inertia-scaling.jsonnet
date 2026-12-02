// Based on test-autoscaling.jsonnet. Renders the distributor ScaledObject with the inertia scaling triggers, which read
// the CPU usage from a recording rule.
local env = (import 'test-autoscaling.jsonnet') {
  _config+:: {
    autoscaling_distributor_inertia_scaling_enabled: true,
    autoscaling_distributor_inertia_scaling_cpu_query:
      'namespace_deployment:distributor_cpu_usage:p95_15m{namespace="%(namespace)s",deployment="%(deployment)s"}',
  },
};

local inertiaQueries(scaledObject) = {
  [trigger.name]: trigger.metadata.query
  for trigger in scaledObject.spec.triggers
  if std.length(std.findSubstr('_cpu_inertia_', trigger.name)) > 0
};

// The quantile is hold/window, and the subquery step is hold/12.
assert inertiaQueries(env.distributor_scaled_object) == {
  cortex_distributor_cpu_inertia_1d_hpa_default: 'quantile_over_time(0.04167, (namespace_deployment:distributor_cpu_usage:p95_15m{namespace="default",deployment="distributor"})[1d:300s]) * 1000',
  cortex_distributor_cpu_inertia_7d_hpa_default: 'quantile_over_time(0.03571, (namespace_deployment:distributor_cpu_usage:p95_15m{namespace="default",deployment="distributor"})[7d:1800s]) * 1000',
} : 'unexpected inertia scaling queries: %s' % std.manifestJson(inertiaQueries(env.distributor_scaled_object));

// The query selects the Deployment of the ScaledObject, and isn't weighted.
local compartmentQueries = inertiaQueries(env.newDistributorScaledObject('distributor-zone-a-compartment-0', 'pod=~"distributor-zone-a.*"', 0.5));
assert std.length(compartmentQueries) == 2
       && std.all([
         std.length(std.findSubstr('deployment="distributor-zone-a-compartment-0"', query)) > 0
         && std.endsWith(query, ') * 1000')
         for query in std.objectValues(compartmentQueries)
       ]) :
       'expected the inertia scaling queries to select their own Deployment, without weight';

env
