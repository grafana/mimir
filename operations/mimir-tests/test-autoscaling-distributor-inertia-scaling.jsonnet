// Based on test-autoscaling.jsonnet. Renders the distributor ScaledObject with the inertia scaling triggers, which
// compute the CPU usage from the raw metrics by default.
local env = (import 'test-autoscaling.jsonnet') {
  _config+:: {
    autoscaling_distributor_inertia_scaling_enabled: true,
  },
};

// The same, but the CPU usage comes from a recording rule.
local recordedEnv = env {
  _config+:: {
    autoscaling_distributor_inertia_scaling_cpu_query:
      'namespace_deployment:distributor_cpu_usage:p95_15m{namespace="%(namespace)s",deployment="%(deployment)s"}',
  },
};

local inertiaQueries(scaledObject) = {
  [trigger.name]: trigger.metadata.query
  for trigger in scaledObject.spec.triggers
  if std.length(std.findSubstr('_cpu_inertia_', trigger.name)) > 0
};
local contains(haystack, needle) = std.length(std.findSubstr(needle, haystack)) > 0;

// The quantile is hold/window, and the subquery step is hold/12.
assert inertiaQueries(recordedEnv.distributor_scaled_object) == {
  cortex_distributor_cpu_inertia_1d_hpa_default: 'quantile_over_time(0.04167, (namespace_deployment:distributor_cpu_usage:p95_15m{namespace="default",deployment="distributor"})[1d:300s]) * 1000',
  cortex_distributor_cpu_inertia_7d_hpa_default: 'quantile_over_time(0.03571, (namespace_deployment:distributor_cpu_usage:p95_15m{namespace="default",deployment="distributor"})[7d:1800s]) * 1000',
} : 'unexpected inertia scaling queries: %s' % std.manifestJson(inertiaQueries(recordedEnv.distributor_scaled_object));

// Zone distributor ScaledObjects get pod matchers for the whole zone, which also match the pods of other Deployments
// in the zone, such as compartments. Both queries must select only the pods of their own Deployment, without weight.
local compartmentScaledObject(e) = e.newDistributorScaledObject('distributor-zone-a-compartment-0', 'pod=~"distributor-zone-a.*"', 0.5);
local defaultQueries = std.objectValues(inertiaQueries(compartmentScaledObject(env)));
local recordedQueries = std.objectValues(inertiaQueries(compartmentScaledObject(recordedEnv)));
assert std.length(defaultQueries) == 2
       && std.all([
         contains(query, 'pod=~"distributor-zone-a-compartment-0-[a-z0-9]+-[a-z0-9]+"')
         && !contains(query, 'pod=~"distributor-zone-a.*"')
         && std.endsWith(query, ') * 1000')
         for query in defaultQueries
       ]) :
       'expected the default inertia scaling queries to select the pods of their own Deployment, without weight';
assert std.length(recordedQueries) == 2
       && std.all([
         contains(query, 'deployment="distributor-zone-a-compartment-0"')
         && std.endsWith(query, ') * 1000')
         for query in recordedQueries
       ]) :
       'expected the recorded inertia scaling queries to select their own Deployment, without weight';

env
