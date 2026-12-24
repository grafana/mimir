// Tests that compartments_write_consumers_count sets the number of write compartments of every component,
// while compartments_write_count still sets the number of distributor pools.
local env = (import 'test-compartments.jsonnet') {
  _config+:: {
    compartments_write_count: 2,
    compartments_write_consumers_count: 3,
  },
};

local hasFlag(resource) = std.member(resource.spec.template.spec.containers[0].args, '-compartments.write.num-compartments=3');

assert std.objectFields(env.distributor_zone_a_deployments) == ['compartment_0', 'compartment_1'];
assert std.objectFields(env.distributor_zone_a_scaled_objects) == ['compartment_0', 'compartment_1'];

assert hasFlag(env.distributor_zone_a_deployments.compartment_0);
assert hasFlag(env.ingester_zone_a_statefulsets.compartment_0);
assert hasFlag(env.block_builder_deployments.compartment_0);
assert hasFlag(env.block_builder_scheduler_statefulsets.compartment_0);
assert hasFlag(env.query_frontend_zone_a_deployment);
assert hasFlag(env.store_gateway_zone_a_statefulsets.compartment_0);
assert hasFlag(env.compactor_statefulsets.compartment_0);

{}
