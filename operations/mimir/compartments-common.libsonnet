local jsonpath = import 'github.com/jsonnet-libs/xtd/jsonpath.libsonnet';

{
  _config+:: {
    // Whether the compartments architecture is enabled.
    compartments_enabled: false,

    // Number of read and write compartments.
    compartments_read_count: 1,
    compartments_write_count: 1,

    // Number of write compartments whose Kafka cluster the consumers (ingesters, block-builders,
    // block-builder-schedulers, query-frontends) read. To add a write compartment, first increase this
    // setting and wait until every consumer runs with it, then increase compartments_write_count.
    compartments_write_consumers_count: self.compartments_write_count,

    // Kafka topic produced/consumed per read compartment. Must contain the '<read-compartment-id>'
    // placeholder, which Mimir replaces with the read compartment index at runtime.
    compartments_ingest_storage_kafka_topic: 'ingest-rc-<read-compartment-id>',

    // Kafka cluster address template for compartment components. Carries the '<write-compartment-id>'
    // placeholder, which Mimir replaces with the write compartment index at runtime (distributors target
    // their own cluster; ingesters consume from every write compartment's cluster). Mimir's jsonnet does
    // not deploy Kafka, so this is a fictitious address mirroring the non-compartment default.
    compartments_ingest_storage_kafka_address: 'kafka-wc-<write-compartment-id>.%(namespace)s.svc.%(cluster_domain)s:9092' % $._config,

    // Blocks-storage bucket per read compartment. Must contain the '<read-compartment-id>' placeholder,
    // which the querier replaces with each read compartment index to read that compartment's bucket (each
    // read compartment's store-gateways and compactors own a dedicated bucket).
    compartments_blocks_storage_bucket_name: '%s-rc-<read-compartment-id>' % $._config.blocks_storage_bucket_name,
  },

  assert $._config.compartments_read_count >= 1 : 'compartments_read_count must be >= 1',
  assert $._config.compartments_write_count >= 1 : 'compartments_write_count must be >= 1',
  assert $._config.compartments_write_consumers_count >= $._config.compartments_write_count
         : 'compartments_write_consumers_count must be >= compartments_write_count',

  assert !$._config.compartments_enabled || $._config.ruler_remote_evaluation_enabled
         : 'compartments require ruler remote rule evaluation (ruler_remote_evaluation_enabled)',

  assert !$._config.compartments_enabled || std.length(std.findSubstr('<read-compartment-id>', $._config.compartments_blocks_storage_bucket_name)) > 0
         : 'compartments_blocks_storage_bucket_name must contain the "<read-compartment-id>" placeholder',

  // Concrete blocks-storage bucket name for the given read compartment, resolving the
  // '<read-compartment-id>' placeholder in compartments_blocks_storage_bucket_name.
  mimirBlocksStorageCompartmentBucketName(compartmentID):: std.strReplace($._config.compartments_blocks_storage_bucket_name, '<read-compartment-id>', std.toString(compartmentID)),

  // Concrete Kafka topic for the given read compartment, resolving the '<read-compartment-id>' placeholder
  // in compartments_ingest_storage_kafka_topic.
  mimirIngestStorageCompartmentKafkaTopic(compartmentID):: std.strReplace($._config.compartments_ingest_storage_kafka_topic, '<read-compartment-id>', std.toString(compartmentID)),

  // The blocks-storage bucket-name CLI flag for the configured storage backend.
  mimirBlocksStorageBucketNameFlag::
    if $._config.storage_backend == 'gcs' then 'blocks-storage.gcs.bucket-name'
    else if $._config.storage_backend == 's3' then 'blocks-storage.s3.bucket-name'
    else if $._config.storage_backend == 'azure' then 'blocks-storage.azure.container-name'
    else error 'compartments do not support the "%s" storage backend' % $._config.storage_backend,

  // Common CLI args shared by every compartment-aware Mimir component.
  mimirCompartmentsCommonArgs:: {
    'compartments.enabled': true,
    'compartments.read.num-compartments': $._config.compartments_read_count,
    'compartments.write.num-compartments': $._config.compartments_write_consumers_count,
    'ingest-storage.kafka.topic': $._config.compartments_ingest_storage_kafka_topic,
  },

  // Apply a mixin to every compartment entry in a compartments resource map.
  // Pass super.fieldName as compartmentMap to match the established super-in-for-clause convention.
  // mixin can be either a static object applied to all compartments, or a function(compartmentIdx)
  // that returns a per-compartment mixin.
  // Example: foo_zone_a_deployments+: $.mimirCompartmentsOverrides(super.foo_zone_a_deployments, someMixin),
  // Example: foo_zone_a_compartments_args+: $.mimirCompartmentsOverrides(super.foo_zone_a_compartments_args, function(compartmentIdx) { 'compartment-id': compartmentIdx }),
  mimirCompartmentsOverrides(compartmentMap, mixin):: {
    [compartmentKey]+: if std.isFunction(mixin) then mixin(std.parseInt(std.split(compartmentKey, '_')[1])) else mixin
    for compartmentKey in std.objectFields(compartmentMap)
  },

  // Creates a { compartment_0: …, compartment_1: … } resource map when enabled, otherwise returns {}.
  // fn is called with the compartment index (integer) for each compartment in [0, numCompartments).
  // excludedCompartments skips the given compartment indexes from the map; it's meant only for
  // autoscaling resources (ScaledObjects, ReplicaTemplates) — workload maps must keep every compartment.
  // Usage: foo_zone_a_deployments: $.mimirCompartmentsCreateIf(isEnabled && isZoneAEnabled, numCompartments,
  //          function(compartment) $.newFooCompartmentDeployment('a', compartment, …)),
  mimirCompartmentsCreateIf(enabled, numCompartments, fn, excludedCompartments=[]):: if !enabled then {} else {
    ['compartment_%d' % compartment]: fn(compartment)
    for compartment in std.range(0, numCompartments - 1)
    if !std.member(excludedCompartments, compartment)
  },

  // Validates a component's paired per-compartment autoscaling disable knobs:
  // disabledCompartments (compartment indexes whose ScaledObject must not render) and
  // staticReplicas ({ compartment_<id>: <replicas> } entries for exactly those compartments).
  // Returns a human-readable error string, or null when the configuration is valid.
  //
  // When a compartmentized component gains per-compartment ScaledObjects, give it the paired
  // autoscaling_<component>_disabled_compartments / <component>_compartment_static_replicas
  // knobs too: pass the disabled list as mimirCompartmentsCreateIf's excludedCompartments for
  // the ScaledObject map, branch the workloads between the replica strip and an explicit
  // static replica count (never layer one on the other — the strip hides the replicas field),
  // and assert on this validator. See compartments-compactor.libsonnet for the simplest
  // worked example.
  validateMimirCompartmentsAutoscalingDisabledKnobs(disabledKnobName, disabledCompartments, staticReplicasKnobName, staticReplicas, numCompartments, autoscalingKnobName, autoscalingEnabled)::
    local isInt(v) = std.isNumber(v) && v == std.floor(v);

    local shapeError =
      if !std.isArray(disabledCompartments) then
        '%s must be a list of compartment indexes.' % disabledKnobName
      else if !std.isObject(staticReplicas) then
        '%s must be an object mapping "compartment_<id>" keys to replica counts.' % staticReplicasKnobName
      else null;

    local idError(id) =
      if !isInt(id) then
        '%s contains %s, but compartment indexes must be integers.' % [disabledKnobName, std.toString(id)]
      else if id < 0 || id >= numCompartments then
        '%s contains compartment index %d, but only compartments [0, %d) exist; remove the out-of-range index or raise the compartment count.' % [disabledKnobName, id, numCompartments]
      else null;

    local pairingError(id) =
      local key = 'compartment_%d' % id;
      if !std.objectHas(staticReplicas, key) then
        'compartment %d is listed in %s, so its ScaledObject is not rendered and its replica count is no longer autoscaler-owned; set an explicit count via %s: { %s: <replicas> }.' % [id, disabledKnobName, staticReplicasKnobName, key]
      else if !isInt(staticReplicas[key]) || staticReplicas[key] <= 0 then
        '%s.%s must be an integer greater than 0.' % [staticReplicasKnobName, key]
      else null;

    local staleKeyError(key) =
      if !std.member(['compartment_%d' % id for id in disabledCompartments], key) then
        '%s has entry "%s", but that compartment is not listed in %s: static replicas apply only to compartments whose autoscaling is disabled; remove the entry or add the compartment to %s.' % [staticReplicasKnobName, key, disabledKnobName, disabledKnobName]
      else null;

    // Defer each check so the pairing and stale-key checks only format validated integer IDs.
    local checks =
      [function() shapeError] +
      (
        if shapeError != null then [] else
          [function() idError(id) for id in disabledCompartments] +
          [
            function() if std.length(std.set(disabledCompartments)) != std.length(disabledCompartments) then
              '%s contains duplicate compartment indexes.' % disabledKnobName
            else null,
            function() if std.length(disabledCompartments) > 0 && !autoscalingEnabled then
              '%s is set but %s is false: with the component-level autoscaling switch off, no compartment renders a ScaledObject, so a per-compartment disable list has no effect; remove the entries or enable %s.' % [disabledKnobName, autoscalingKnobName, autoscalingKnobName]
            else null,
          ] +
          [function() pairingError(id) for id in disabledCompartments] +
          [function() staleKeyError(key) for key in std.objectFields(staticReplicas)]
      );

    std.foldl(function(firstError, check) if firstError != null then firstError else check(), checks, null),

  // Base (empty) per-compartment caching config.
  blocks_chunks_zone_a_caching_configs:: $.mimirCompartmentsCreateIf(true, $._config.compartments_read_count, function(c) {}),
  blocks_chunks_zone_b_caching_configs:: $.mimirCompartmentsCreateIf(true, $._config.compartments_read_count, function(c) {}),
  blocks_chunks_zone_c_caching_configs:: $.mimirCompartmentsCreateIf(true, $._config.compartments_read_count, function(c) {}),

  // Validates that per-compartment Deployments/StatefulSets configuration options are correctly
  // parameterised for the compartment they belong to.
  validateMimirCompartmentsConfig(resourceNames)::
    local root = $;
    local addressFlag = '-ingest-storage.kafka.address';
    local topicFlag = '-ingest-storage.kafka.topic';
    local blocksBucketFlag = '-' + root.mimirBlocksStorageBucketNameFlag;
    local writeIdSuffix = '.write-compartment-id';
    local readIdSuffix = '.read-compartment-id';
    local writePlaceholder = '<write-compartment-id>';
    local readPlaceholder = '<read-compartment-id>';

    local isDigit(c) = std.length(std.findSubstr(c, '0123456789')) > 0;

    // Whether s contains token not immediately followed by a digit, so "-wc-1" doesn't match "-wc-10".
    local containsIdToken(s, token) =
      std.foldl(
        function(found, idx)
          found || (local after = idx + std.length(token); after >= std.length(s) || !isDigit(s[after])),
        std.findSubstr(token, s),
        false
      );

    // Integer id that follows the last occurrence of marker in name.
    local idAfterMarker(name, marker) =
      local indices = std.findSubstr(marker, name);
      local start = indices[std.length(indices) - 1] + std.length(marker);
      std.parseInt(std.substr(name, start, std.length(name) - start));

    // {kind: 'write'|'read', id: int} extracted from a resource name, or {kind: 'global'} when the resource
    // belongs to no compartment (e.g. the query-frontend or querier, which span the whole topology).
    local extractCompartment(name) =
      if std.length(std.findSubstr('-wc-', name)) > 0 then
        { kind: 'write', id: idAfterMarker(name, '-wc-') }
      else if std.length(std.findSubstr('-rc-', name)) > 0 then
        { kind: 'read', id: idAfterMarker(name, '-rc-') }
      else
        { kind: 'global' };

    // Value of a "-flag=value" CLI arg in a container, or null if absent.
    local flagValue(container, flag) =
      if std.objectHas(container, 'args') then
        local prefix = flag + '=';
        local matching = std.filter(function(arg) std.isString(arg) && std.startsWith(arg, prefix), container.args);
        if std.length(matching) == 0 then null else std.substr(matching[0], std.length(prefix), std.length(matching[0]))
      else
        null;

    // First "-flag=value" CLI arg whose flag name ends with suffix, as {flag, value}, or null if absent.
    local flagBySuffix(container, suffix) =
      if !std.objectHas(container, 'args') then
        null
      else
        local matching = std.filter(
          function(arg)
            std.isString(arg) && std.startsWith(arg, '-') &&
            (local eq = std.findSubstr('=', arg);
             std.length(eq) > 0 && std.endsWith(std.substr(arg, 0, eq[0]), suffix)),
          container.args
        );
        if std.length(matching) == 0 then
          null
        else
          local arg = matching[0];
          local eq = std.findSubstr('=', arg)[0];
          { flag: std.substr(arg, 0, eq), value: std.substr(arg, eq + 1, std.length(arg) - eq - 1) };

    local validateKafkaAddress(name, compartment, container) =
      local value = flagValue(container, addressFlag);
      if value == null then
        null
      else if compartment.kind == 'write' then
        if std.length(std.findSubstr(writePlaceholder, value)) > 0 then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but write compartment %d must target its own Kafka cluster (the address must contain "-wc-%d", not the "%s" placeholder).' % [name, addressFlag, value, compartment.id, compartment.id, writePlaceholder]
        else if !containsIdToken(value, '-wc-%d' % compartment.id) then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but write compartment %d must target its own Kafka cluster (the address must contain "-wc-%d").' % [name, addressFlag, value, compartment.id, compartment.id]
        else
          null
      else if std.length(std.findSubstr(writePlaceholder, value)) == 0 then
        if compartment.kind == 'read' then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but a read compartment consumes from every write compartment\'s Kafka cluster, so the address must contain the "%s" placeholder.' % [name, addressFlag, value, writePlaceholder]
        else
          'The Deployment or StatefulSet "%s" sets "%s=%s", but a global deployment reads from every write compartment\'s Kafka cluster, so the address must contain the "%s" placeholder.' % [name, addressFlag, value, writePlaceholder]
      else
        null;

    local validateKafkaTopic(name, compartment, container) =
      local value = flagValue(container, topicFlag);
      if value == null then
        null
      else if compartment.kind == 'read' then
        if std.length(std.findSubstr(readPlaceholder, value)) > 0 then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but read compartment %d consumes a single topic (the topic must contain "-rc-%d", not the "%s" placeholder).' % [name, topicFlag, value, compartment.id, compartment.id, readPlaceholder]
        else if !containsIdToken(value, '-rc-%d' % compartment.id) then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but read compartment %d consumes a single topic (the topic must contain "-rc-%d").' % [name, topicFlag, value, compartment.id, compartment.id]
        else
          null
      else if std.length(std.findSubstr(readPlaceholder, value)) == 0 then
        if compartment.kind == 'write' then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but a write compartment produces to every read compartment\'s topic, so the topic must contain the "%s" placeholder.' % [name, topicFlag, value, readPlaceholder]
        else
          'The Deployment or StatefulSet "%s" sets "%s=%s", but a global deployment queries every read compartment\'s topic, so the topic must contain the "%s" placeholder.' % [name, topicFlag, value, readPlaceholder]
      else
        null;

    // The blocks-storage bucket is per read compartment. A read compartment must point at its own bucket
    // (name contains "-rc-<id>") or keep the "<read-compartment-id>" placeholder; any other deployment that
    // sets a blocks bucket must keep the placeholder, since one concrete bucket can't serve every compartment.
    local validateBlocksBucket(name, compartment, container) =
      local value = flagValue(container, blocksBucketFlag);
      if value == null then
        null
      else if std.length(std.findSubstr(readPlaceholder, value)) > 0 then
        null
      else if compartment.kind == 'read' then
        if !containsIdToken(value, '-rc-%d' % compartment.id) then
          'The Deployment or StatefulSet "%s" sets "%s=%s", but read compartment %d uses its own blocks-storage bucket (the bucket name must contain "-rc-%d" or the "%s" placeholder).' % [name, blocksBucketFlag, value, compartment.id, compartment.id, readPlaceholder]
        else
          null
      else
        'The Deployment or StatefulSet "%s" sets "%s=%s", but only a read compartment owns a dedicated blocks-storage bucket, so a bucket name here must contain the "%s" placeholder to address every read compartment.' % [name, blocksBucketFlag, value, readPlaceholder];

    // A "<kind>-compartment-id" flag must appear only on a matching compartment, and its value must
    // equal the id encoded in the resource name.
    local validateCompartmentId(name, compartment, container, suffix, kind) =
      local found = flagBySuffix(container, suffix);
      if found == null then
        null
      else if compartment.kind != kind then
        'The Deployment or StatefulSet "%s" sets "%s=%s", but it does not belong to a %s compartment.' % [name, found.flag, found.value, kind]
      else if found.value != std.toString(compartment.id) then
        'The Deployment or StatefulSet "%s" sets "%s=%s", but it belongs to %s compartment %d (the id must match the compartment).' % [name, found.flag, found.value, compartment.kind, compartment.id]
      else
        null;

    local validateWriteCompartmentId(name, compartment, container) =
      validateCompartmentId(name, compartment, container, writeIdSuffix, 'write');

    local validateReadCompartmentId(name, compartment, container) =
      validateCompartmentId(name, compartment, container, readIdSuffix, 'read');

    local validateContainer(name, compartment, container) =
      std.foldl(
        function(firstError, validator) if firstError != null then firstError else validator(name, compartment, container),
        [validateKafkaAddress, validateKafkaTopic, validateBlocksBucket, validateWriteCompartmentId, validateReadCompartmentId],
        null
      );

    local validateResource(resource) =
      if resource == null then
        null
      else
        local name = resource.metadata.name;
        local compartment = extractCompartment(name);
        local containers = jsonpath.getJSONPath(resource, 'spec.template.spec.containers', []);
        std.foldl(
          function(firstError, container) if firstError != null then firstError else validateContainer(name, compartment, container),
          containers,
          null
        );

    local getResourceName(value) =
      if std.isObject(value) && std.objectHas(value, 'metadata') && std.objectHas(value.metadata, 'name') then value.metadata.name else null;

    local validateResourceSet(resourceOrSet) =
      if getResourceName(resourceOrSet) != null then
        validateResource(resourceOrSet)
      else if std.isObject(resourceOrSet) then
        std.foldl(
          function(firstError, key) if firstError != null then firstError else validateResource(resourceOrSet[key]),
          std.objectFields(resourceOrSet),
          null
        )
      else
        null;

    std.foldl(
      function(firstError, resourceName) if firstError != null then firstError else validateResourceSet(root[resourceName]),
      resourceNames,
      null
    ),
}
