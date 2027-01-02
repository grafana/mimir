(import 'alerts-utils.libsonnet') {
  local alertGroups = [
    {
      name: 'mimir_blocks_alerts',
      rules: [
        {
          // Alert if the ingester has not shipped any block in the last 4h. It also checks cortex_ingester_ingested_samples_total
          // to avoid false positives on ingesters not receiving any traffic yet (eg. a newly created cluster).
          alert: $.alertName('IngesterNotShippingBlocks'),
          'for': '15m',
          expr: |||
            (min by(%(alert_aggregation_labels)s, %(per_instance_label)s) (time() - cortex_ingester_shipper_last_successful_upload_timestamp_seconds) > 60 * 60 * 4)
            and
            (max by(%(alert_aggregation_labels)s, %(per_instance_label)s) (cortex_ingester_shipper_last_successful_upload_timestamp_seconds) > 0)
            and
            # Only if the ingester has ingested samples over the last 4h.
            (max by(%(alert_aggregation_labels)s, %(per_instance_label)s) (max_over_time(%(alert_aggregation_rule_prefix)s_%(per_instance_label)s:cortex_ingester_ingested_samples_total:rate%(rate_interval)s[4h])) > 0)
            and
            # Only if the ingester was ingesting samples 4h ago. This protects against the case where the ingester replica
            # had ingested samples in the past, then no traffic was received for a long period and then it starts
            # receiving samples again. Without this check, the alert would fire as soon as it gets back receiving
            # samples, while the a block shipping is expected within the next 4h.
            (max by(%(alert_aggregation_labels)s, %(per_instance_label)s) (max_over_time(%(alert_aggregation_rule_prefix)s_%(per_instance_label)s:cortex_ingester_ingested_samples_total:rate%(rate_interval)s[1h] offset 4h)) > 0)
            # And only if blocks aren't shipped by the block-builder.
            unless on (%(alert_aggregation_labels)s)
            (max by (%(alert_aggregation_labels)s) (max_over_time(cortex_blockbuilder_tsdb_last_successful_compact_and_upload_timestamp_seconds[30m])) > 0)
          ||| % {
            alert_aggregation_labels: $._config.alert_aggregation_labels,
            per_instance_label: $._config.per_instance_label,
            alert_aggregation_rule_prefix: $._config.alert_aggregation_rule_prefix,
            rate_interval: $.rateInterval('1m'),
          },
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester {{ $labels.%(per_instance_label)s }} in %(alert_aggregation_variables)s has not shipped any block in the last 4 hours.' % $._config,
          },
        },
        {
          // Alert if the ingester has not shipped any block since start. It also checks cortex_ingester_ingested_samples_total
          // to avoid false positives on ingesters not receiving any traffic yet (eg. a newly created cluster).
          alert: $.alertName('IngesterNotShippingBlocksSinceStart'),
          'for': '4h',
          expr: |||
            (max by(%(alert_aggregation_labels)s, %(per_instance_label)s) (cortex_ingester_shipper_last_successful_upload_timestamp_seconds) == 0)
            and
            (max by(%(alert_aggregation_labels)s, %(per_instance_label)s) (max_over_time(%(alert_aggregation_rule_prefix)s_%(per_instance_label)s:cortex_ingester_ingested_samples_total:rate%(rate_interval)s[4h])) > 0)
            # Only if blocks aren't shipped by the block-builder.
            unless on (%(alert_aggregation_labels)s)
            (max by (%(alert_aggregation_labels)s) (max_over_time(cortex_blockbuilder_tsdb_last_successful_compact_and_upload_timestamp_seconds[30m])) > 0)
          ||| % {
            alert_aggregation_labels: $._config.alert_aggregation_labels,
            per_instance_label: $._config.per_instance_label,
            alert_aggregation_rule_prefix: $._config.alert_aggregation_rule_prefix,
            rate_interval: $.rateInterval('1m'),
          },
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester {{ $labels.%(per_instance_label)s }} in %(alert_aggregation_variables)s has not shipped any block in the last 4 hours.' % $._config,
          },
        },
        {
          // Alert if the ingester has compacted some blocks that haven't been successfully uploaded to the storage yet since
          // more than 1 hour. The metric tracks the time of the oldest unshipped block, measured as the time when the
          // TSDB head has been compacted to a block. The metric is 0 if all blocks have been shipped.
          alert: $.alertName('IngesterHasUnshippedBlocks'),
          'for': '15m',
          expr: |||
            (time() - cortex_ingester_oldest_unshipped_block_timestamp_seconds > 3600)
            and
            (cortex_ingester_oldest_unshipped_block_timestamp_seconds > 0)
            # Only if blocks aren't shipped by the block-builder.
            unless on (%(alert_aggregation_labels)s)
            (max by (%(alert_aggregation_labels)s) (max_over_time(cortex_blockbuilder_tsdb_last_successful_compact_and_upload_timestamp_seconds[30m])) > 0)
          ||| % {
            alert_aggregation_labels: $._config.alert_aggregation_labels,
          },
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: "%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s has compacted a block {{ $value | humanizeDuration }} ago but it hasn't been successfully uploaded to the storage yet." % $._config,
          },
        },
        {
          // Alert if the ingester is failing to compact TSDB head into a block, for any opened TSDB. Once the TSDB head is
          // compactable, the ingester will try to compact it every 1 minute. Repeatedly failing it is a critical condition
          // that should never happen.
          alert: $.alertName('IngesterTSDBHeadCompactionFailed'),
          'for': '15m',
          expr: |||
            rate(cortex_ingester_tsdb_compactions_failed_total[%s]) > 0
          ||| % $.rateInterval('5m'),
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to compact TSDB head.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBHeadTruncationFailed'),
          expr: |||
            rate(cortex_ingester_tsdb_head_truncations_failed_total[%s]) > 0
          ||| % $.rateInterval('5m'),
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to truncate TSDB head.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBCheckpointCreateFailed'),
          expr: |||
            rate(cortex_ingester_tsdb_checkpoint_creations_failed_total[%s]) > 0
          ||| % $.rateInterval('5m'),
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to create TSDB checkpoint.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBCheckpointDeleteFailed'),
          expr: |||
            rate(cortex_ingester_tsdb_checkpoint_deletions_failed_total[%s]) > 0
          ||| % $.rateInterval('5m'),
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to delete TSDB checkpoint.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBWALTruncationFailed'),
          expr: |||
            rate(cortex_ingester_tsdb_wal_truncations_failed_total[%s]) > 0
          ||| % $.rateInterval('5m'),
          labels: {
            severity: 'warning',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to truncate TSDB WAL.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBWALCorrupted'),
          expr: |||
            # alert when there are more than one corruptions
            count by (%(alert_aggregation_labels)s) (rate(cortex_ingester_tsdb_wal_corruptions_total[%(rate_interval)s]) > 0) > 1
            and
            # and there is only one zone
            count by (%(alert_aggregation_labels)s) (group by (%(alert_aggregation_labels)s, %(per_job_label)s) (cortex_ingester_tsdb_wal_corruptions_total)) == 1
          ||| % $._config {
            rate_interval: $.rateInterval('5m'),
          },
          labels: {
            severity: 'critical',
            deployment: 'single-zone',
          },
          annotations: {
            message: '%(product)s Ingester in %(alert_aggregation_variables)s got a corrupted TSDB WAL.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBWALCorrupted'),
          expr: |||
            # alert when there are more than one corruptions
            count by (%(alert_aggregation_labels)s) (sum by (%(alert_aggregation_labels)s, %(per_job_label)s) (rate(cortex_ingester_tsdb_wal_corruptions_total[%(rate_interval)s]) > 0)) > 1
            and
            # and there are multiple zones
            count by (%(alert_aggregation_labels)s) (group by (%(alert_aggregation_labels)s, %(per_job_label)s) (cortex_ingester_tsdb_wal_corruptions_total)) > 1
          ||| % $._config {
            rate_interval: $.rateInterval('5m'),
          },
          labels: {
            severity: 'critical',
            deployment: 'multi-zone',
          },
          annotations: {
            message: '%(product)s Ingester in %(alert_aggregation_variables)s got a corrupted TSDB WAL.' % $._config,
          },
        },
        {
          alert: $.alertName('IngesterTSDBWALWritesFailed'),
          'for': '12m',
          expr: |||
            rate(cortex_ingester_tsdb_wal_writes_failed_total[%s]) > 0
          ||| % $.rateInterval('1m'),
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s Ingester %(alert_instance_variable)s in %(alert_aggregation_variables)s is failing to write to TSDB WAL.' % $._config,
          },
        },
      ] + [
        // Give a slow sync five more minutes to finish before paging.
        {
          alert: $.alertName('StoreGatewayHasNotSyncTheBucket'),
          'for': '5m',
          expr: |||
            (time() - cortex_bucket_stores_blocks_last_successful_sync_timestamp_seconds{component="store-gateway"} > 60 * %(threshold_minutes)d)
            and
            cortex_bucket_stores_blocks_last_successful_sync_timestamp_seconds{component="store-gateway"} > 0
          ||| % alert,
          labels: {
            severity: alert.severity,
          },
          annotations: {
            message: '%(product)s store-gateway %(alert_instance_variable)s in %(alert_aggregation_variables)s has not successfully synched the bucket since {{ $value | humanizeDuration }}.' % $._config,
          },
        }
        for alert in [
          { severity: 'warning', threshold_minutes: 30 },
          { severity: 'critical', threshold_minutes: 35 },
        ]
      ] + [
        {
          // Alert if the store-gateway is not owning any tenant.
          alert: $.alertName('StoreGatewayNoSyncedTenants'),
          'for': '1h',
          expr: |||
            min by(%(alert_aggregation_labels)s, %(per_instance_label)s) (cortex_bucket_stores_tenants_synced{component="store-gateway"}) == 0
          ||| % $._config,
          labels: {
            severity: 'warning',
          },
          annotations: {
            message: '%(product)s store-gateway %(alert_instance_variable)s in %(alert_aggregation_variables)s is not syncing any blocks for any tenant.' % $._config,
          },
        },
        {
          // Alert if the bucket index has not been updated for a given <compartment, user>. The default update interval is 900 seconds
          // so we warn if we've missed two updates plus a 300 second buffer to avoid false-positives. Two missed updates are common
          // and usually recover on the next cleanup run: a single failed object storage request fails the whole update for a tenant,
          // and a compactor restart or scaling event moves tenants to compactors that only pick them up on their next run.
          // Allow a 15m lookback (the default compactor.cleanup-interval) to include compactors that may have recently updated the index and then been terminated.
          alert: $.alertName('BucketIndexNotUpdated'),
          expr: |||
            min by(%(alert_aggregation_labels)s, user, read_compartment) (time() - (%(last_update)s)) > 2100
          ||| % $._config {
            last_update: $.withReadCompartmentLabel('max_over_time(cortex_bucket_index_last_successful_update_timestamp_seconds[%s])' % $.rateInterval('15m')),
          },
          'for': '2m',  // Extra buffer to allow the compactor that was restarted close to the end of previous update cycle to discover the tenant and udpate their bucket.
          labels: {
            severity: 'warning',
          },
          annotations: {
            message: '%(product)s bucket index for tenant {{ $labels.user }} in %(alert_aggregation_variables)s{{ if $labels.read_compartment }}/rc-{{ $labels.read_compartment }}{{ end }} has not been updated since {{ $value | humanizeDuration }}.' % $._config,
          },
        },
        {
          // Page once three updates have been missed. It's important that this alert fire before queriers start to return errors
          // because the bucket index is too old (3600 seconds by default), so this leaves about 13 minutes to apply a mitigation.
          alert: $.alertName('BucketIndexNotUpdated'),
          expr: |||
            min by(%(alert_aggregation_labels)s, user, read_compartment) (time() - (%(last_update)s)) > 2700
          ||| % $._config {
            last_update: $.withReadCompartmentLabel('max_over_time(cortex_bucket_index_last_successful_update_timestamp_seconds[%s])' % $.rateInterval('15m')),
          },
          'for': '2m',
          labels: {
            severity: 'critical',
          },
          annotations: {
            message: '%(product)s bucket index for tenant {{ $labels.user }} in %(alert_aggregation_variables)s{{ if $labels.read_compartment }}/rc-{{ $labels.read_compartment }}{{ end }} has not been updated since {{ $value | humanizeDuration }}.' % $._config,
          },
        },
        {
          // Alert if there's sustained querying of level 1 blocks, which indicates the compactor
          // is not keeping up and the store-gateway is serving blocks that aren't well compacted.
          alert: $.alertName('HighVolumeLevel1BlocksQueried'),
          'for': '6h',
          expr: |||
            (
            sum by(%(alert_aggregation_labels)s, read_compartment) (%(level_1_blocks_rate)s)
            /
            sum by(%(alert_aggregation_labels)s, read_compartment) (%(blocks_rate)s)
            ) > 0.05
          ||| % $._config {
            blocks_rate: $.withReadCompartmentLabel('rate(cortex_bucket_store_series_blocks_queried_sum{component="store-gateway",out_of_order="false",%s}[%s])' % [$.jobMatcher($._config.job_names.store_gateway), $.rateInterval('10m')]),
            level_1_blocks_rate: $.withReadCompartmentLabel('rate(cortex_bucket_store_series_blocks_queried_sum{component="store-gateway",level="1",out_of_order="false",%s}[%s])' % [$.jobMatcher($._config.job_names.store_gateway), $.rateInterval('10m')]),
          },
          labels: {
            severity: 'warning',
          },
          annotations: {
                         message: '%(product)s store-gateway in %(alert_aggregation_variables)s{{ if $labels.read_compartment }}/rc-{{ $labels.read_compartment }}{{ end }} is querying level 1 blocks, indicating the compactor may not be keeping up with compaction.' % $._config,
                       }
                       // Alternative dashboards for investigation:
                       //   - Mimir / Queries (mimir-queries.json)
                       + $.dashboardURLAnnotation('mimir-compactor.json'),
        },
      ],
    },
  ],

  groups+: $.withRunbookURL('https://grafana.com/docs/mimir/latest/manage/mimir-runbooks/#%s', $.withExtraLabelsAnnotations(alertGroups)),
}
