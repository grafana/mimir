{
  _config+:: {
    autoscaling_prometheus_url: 'http://prometheus.default:9090/prometheus',
    autoscaling_prometheus_tenant: '',

    // If true, compute the scaling metric using irate(), otherwise, use rate()
    autoscaling_cpu_hpa_use_irate: false,

    // If true, compute the scaling metric as non-null only when container_memory_working_set_bytes is available
    autoscaling_memory_hpa_require_metrics: false,

    // If true and there is no memory trigger (for example, for distributors with distributor_gomemlimit_enabled: true), add
    // OOM protection trigger to prevent premature scale-down when pods are being OOM-killed. It needs the kube-state-metrics
    // metrics kube_pod_container_status_last_terminated_reason and kube_pod_container_status_restarts_total, and has no
    // effect without them.
    autoscaling_oom_protection_enabled: true,

    // If true, also add a trigger to the distributor ScaledObjects that scales a distributor Deployment out while more
    // than the HPA tolerance (10% by default) of its pods are being OOM-killed (experimental). Requires
    // autoscaling_oom_protection_enabled, and the kube-state-metrics metrics kube_deployment_status_replicas,
    // kube_pod_container_status_restarts_total and kube_pod_container_status_last_terminated_reason. It has no effect
    // while the distributor memory trigger is enabled (distributor_gomemlimit_enabled: false): that trigger already
    // counts the memory requests of OOM-killed pods.
    autoscaling_distributor_oom_scale_out_enabled: false,

    autoscaling_querier_enabled: false,
    autoscaling_querier_min_replicas_per_zone: error 'you must set autoscaling_querier_min_replicas_per_zone in the _config',
    autoscaling_querier_max_replicas_per_zone: error 'you must set autoscaling_querier_max_replicas_per_zone in the _config',
    autoscaling_querier_target_utilization: 0.75,  // Target to utilize 75% querier workers on peak traffic, so we have 25% room for higher peaks.
    autoscaling_querier_ignore_null_values: false,  // Sets ignoreNullValues for KEDA; if false, no data will result in a scaler error.
    autoscaling_querier_predictive_scaling_enabled: false,  // Use inflight queries from the past to predict the number of queriers needed.
    autoscaling_querier_predictive_scaling_period: '6d23h30m',  // The period to consider when considering scheduler metrics for predictive scaling. This is usually slightly lower than the period of the repeating query events to give scaling up lead time.
    autoscaling_querier_predictive_scaling_lookback: '30m',  // The time range to consider when considering scheduler metrics for predictive scaling. For example: if lookback is 30m and period is 6d23h30m, the querier will scale based on the maximum inflight queries between 6d23h30m and 7d0h0m ago.
    autoscaling_querier_scaleup_percent_cap: 50,  // The maximum percent a querier deployment may scale up every 2m.
    autoscaling_querier_scaledown_percent_cap: 10,  // The maximum percent a querier deployment may scale down every 2m.

    autoscaling_ruler_querier_enabled: false,
    autoscaling_ruler_querier_min_replicas_per_zone: error 'you must set autoscaling_ruler_querier_min_replicas_per_zone in the _config',
    autoscaling_ruler_querier_max_replicas_per_zone: error 'you must set autoscaling_ruler_querier_max_replicas_per_zone in the _config',
    autoscaling_ruler_querier_cpu_target_utilization: 1,
    autoscaling_ruler_querier_memory_target_utilization: 1,
    autoscaling_ruler_querier_workers_target_utilization: 0.75,  // Target to utilize 75% ruler-querier workers on peak traffic, so we have 25% room for higher peaks.

    autoscaling_distributor_enabled: false,
    autoscaling_distributor_min_replicas_per_zone: error 'you must set autoscaling_distributor_min_replicas_per_zone in the _config',
    autoscaling_distributor_max_replicas_per_zone: error 'you must set autoscaling_distributor_max_replicas_per_zone in the _config',
    autoscaling_distributor_cpu_target_utilization: 1,
    autoscaling_distributor_memory_target_utilization: 1,

    // If true, distributors keep their replicas for some time after a drop of the CPU usage, and the longer the CPU
    // usage stayed at a level before the drop, the longer they keep it. For each window, a KEDA trigger keeps the
    // replicas needed by the CPU usage that the Deployment had for all but `hold` of the last `window`. For example,
    // with the defaults, CPU usage that stayed at a level for the last day keeps the replicas for 1 hour after a drop,
    // and CPU usage that stayed at a level for the last week keeps them for 6 hours.
    autoscaling_distributor_inertia_scaling_enabled: false,
    autoscaling_distributor_inertia_scaling_windows: [
      { window: '1d', hold: '1h' },
      { window: '7d', hold: '6h' },
    ],
    // A PromQL query that returns one series: the CPU usage, in cores, of the ready pods of the Deployment
    // %(deployment)s in the namespace %(namespace)s, as the CPU trigger measures it. The default computes it from the
    // raw metrics. The triggers evaluate it at every step of each window at every poll, which costs hundreds of times
    // more than the CPU trigger. To make it cheap, record the same expression for all Deployments, for example as
    // namespace_deployment:distributor_cpu_usage:p95_15m with:
    //
    //   quantile_over_time(0.95,
    //     sum by (namespace, deployment) (
    //       label_replace(
    //         sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{container="distributor"}[5m]))
    //         and on (namespace, pod)
    //         max by (namespace, pod) (min_over_time(kube_pod_status_ready{condition="true"}[1m])) > 0,
    //         "deployment", "$1", "pod", "(.+)-[a-z0-9]+-[a-z0-9]+"
    //       )
    //     )[15m:1m]
    //   )
    //
    // and set this to:
    //
    //   'namespace_deployment:distributor_cpu_usage:p95_15m{namespace="%(namespace)s",deployment="%(deployment)s"}'
    autoscaling_distributor_inertia_scaling_cpu_query: |||
      quantile_over_time(0.95,
        sum(
          sum by (pod) (rate(container_cpu_usage_seconds_total{container="distributor",namespace="%(namespace)s",pod=~"%(deployment)s-[a-z0-9]+-[a-z0-9]+"}[5m]))
          and
          max by (pod) (min_over_time(kube_pod_status_ready{namespace="%(namespace)s",condition="true",pod=~"%(deployment)s-[a-z0-9]+-[a-z0-9]+"}[1m])) > 0
        )[15m:1m]
      )
    |||,

    autoscaling_ruler_enabled: false,
    autoscaling_ruler_min_replicas_per_zone: error 'you must set autoscaling_ruler_min_replicas_per_zone in the _config',
    autoscaling_ruler_max_replicas_per_zone: error 'you must set autoscaling_ruler_max_replicas_per_zone in the _config',
    autoscaling_ruler_cpu_target_utilization: 1,
    autoscaling_ruler_memory_target_utilization: 1,

    autoscaling_query_frontend_enabled: false,
    autoscaling_query_frontend_min_replicas_per_zone: error 'you must set autoscaling_query_frontend_min_replicas_per_zone in the _config',
    autoscaling_query_frontend_max_replicas_per_zone: error 'you must set autoscaling_query_frontend_max_replicas_per_zone in the _config',
    autoscaling_query_frontend_cpu_target_utilization: 0.75,  // Query-frontend CPU utilization can be very spiky based on actual queries.
    autoscaling_query_frontend_memory_target_utilization: 1,

    autoscaling_ruler_query_frontend_enabled: false,
    autoscaling_ruler_query_frontend_min_replicas_per_zone: error 'you must set autoscaling_ruler_query_frontend_min_replicas_per_zone in the _config',
    autoscaling_ruler_query_frontend_max_replicas_per_zone: error 'you must set autoscaling_ruler_query_frontend_max_replicas_per_zone in the _config',
    autoscaling_ruler_query_frontend_cpu_target_utilization: 1,
    autoscaling_ruler_query_frontend_memory_target_utilization: 1,

    autoscaling_alertmanager_enabled: false,
    autoscaling_alertmanager_min_replicas: error 'you must set autoscaling_alertmanager_min_replicas in the _config',
    autoscaling_alertmanager_max_replicas: error 'you must set autoscaling_alertmanager_max_replicas in the _config',
    autoscaling_alertmanager_cpu_target_utilization: 1,
    autoscaling_alertmanager_memory_target_utilization: 1,

    autoscaling_compactor_enabled: false,
    autoscaling_compactor_min_replicas: error 'you must set autoscaling_compactor_min_replicas in the _config',
    autoscaling_compactor_max_replicas: error 'you must set autoscaling_compactor_max_replicas in the _config',
    // Compactors spend a lot of time downloading and uploading blocks, so we can't utilize CPU at 100%.
    autoscaling_compactor_cpu_target_utilization: 0.7,

    // When the compactor-scheduler is enabled, autoscale compactors based on the estimated time to
    // drain the scheduler queue instead of CPU utilization.
    autoscaling_compactor_scheduler_drain_enabled: $._config.compactor_scheduler_enabled && $._config.autoscaling_compactor_enabled,
    autoscaling_compactor_scheduler_drain_target_seconds: 3600,
    // Lookback window for the rate-based processing-speed estimates that drive the drain-time autoscaler.
    autoscaling_compactor_scheduler_estimation_lookback: '3h',
    // An optional PromQL term to use as a bytes/second throughput estimate for compaction jobs, to be used for autoscaling.
    // The query must return series by compaction_type, with no other labels.
    autoscaling_compactor_scheduler_compaction_bytes_per_second_query: '',
    // An optional PromQL term to use as a seconds/job estimate for plan jobs. The query must return a single series with no labels.
    autoscaling_compactor_scheduler_plan_job_seconds_query: '',
    // Lag trigger: bumps the desired replica count by +10% for every hour the pending queue stays non-empty, capped at +100%.
    autoscaling_compactor_scheduler_lag_trigger_enabled: true,
    // When enabled, the lag trigger uses the last-empty timestamp straight from the
    // cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds gauge instead of deriving it.
    autoscaling_compactor_scheduler_lag_trigger_use_last_empty_metric: true,
  },

  assert !$._config.autoscaling_distributor_oom_scale_out_enabled || $._config.autoscaling_oom_protection_enabled
         : 'autoscaling_distributor_oom_scale_out_enabled requires autoscaling_oom_protection_enabled',

  // Utility used to override a field only if exists in super.
  local overrideSuperIfExists(name, override) = if !( name in super) || super[name] == null || super[name] == {} then null else
    super[name] + override,

  // KEDA defaults to apiVersion: apps/v1 and kind: Deployment for scaleTargetRef, this function
  // avoids specifying apiVersion and kind if they are at their defaults.
  local scaleTargetRef(apiVersion, kind, name) = if apiVersion != 'apps/v1' || kind != 'Deployment' then {
    apiVersion: apiVersion,
    kind: kind,
    name: name,
  } else {
    name: name,
  },

  // queryWithWeight will multiply the metric by the weight provided if it's different from 1.
  local queryWithWeight(metric, weight) =
    if weight == 1 then metric
    else '(%s) * %.2f' % [metric, weight],


  // replicaswithWeight will return the portion of replicas that should be applied with the weight provided.
  local replicasWithWeight(replicas, weight) =
    if weight <= 0.5 then std.ceil(replicas * weight) else std.floor(replicas * weight),

  // getScaleDownPeriod will return the scale down period expressed in seconds.
  // If the config doesn't have a scale_down_period set, the default value of 60 seconds will be returned.
  local getScaleDownPeriod(config) =
    if std.objectHas(config, 'scale_down_period') then config.scale_down_period else 60,

  // The ScaledObject resource is watched by the KEDA operator. When this resource is created, KEDA
  // creates the related HPA resource in the namespace. Likewise, then ScaledObject is deleted, KEDA
  // deletes the related HPA.
  newScaledObject(name, namespace, config, apiVersion='apps/v1', kind='Deployment'):: {
    apiVersion: 'keda.sh/v1alpha1',
    kind: 'ScaledObject',
    metadata: {
      name: name,
      namespace: namespace,
    },
    spec: {
      // The final spec, including overrides made after this function, such as of minReplicaCount. A trigger whose
      // query depends on the min replica count gives a function as its query, which gets spec.minReplicaCount.
      local spec = self,

      scaleTargetRef: scaleTargetRef(apiVersion, kind, name),

      // The min/max replica count settings are reflected to HPA too.
      minReplicaCount: config.min_replica_count,
      maxReplicaCount: config.max_replica_count,

      // The pollingInterval defines how frequently KEDA will run the queries defined in triggers.
      // This setting is only effective when scaling from 0->N because the scale up from 0 is managed
      // by KEDA, while scaling from 1+->N is managed by HPA (and this setting doesn't apply to HPA).
      pollingInterval: 10,

      advanced: {
        horizontalPodAutoscalerConfig: {
          behavior: {
            scaleDown: {
              policies: [{
                // Allow to scale down up to 10% of pods every 1m. This prevents from suddenly scaling to minReplicas
                // when Prometheus comes back up after a long outage (longer than stabilizationWindowSeconds=300s)
                type: 'Percent',
                value: 10,
                periodSeconds: getScaleDownPeriod(config),
              }],
            },
          },
        },
      },

      triggers: [
        {
          name: trigger.metric_name,
          type: 'prometheus',
          metadata: {
            serverAddress: $._config.autoscaling_prometheus_url,
            [if $._config.autoscaling_prometheus_tenant != '' then 'customHeaders']: 'X-Scope-OrgID=%s' % $._config.autoscaling_prometheus_tenant,
            query: if std.isFunction(trigger.query) then trigger.query(spec.minReplicaCount) else trigger.query,

            // The metric name uniquely identifies a metric in the KEDA metrics server.
            // This is deprecatd in KEDA 2.10, and is instead set to a default based on the trigger type (e.g. `s0-prometheus`).
            // Instead we use the metric_name as the name for the trigger (above). This appears as the `scaler` label on `keda_scaler_metrics_value`.
            metricName: trigger.metric_name,

            // The threshold value is set to the HPA's targetAverageValue. The number of desired replicas is computed
            // by HPA as:
            //   desiredReplicas = ceil[currentReplicas * ( currentMetricValue / desiredMetricValue )]
            //
            // Where:
            // - currentMetricValue = <query result value> / <number of running pods>
            // - desiredMetricValue = <threshold>
            //
            // Read more:
            // https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/#algorithm-details
            //
            // We also have to ensure that the threshold is an integer (represented as a string)
            threshold: std.toString(std.parseInt(trigger.threshold)),
          } + (
            // Add support for KEDA's "ignoreNullValues" option. This defaults to "true", which means that if query
            // returns no results, KEDA will ignore that and return value 0. By setting this value to "false",
            // KEDA will return error in such case.
            //
            // Note that since our triggers use snake_case for fields, we check for "ignore_null_values", but KEDA
            // expects camelCase (ie. "ignoreNullValues"), and string value, not boolean.
            if std.objectHas(trigger, 'ignore_null_values') then {
              ignoreNullValues:
                if std.isBoolean(trigger.ignore_null_values)
                then (if trigger.ignore_null_values then 'true' else 'false')
                else trigger.ignore_null_values,  // not boolean
            } else {}
          ),
        } + (
          // Be aware that the default value for the trigger "metricType" field is "AverageValue"
          // (see https://keda.sh/docs/2.9/concepts/scaling-deployments/#triggers), which means that KEDA will
          // determine the target number of replicas by dividing the metric value by the threshold. This means in practice
          // that we can sum together the values for the different replicas in our queries.
          if std.objectHas(trigger, 'metric_type') then { metricType: trigger.metric_type } else {}
        )
        for trigger in config.triggers
      ],
    },
  },

  // newQuerierScaledObject will create a scaled object for the querier component with the given name.
  // `weight` param can be used to control just a portion of the expected queriers with the generated scaled object.
  // For example, if you run multiple querier deployments on different node types, you can use the weight to control which portion of them runs on which nodes.
  // The weight is a number between 0 and 1, where 1 means 100% of the expected queriers.
  newQuerierScaledObject(name, query_scheduler_container_name, querier_container_name, querier_max_concurrent, min_replicas, max_replicas, target_utilization, weight=1, extra_matchers='', ignore_null_values=false)::
    local queryParams = {
      namespace: $._config.namespace,
      query_scheduler_container_name: query_scheduler_container_name,
      querier_container_name: querier_container_name,
      extra_matchers: if extra_matchers == '' then '' else ',%s' % extra_matchers,
    };

    self.newScaledObject(name, $._config.namespace, {
      min_replica_count: replicasWithWeight(min_replicas, weight),
      max_replica_count: replicasWithWeight(max_replicas, weight),

      triggers:
        [
          {
            metric_name: 'cortex_%s_hpa_%s' % [std.strReplace(name, '-', '_'), $._config.namespace],

            // Each query scheduler tracks *at regular intervals* the number of inflight requests
            // (both enqueued and processing queries) as a summary. With the following query we target
            // to have enough querier workers to run the max observed inflight requests 50% of time.
            //
            // This metric covers the case queries are piling up in the query-scheduler queue.
            //
            // The Prometheus Summary emits NaN for quantile values before the first Observe() call.
            // >= 0 drops NaN samples (any comparison with NaN is false) before sum, leaving an empty
            // vector so that or vector(0) can replace it with 0, giving KEDA a well-defined value.
            query: queryWithWeight('(sum(max_over_time(cortex_query_scheduler_inflight_requests{container="%(query_scheduler_container_name)s",namespace="%(namespace)s",quantile="0.5"%(extra_matchers)s}[1m]) >= 0) or vector(0))' % queryParams, weight),

            threshold: '%d' % std.floor(querier_max_concurrent * target_utilization),
            // We only need to pass ignore_null_values if it's false
            [if !ignore_null_values then 'ignore_null_values']: ignore_null_values,
          },
          {
            metric_name: 'cortex_%s_hpa_%s_requests_duration' % [std.strReplace(name, '-', '_'), $._config.namespace],

            // The total requests duration / second is a good approximation of the number of querier workers used.
            //
            // This metric covers the case queries are not necessarily piling up in the query-scheduler queue,
            // but queriers are busy.
            //
            // or vector(0) ensures KEDA receives a numeric result when queriers exist but have NOT
            // received traffic yet (e.g. during a migration before routing is switched).
            // Without it, the histogram counter is absent from Prometheus until the first request,
            // causing KEDA to error with ignoreNullValues=false and triggering MimirAutoscalerKedaFailing.
            query: queryWithWeight(|||
              max without(source) (
                # classic histograms; label_replace gives each a distinct label so or acts as union
                label_replace(
                  sum(rate(cortex_querier_request_duration_seconds_sum{container="%(querier_container_name)s",namespace="%(namespace)s"%(extra_matchers)s}[1m])) or vector(0),
                  "source", "classic", "", ""
                )
                or
                # native histograms
                label_replace(
                  sum(histogram_sum(rate(cortex_querier_request_duration_seconds{container="%(querier_container_name)s",namespace="%(namespace)s"%(extra_matchers)s}[1m]))) or vector(0),
                  "source", "native", "", ""
                )
              )
            ||| % queryParams, weight),

            threshold: '%d' % std.floor(querier_max_concurrent * target_utilization),
            // We only need to pass ignore_null_values if it's false
            [if !ignore_null_values then 'ignore_null_values']: ignore_null_values,
          },
        ]
        + if !$._config.autoscaling_querier_predictive_scaling_enabled then [] else [
          {
            metric_name: 'cortex_%s_hpa_%s_7d_offset' % [std.strReplace(name, '-', '_'), $._config.namespace],

            // Scale queriers according to how many queriers would have been sufficient to handle the load $period ago.
            // We use the query scheduler metric which includes active queries and queries in the queue.
            //
            // >= 0 drops NaN samples (emitted by the Prometheus Summary before the first Observe() call)
            // before sum; or vector(0) handles the absent case when the zone is newer than the offset
            // period, or when the lookback window aligns with the first NaN scrape at deployment time.
            query: queryWithWeight('(sum(max_over_time(cortex_query_scheduler_inflight_requests{container="%(query_scheduler_container_name)s",namespace="%(namespace)s",quantile="0.5"%(extra_matchers)s}[%(lookback)s] offset %(period)s) >= 0) or vector(0))' % (
              queryParams {
                lookback: $._config.autoscaling_querier_predictive_scaling_lookback,
                period: $._config.autoscaling_querier_predictive_scaling_period,
              }
            ), weight),
            threshold: '%d' % std.floor(querier_max_concurrent * target_utilization),
            // We only need to pass ignore_null_values if it's false
            [if !ignore_null_values then 'ignore_null_values']: ignore_null_values,
          },
        ],
    }) + {
      spec+: {
        advanced: {
          horizontalPodAutoscalerConfig: {
            behavior: {
              scaleUp: {
                // When multiple policies are specified the policy which allows the highest amount of change is the
                // policy which is selected by default.
                policies: [
                  {
                    // Allow to scale up at most autoscaling_querier_scaledown_percent_cap percent of pods every 2m. Why 2m?
                    // Because the metric looks back 1m and we give another 1m to let new queriers to start and process some
                    // backlog.
                    //
                    // This policy covers the case we already have an high number of queriers running and adding +50%
                    // in the span of 2m means adding a significant number of pods.
                    type: 'Percent',
                    value: $._config.autoscaling_querier_scaleup_percent_cap,
                    periodSeconds: 120,
                  },
                  {
                    // Allow to scale up at most 15 pods every 2m. Why 2m? Because the metric looks back 1m and we
                    // give another 1m to let new queriers to start and process some backlog.
                    //
                    // This policy covers the case we currently have an small number of queriers (e.g. < 10) and limiting
                    // the scaling by percentage may be too slow when scaling up.
                    type: 'Pods',
                    value: 15,
                    periodSeconds: 120,
                  },
                ],
                // Scaling metrics query the last 1m, so after a scale up we should wait at least 1m before we re-evaluate
                // them for a further scale up.
                stabilizationWindowSeconds: 60,
              },
              scaleDown: {
                policies: [{
                  // Allow to scale down up to autoscaling_querier_scaledown_percent_cap percent of pods every 2m.
                  // A higher configured value leads to faster scale down.
                  type: 'Percent',
                  value: $._config.autoscaling_querier_scaledown_percent_cap,
                  periodSeconds: 120,
                }],
                // Reduce the likelihood of flapping replicas. When the metrics indicate that the target should be scaled
                // down, HPA looks into previously computed desired states, and uses the highest value from the last 10m.
                stabilizationWindowSeconds: 600,
              },
            },
          },
        },
      },
    },

  local cpuHPAQuery(with_ready_trigger) = (
    if with_ready_trigger then
      // To scale out relatively quickly, but scale in slower, we look at the CPU utilization over multiple
      // time windows. When autoscaling_cpu_hpa_use_irate is false, we look at the average CPU utilization
      // per replica over 5m (rolling window) and then pick the configured percentile value over the last 15m.
      // When true, we check the instantaneous rate. We multiply by 1000 to get the result in millicores.
      // This is due to HPA only working with ints.
      //
      // When computing the actual CPU utilization, We only take in account ready pods.
      if $._config.autoscaling_cpu_hpa_use_irate then
        // We use irate() instead of rate() because it is more reliable when scrapes fail. It calculates
        // the metric from the last two data points in the range, whereas rate() extrapolates missing
        // values over the full window, which can underestimate CPU utilization and trigger unnecessary
        // downscaling. To prevent overscaling, we use a lower percentile in irate() compared to rate().
        |||
          quantile_over_time(0.65,
            sum(
              sum by (pod) (irate(container_cpu_usage_seconds_total{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}[5m]))
              and
              max by (pod) (min_over_time(kube_pod_status_ready{namespace="%(namespace)s",condition="true"%(extra_matchers)s}[1m])) > 0
            )[15m:]
          ) * 1000
        |||
      else
        |||
          quantile_over_time(0.95,
            sum(
              sum by (pod) (rate(container_cpu_usage_seconds_total{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}[5m]))
              and
              max by (pod) (min_over_time(kube_pod_status_ready{namespace="%(namespace)s",condition="true"%(extra_matchers)s}[1m])) > 0
            )[15m:]
          ) * 1000
        |||
    else
      // To scale out relatively quickly, but scale in slower, we look at the CPU utilization over multiple
      // time windows. When autoscaling_cpu_hpa_use_irate is false, we look at the average CPU utilization
      // per replica over 5m (rolling window) and then pick the configured percentile value over the last 15m.
      // When true, we check the instantaneous rate. We multiply by 1000 to get the result in millicores.
      // This is due to HPA only working with ints.
      //
      // The "up" metrics correctly handles the stale marker when the pod is terminated, while it's not the
      // case for the cAdvisor metrics. By intersecting these 2 metrics, we only look the CPU utilization
      // of containers there are running at any given time, without suffering the PromQL lookback period.
      if $._config.autoscaling_cpu_hpa_use_irate then
        |||
          quantile_over_time(0.75,
            sum(
              sum by (pod) (irate(container_cpu_usage_seconds_total{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}[5m]))
              and
              max by (pod) (up{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}) > 0
            )[15m:]
          ) * 1000
        |||
      else
        |||
          max_over_time(
            sum(
              sum by (pod) (rate(container_cpu_usage_seconds_total{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}[5m]))
              and
              max by (pod) (up{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}) > 0
            )[15m:]
          ) * 1000
        |||
  ),

  local memoryHPAQuery(with_ready_trigger) =
    (
      if with_ready_trigger then
        // To scale out relatively quickly, but scale in slower, we look at the 95th memory utilization across
        // all replicas over 15m.
        //
        // When computing the actual memory utilization, We only take in account ready pods.
        if $._config.autoscaling_memory_hpa_require_metrics then
          |||
            quantile_over_time(0.95,
              sum(
                (
                  sum by (pod) (container_memory_working_set_bytes{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s})
                  and
                  max by (pod) (min_over_time(kube_pod_status_ready{namespace="%(namespace)s",condition="true"%(extra_matchers)s}[1m])) > 0
                )
              )[15m:]
            )
          |||
        else
          |||
            quantile_over_time(0.95,
              sum(
                (
                  sum by (pod) (container_memory_working_set_bytes{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s})
                  and
                  max by (pod) (min_over_time(kube_pod_status_ready{namespace="%(namespace)s",condition="true"%(extra_matchers)s}[1m])) > 0
                ) or vector(0)
              )[15m:]
            )
          |||
      else
        // To scale out relatively quickly, but scale in slower, we look at the max memory utilization across
        // all replicas over 15m.
        //
        // The "up" metrics correctly handles the stale marker when the pod is terminated, while it's not the
        // case for the cAdvisor metrics. By intersecting these 2 metrics, we only look the memory utilization
        // of containers there are running at any given time, without suffering the PromQL lookback period.
        if $._config.autoscaling_memory_hpa_require_metrics then
          |||
            max_over_time(
              sum(
                (
                  sum by (pod) (container_memory_working_set_bytes{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s})
                  and
                  max by (pod) (up{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}) > 0
                )
              )[15m:]
            )
          |||
        else
          |||
            max_over_time(
              sum(
                (
                  sum by (pod) (container_memory_working_set_bytes{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s})
                  and
                  max by (pod) (up{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}) > 0
                ) or vector(0)
              )[15m:]
            )
          |||
    ) + (
      // Add pods that were terminated due to an OOM in the memory calculation. We use `or vector(0)` here unlike in the main memory
      // query because we want to ensure this part of the calculation always returns a value even when no OOM killed pods are found.
      // This prevents the entire memory metric from becoming unavailable.
      |||
        +
        sum(
          sum by (pod) (max_over_time(kube_pod_container_resource_requests{container="%(container)s", namespace="%(namespace)s", resource="memory"%(extra_matchers)s}[15m]))
          and
          max by (pod) (changes(kube_pod_container_status_restarts_total{container="%(container)s", namespace="%(namespace)s"%(extra_matchers)s}[15m]) > 0)
          and
          max by (pod) (kube_pod_container_status_last_terminated_reason{container="%(container)s", namespace="%(namespace)s", reason="OOMKilled"%(extra_matchers)s})
          or vector(0)
        )
      |||
    ),

  newResourceScaledObject(
    name,
    cpu_requests,
    memory_requests,
    min_replicas,
    max_replicas,
    cpu_target_utilization,
    memory_target_utilization,
    with_cortex_prefix=false,
    with_ready_trigger=false,
    with_memory_trigger=true,
    weight=1,
    query_weight=null,  // If null, defaults to weight. Use to apply different weights to queries vs replicas.
    scale_down_period=null,
    extra_triggers=[],
    container_name='',
    extra_matchers='',
    // If true, add the OOM scale-out trigger. It is only added together with the OOM protection trigger, that is,
    // when with_memory_trigger is false and autoscaling_oom_protection_enabled is true. The scale target must be a
    // Deployment.
    with_oom_scale_out_trigger=false,
  ):: self.newScaledObject(
    name, $._config.namespace, {
      local queryParameters = {
        container: if container_name != '' then container_name else name,
        namespace: $._config.namespace,
        extra_matchers: if extra_matchers == '' then '' else ',%s' % extra_matchers,
        deployment: name,
      },
      local effectiveQueryWeight = if query_weight != null then query_weight else weight,

      min_replica_count: replicasWithWeight(min_replicas, weight),
      max_replica_count: replicasWithWeight(max_replicas, weight),

      [if scale_down_period != null then 'scale_down_period']: scale_down_period,

      triggers: [
        {
          metric_name: '%s%s_cpu_hpa_%s' %
                       ([if with_cortex_prefix then 'cortex_' else ''] + [std.strReplace(name, '-', '_'), $._config.namespace]),

          query: queryWithWeight(cpuHPAQuery(with_ready_trigger) % queryParameters, effectiveQueryWeight),

          // Threshold is expected to be a string
          threshold: std.toString(std.floor(cpuToMilliCPUInt(cpu_requests) * cpu_target_utilization)),
          // Disable ignoring null values. This allows HPAs to effectively pause when metrics are unavailable rather than scaling
          // up or down unexpectedly. See https://keda.sh/docs/2.13/scalers/prometheus/ for more info.
          ignore_null_values: false,
        },
      ] + (if with_memory_trigger then [
             {
               metric_name: '%s%s_memory_hpa_%s' %
                            ([if with_cortex_prefix then 'cortex_' else ''] + [std.strReplace(name, '-', '_'), $._config.namespace]),

               query: queryWithWeight(memoryHPAQuery(with_ready_trigger) % queryParameters, effectiveQueryWeight),

               // Threshold is expected to be a string
               threshold: std.toString(std.floor($.util.siToBytes(memory_requests) * memory_target_utilization)),
               // Disable ignoring null values. This allows HPAs to effectively pause when metrics are unavailable rather than scaling
               // up or down unexpectedly. See https://keda.sh/docs/2.13/scalers/prometheus/ for more info.
               ignore_null_values: false,
             },
           ] else if $._config.autoscaling_oom_protection_enabled then [
             {
               // This trigger prevents premature scale-down when pods are being OOM-killed. If any pod has been
               // OOM-killed in the last 15 minutes, the query returns 1. With metric_type "Value" and threshold 1,
               // the usage ratio is 1, which is within the HPA tolerance (0.9 to 1.1 by default), so the HPA keeps
               // the current replica count. When no OOM kills occur, it returns 0, making this trigger inactive
               // (other triggers determine scaling).
               //
               // The query weight is deliberately not applied: a weight such as 1/N for compartment distributors moves
               // the ratio outside the tolerance, and the HPA then computes ceil(ratio * ready pods), which allows
               // scale-down during OOMs.
               //
               // The query uses the same pod matchers as the other triggers. For compartment distributors, these match
               // every compartment in the zone, so an OOM-killed pod in one compartment holds the replica count of all
               // compartments in that zone.
               metric_name: '%s%s_oom_protection_hpa_%s' %
                            ([if with_cortex_prefix then 'cortex_' else ''] + [std.strReplace(name, '-', '_'), $._config.namespace]),
               query: |||
                 # Return 1 if any pods OOM-ed within the last 15 minutes.
                 group (
                   max by (pod) (
                     kube_pod_container_status_last_terminated_reason{container="%(container)s",namespace="%(namespace)s",reason="OOMKilled"%(extra_matchers)s}
                   )
                   and
                   max by (pod) (
                     changes(kube_pod_container_status_restarts_total{container="%(container)s",namespace="%(namespace)s"%(extra_matchers)s}[15m]) > 0
                   )
                 ) or vector(0)
               ||| % queryParameters,
               threshold: '1',
               metric_type: 'Value',
               // Disable ignoring null values to ensure the trigger properly pauses when metrics are unavailable
               ignore_null_values: false,
             },
           ] + (if with_oom_scale_out_trigger then [
                  {
                    // Scales the Deployment out while its pods are being OOM-killed. It asks for min(base30 + n,
                    // 2 * base2h): base30 is the lowest replica count in the last 30 minutes, base2h the lowest count
                    // during OOM kills in the last 2 hours, and n the number of pods OOM-killed in the last 15 minutes.
                    // Without OOM kills, it returns 0.
                    // - AverageValue with threshold 1: the HPA keeps the current count within its tolerance (10% by
                    //   default), so the trigger only scales out when more than that share of the pods were OOM-killed.
                    //   Value would scale by the number of ready pods, which is low during OOM kills.
                    // - The lowest recent count keeps the ask from growing with its own scale-out. While OOM kills
                    //   continue, the cap limits growth to 2x per 2 hours; beyond that, the trigger has no effect.
                    // - base2h only counts the times with OOM kills, and up to 1 minute before them. Growth from
                    //   other triggers before that doesn't use up the cap, but growth during the OOM kills does. The
                    //   query's comments explain how.
                    // - The counts are floored at the final min replica count (the query is a function of it, see
                    //   newScaledObject). Otherwise a count from a new Deployment, or from before the min was raised,
                    //   keeps the cap too low for up to 2 hours.
                    // - min() across series: after a kube-state-metrics shard change, max() would hide the lower count.
                    // - Pods are matched by the Deployment's pod name, not extra_matchers, so each compartment counts
                    //   only its own pods. For the same reason, the query weight isn't applied.
                    local lowestReplicas(window) =
                      'min(min_over_time(kube_deployment_status_replicas{namespace="%(namespace)s",deployment="%(deployment)s"}[%(window)s]))'
                      % (queryParameters { window: window }),
                    local oomKilledPods = |||
                      count(
                        max by (pod) (
                          kube_pod_container_status_last_terminated_reason{container="%(container)s",namespace="%(namespace)s",reason="OOMKilled",pod=~"%(deployment)s-[a-z0-9]+-[a-z0-9]+"}
                        )
                        and
                        max by (pod) (
                          changes(kube_pod_container_status_restarts_total{container="%(container)s",namespace="%(namespace)s",pod=~"%(deployment)s-[a-z0-9]+-[a-z0-9]+"}[15m]) > 0
                        )
                      )
                    ||| % queryParameters,
                    local indented(expr, spaces) = std.strReplace(std.rstripChars(expr, '\n'), '\n', '\n' + std.repeat(' ', spaces)),

                    metric_name: '%s%s_oom_scale_out_hpa_%s' %
                                 ([if with_cortex_prefix then 'cortex_' else ''] + [std.strReplace(name, '-', '_'), $._config.namespace]),
                    query(minReplicas): |||
                      # While pods are OOM-killed: min(lowest replicas in 30m + pods OOM-killed in 15m,
                      # 2 * lowest replicas during OOM kills in 2h), with the lowest replicas floored at the min replica count.
                      clamp_max(
                        clamp_min(%(base30)s, %(min_replicas)d)
                        +
                        %(oom_killed_pods_2)s,
                        # The cap: 2 * the lowest count during OOM kills in 2h, floored at the min replica count.
                        # clamp_max() takes its limit as a scalar.
                        scalar(2 * clamp_min(
                          # The lowest count across 1-minute subquery points. Points without OOM kills are empty
                          # and skipped, so growth from other triggers before the OOM kills doesn't count, except
                          # up to 1 minute before them (see below).
                          min_over_time((
                            # The lowest count of the minute before the point, not the count at the point, so the
                            # first point with OOM kills still sees the count from before the trigger's own
                            # scale-out. The lookback must be at least the step, because the first point comes up
                            # to one step after the OOM kills show up. That minute can start before the OOM kills,
                            # so growth from other triggers in it also counts. A longer step is cheaper, but
                            # widens this window.
                            %(base1m)s
                            # Keeps the count only at points with pods OOM-killed in the 15 minutes before.
                            and on ()
                            %(oom_killed_pods_6)s
                          )[2h:1m])
                          # Until the first point with OOM kills, the subquery is empty and scalar() would return
                          # NaN. The fallback is the lowest count of the last minute: the OOM kills showed up less
                          # than a minute ago, so it also sees the count from before the scale-out.
                          or
                          %(base1m)s, %(min_replicas)d))
                      )
                      or vector(0)
                    ||| % {
                      base30: lowestReplicas('30m'),
                      base1m: lowestReplicas('1m'),
                      oom_killed_pods_2: indented(oomKilledPods, 2),
                      oom_killed_pods_6: indented(oomKilledPods, 6),
                      min_replicas: minReplicas,
                    },
                    threshold: '1',
                    metric_type: 'AverageValue',
                    // With "or vector(0)", the query always returns a value, so this only matters when the query fails.
                    // If kube_deployment_status_replicas is missing, the query returns 0 and the trigger is inactive.
                    ignore_null_values: false,
                  },
                ] else [])
           else []) + extra_triggers,
    },
  ),

  // When querier autoscaling is enabled the querier's "replicas" is missing from the spec
  // so the query sharding jsonnet can't compute the min number of replicas. To fix it, we
  // override it and we compute it based on the max number of replicas (worst case scenario).
  // This pessimistic logic can be removed once we'll migrate query-frontend to autoscaling too.
  local queryFrontendReplicas(querier_max_replicas) = {
    spec+: {
      local min_replicas = std.max(std.floor(0.2 * querier_max_replicas), 2),

      replicas: std.max(super.replicas, min_replicas),
    },
  },


  //
  // Helper methods
  //

  removeReplicasFromSpec:: {
    spec+: {
      // Remove the "replicas" field so that Flux doesn't reconcile it.
      replicas+:: null,
    },
  },

  local cpuToMilliCPUInt(str) = (
    // Converts any CPU requests to millicores. (eg 0.5 = 500m)
    // This is due to KEDA requiring an integer.

    if (std.isString(str) && std.endsWith(str, 'm')) then (
      std.parseInt(std.rstripChars(str, 'm'))
    ) else (
      std.parseJson(str + '') * 1000
    )
  ),

  //
  // Queriers
  //

  querier_scaled_object: if !$._config.autoscaling_querier_enabled then null else
    self.newQuerierScaledObject(
      name='querier',
      query_scheduler_container_name='query-scheduler',
      querier_container_name='querier',
      querier_max_concurrent=$.querier_args['querier.max-concurrent'],
      min_replicas=$._config.autoscaling_querier_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_querier_max_replicas_per_zone,
      target_utilization=$._config.autoscaling_querier_target_utilization,
      ignore_null_values=$._config.autoscaling_querier_ignore_null_values,
    ),

  querier_deployment: overrideSuperIfExists(
    'querier_deployment',
    if !$._config.autoscaling_querier_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Query-frontends
  //

  newQueryFrontendScaledObject(name, extra_matchers='')::
    $.newResourceScaledObject(
      name=name,
      container_name='query-frontend',
      cpu_requests=$.query_frontend_container.resources.requests.cpu,
      memory_requests=$.query_frontend_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_query_frontend_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_query_frontend_max_replicas_per_zone,
      cpu_target_utilization=$._config.autoscaling_query_frontend_cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_query_frontend_memory_target_utilization,
      extra_matchers=extra_matchers,
    ),

  query_frontend_scaled_object: if !$._config.autoscaling_query_frontend_enabled then null else
    $.newQueryFrontendScaledObject('query-frontend'),

  query_frontend_deployment: overrideSuperIfExists(
    'query_frontend_deployment',
    if $._config.autoscaling_query_frontend_enabled then $.removeReplicasFromSpec else
      if ($._config.query_sharding_enabled && $._config.autoscaling_querier_enabled) then
        queryFrontendReplicas($._config.autoscaling_querier_max_replicas_per_zone) else
        {}
  ),

  //
  // Ruler-queriers
  //

  newRulerQuerierScaledObject(name, querier_args, extra_matchers='')::
    $.newResourceScaledObject(
      name=name,
      container_name='ruler-querier',
      cpu_requests=$.ruler_querier_container.resources.requests.cpu,
      memory_requests=$.ruler_querier_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_ruler_querier_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_ruler_querier_max_replicas_per_zone,
      cpu_target_utilization=$._config.autoscaling_ruler_querier_cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_ruler_querier_memory_target_utilization,
      extra_matchers=extra_matchers,
      extra_triggers=if $._config.autoscaling_ruler_querier_workers_target_utilization <= 0 then [] else [
        {
          local name = 'ruler-querier-queries',
          local querier_max_concurrent = querier_args['querier.max-concurrent'],
          local query_params = {
            namespace: $._config.namespace,
            extra_matchers: if extra_matchers == '' then '' else ',%s' % extra_matchers,
          },

          metric_name: '%s_hpa_%s' % [std.strReplace(name, '-', '_'), $._config.namespace],

          // Each ruler-query-scheduler tracks *at regular intervals* the number of inflight requests
          // (both enqueued and processing queries) as a summary. With the following query we target
          // to have enough querier workers to run the max observed inflight requests 50% of time.
          //
          // This metric covers the case queries are piling up in the ruler-query-scheduler queue,
          // but ruler-querier replicas are not scaled up by other scaling metrics (e.g. CPU and memory)
          // because resources utilization is not increasing significantly.
          query: 'sum(max_over_time(cortex_query_scheduler_inflight_requests{container="ruler-query-scheduler",namespace="%(namespace)s",quantile="0.5"%(extra_matchers)s}[1m]))' % query_params,

          threshold: '%d' % std.floor(querier_max_concurrent * $._config.autoscaling_ruler_querier_workers_target_utilization),

          // Do not let KEDA use the value "0" as scaling metric if the query returns no result
          // (e.g. query-scheduler is crashing).
          ignore_null_values: false,
        },
      ],
    ),

  ruler_querier_scaled_object: if !$._config.autoscaling_ruler_querier_enabled || !$._config.ruler_remote_evaluation_enabled then null else
    $.newRulerQuerierScaledObject('ruler-querier', $.ruler_querier_args),

  ruler_querier_deployment: overrideSuperIfExists(
    'ruler_querier_deployment',
    if !$._config.autoscaling_ruler_querier_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Ruler-query-frontends
  //

  newRulerQueryFrontendScaledObject(name, extra_matchers='')::
    $.newResourceScaledObject(
      name=name,
      container_name='ruler-query-frontend',
      cpu_requests=$.ruler_query_frontend_container.resources.requests.cpu,
      memory_requests=$.ruler_query_frontend_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_ruler_query_frontend_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_ruler_query_frontend_max_replicas_per_zone,
      cpu_target_utilization=$._config.autoscaling_ruler_query_frontend_cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_ruler_query_frontend_memory_target_utilization,
      extra_matchers=extra_matchers,
    ),

  ruler_query_frontend_scaled_object: if !$._config.autoscaling_ruler_query_frontend_enabled || !$._config.ruler_remote_evaluation_enabled then null else
    $.newRulerQueryFrontendScaledObject('ruler-query-frontend'),

  ruler_query_frontend_deployment: overrideSuperIfExists(
    'ruler_query_frontend_deployment',
    if $._config.autoscaling_ruler_query_frontend_enabled then $.removeReplicasFromSpec else
      if ($._config.query_sharding_enabled && $._config.autoscaling_ruler_querier_enabled) then
        queryFrontendReplicas($._config.autoscaling_ruler_querier_max_replicas_per_zone) else
        {}
  ),

  //
  // Distributors
  //

  newDistributorScaledObject(name, extra_matchers='', weight=1)::
    local cpu_requests = $.distributor_container.resources.requests.cpu;
    local cpu_target_utilization = $._config.autoscaling_distributor_cpu_target_utilization;

    // After a drop, the hold/window quantile of the CPU usage over the window stays at the level before the drop
    // until the lower samples are more than hold/window of the window, that is, for hold.
    local inertiaTrigger(w) =
      local window_seconds = $.util.parseDuration(w.window);
      local hold_seconds = $.util.parseDuration(w.hold);
      assert hold_seconds < window_seconds : 'inertia scaling hold %s must be shorter than its window %s' % [w.hold, w.window];
      {
        // The name must not contain "_cpu_hpa_", which identifies the CPU trigger.
        metric_name: 'cortex_%s_cpu_inertia_%s_hpa_%s' % [std.strReplace(name, '-', '_'), w.window, $._config.namespace],

        // The subquery step is 1/12 of the hold, so the hold is accurate to about 8%.
        //
        // There is no "or vector(0)": if the query returns nothing, for example because a recording rule that it selects
        // is missing, KEDA returns an error, and the HPA doesn't scale the Deployment down. The query weight isn't
        // applied, because the query already returns the CPU usage of this Deployment only.
        //
        // The quantile has a fixed number of decimals, because Jsonnet evaluators format %g differently below 1: for
        // example, go-jsonnet formats 1/24 as 0.04167, and Rustanka as 0.0416667. Five decimals keep it accurate to 1%
        // while the window is less than 2000 times the hold.
        query: 'quantile_over_time(%.5f, (%s)[%s:%ds]) * 1000' % [
          hold_seconds / window_seconds,
          std.rstripChars($._config.autoscaling_distributor_inertia_scaling_cpu_query % { namespace: $._config.namespace, deployment: name }, '\n'),
          w.window,
          std.max(60, std.floor(hold_seconds / 12)),
        ],

        // Same threshold as the CPU trigger.
        threshold: std.toString(std.floor(cpuToMilliCPUInt(cpu_requests) * cpu_target_utilization)),
        ignore_null_values: false,
      };

    $.newResourceScaledObject(
      name=name,
      container_name='distributor',
      cpu_requests=cpu_requests,
      memory_requests=$.distributor_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_distributor_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_distributor_max_replicas_per_zone,
      cpu_target_utilization=cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_distributor_memory_target_utilization,
      with_cortex_prefix=true,
      with_ready_trigger=true,
      extra_matchers=extra_matchers,
      with_memory_trigger=!$._config.distributor_gomemlimit_enabled,
      with_oom_scale_out_trigger=$._config.autoscaling_distributor_oom_scale_out_enabled,
      weight=weight,
      extra_triggers=if !$._config.autoscaling_distributor_inertia_scaling_enabled then [] else
        [inertiaTrigger(w) for w in $._config.autoscaling_distributor_inertia_scaling_windows],
    ) + (
      {
        spec+: {
          advanced: {
            horizontalPodAutoscalerConfig: {
              behavior: {
                scaleUp: {
                  // When multiple policies are specified the policy which allows the highest amount of change is the
                  // policy which is selected by default.
                  policies: [
                    {
                      // Allow to scale up at most 50% of pods every 2m. Every 2min is chosen as enough time for new
                      // pods to be handling load and counted in the 15min lookback window.
                      //
                      // This policy covers the case we already have a high number of pods running and adding +50%
                      // in the span of 2m means adding a significant number of pods.
                      type: 'Percent',
                      value: 50,
                      periodSeconds: 60 * 2,
                    },
                    {
                      // Allow to scale up at most 50% of pods every 2m. Every 2min is chosen as enough time for new
                      // pods to be handling load and counted in the 15min lookback window.
                      //
                      // This policy covers the case we currently have a small number of pods (e.g. < 10) and limiting
                      // the scaling by percentage may be too slow when scaling up.
                      type: 'Pods',
                      value: 15,
                      periodSeconds: 60 * 2,
                    },
                  ],
                  // After a scaleup we should wait at least 2 minutes to observe the effect.
                  stabilizationWindowSeconds: 60 * 2,
                },
                scaleDown: {
                  policies: [{
                    // Allow to scale down up to 10% of pods every 2m.
                    type: 'Percent',
                    value: 10,
                    periodSeconds: 120,
                  }],
                  // Reduce the likelihood of flapping replicas. When the metrics indicate that the target should be scaled
                  // down, HPA looks into previously computed desired states, and uses the highest value from the last 30m.
                  // This is particularly high for distributors due to their reasonably stable load and their long
                  // shutdown-delay + grace period.
                  stabilizationWindowSeconds: 60 * 30,
                },
              },
            },
          },
        },
      }
    ),

  //
  // Distributors
  //

  distributor_scaled_object: if !$._config.autoscaling_distributor_enabled then null else
    $.newDistributorScaledObject('distributor'),

  distributor_deployment: overrideSuperIfExists(
    'distributor_deployment',
    if !$._config.autoscaling_distributor_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Rulers
  //

  newRulerScaledObject(name, extra_matchers='', query_weight=1)::
    $.newResourceScaledObject(
      name=name,
      container_name='ruler',
      cpu_requests=$.ruler_container.resources.requests.cpu,
      memory_requests=$.ruler_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_ruler_min_replicas_per_zone,
      max_replicas=$._config.autoscaling_ruler_max_replicas_per_zone,
      cpu_target_utilization=$._config.autoscaling_ruler_cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_ruler_memory_target_utilization,
      // To guarantee rule evaluation without any omissions, it is imperative to avoid the frequent scaling up and
      // down of the ruler. As a result, we have made the decision to set the scale down period to 600 seconds.
      scale_down_period=600,
      extra_matchers=extra_matchers,
      query_weight=query_weight,
    ),

  ruler_scaled_object: if !$._config.autoscaling_ruler_enabled then null else $.newRulerScaledObject('ruler'),

  ruler_deployment: overrideSuperIfExists(
    'ruler_deployment',
    if !$._config.autoscaling_ruler_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Alertmanagers
  //

  alertmanager_scaled_object: if !$._config.autoscaling_alertmanager_enabled then null else
    $.newResourceScaledObject(
      name='alertmanager',
      cpu_requests=$.alertmanager_container.resources.requests.cpu,
      memory_requests=$.alertmanager_container.resources.requests.memory,
      min_replicas=$._config.autoscaling_alertmanager_min_replicas,
      max_replicas=$._config.autoscaling_alertmanager_max_replicas,
      cpu_target_utilization=$._config.autoscaling_alertmanager_cpu_target_utilization,
      memory_target_utilization=$._config.autoscaling_alertmanager_memory_target_utilization,
      with_cortex_prefix=true,
    ) + {
      spec+: {
        scaleTargetRef+: {
          kind: 'StatefulSet',
        },
      },
    },

  alertmanager_statefulset: overrideSuperIfExists(
    'alertmanager_statefulset',
    if !$._config.autoscaling_alertmanager_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Compactors
  //

  // Build a CPU-based ScaledObject for a compactor StatefulSet.
  newCompactorScaledObject(service_name, min_replicas, max_replicas, cpu_target_utilization, container_name=service_name, extra_matchers='')::
    local matchers = if extra_matchers == '' then '' else ',%s' % extra_matchers;

    self.newScaledObject(service_name, $._config.namespace, {
      min_replica_count: min_replicas,
      max_replica_count: max_replicas,

      triggers: [
        {
          metric_name: 'cortex_%s_cpu_hpa_%s' % [std.strReplace(service_name, '-', '_'), $._config.namespace],
          query:
            |||
              1000 * sum (rate(container_cpu_usage_seconds_total{namespace="%(namespace)s",container="%(container)s"%(matchers)s}[2h]))
              /
              max (mimir_compactor_max_concurrency{namespace="%(namespace)s"} or vector(1))
            ||| % {
              container: container_name,
              matchers: matchers,
              namespace: $._config.namespace,
            },

          // threshold is expected to be a string.
          threshold: std.toString(1000 * cpu_target_utilization),
        },
      ],
    }, kind='StatefulSet') + {
      spec+: {
        advanced: {
          horizontalPodAutoscalerConfig: {
            behavior: {
              // Scale up fast, if needed.
              scaleUp: {
                policies: [{
                  type: 'Percent',
                  value: 25,
                  periodSeconds: $.util.parseDuration('15m'),
                }],
                selectPolicy: 'Min',  // This only applies when there are multiple policies.
                stabilizationWindowSeconds: $.util.parseDuration('10m'),
              },
              // Scale down slowly.
              scaleDown: {
                policies: [{
                  type: 'Percent',
                  value: 10,
                  periodSeconds: $.util.parseDuration('30m'),
                }],
                selectPolicy: 'Max',  // This only applies when there are multiple policies.
                stabilizationWindowSeconds: $.util.parseDuration('1h'),
              },
            },
          },
        },
      },
    },

  newCompactorSchedulerDrainScaledObject(service_name, scheduler_matchers, compactor_matchers, min_replicas, max_replicas)::
    // We calculate the estimated time it would take a single worker to drain the queue,
    // then divide by the target drain time to get the desired number of replicas.
    //
    // The estimation has 2 parts:
    // 1) Outstanding split/merge compaction jobs: outstanding_bytes / observed_avg_processing_speed, per compaction type.
    // 2) Pending plan jobs: pending_plan_jobs * observed_avg_plan_duration.
    // If we don't have enough duration samples for the rates, we fall back to fixed values based on observed data.
    // The whole expression is wrapped in a max_over_time to hold the peak across each plan cycle, smoothing the sawtooth
    // we'd otherwise get.
    //
    // Finally, the result is multiplied by a lag-trigger factor that grows from 1 to lag_max_multiplier the longer the
    // pending queue stays non-empty.
    local min_duration_samples = 12;
    local default_compaction_seconds_per_byte = 1e-7;
    local default_plan_job_seconds = 1;
    local lookback = $._config.autoscaling_compactor_scheduler_estimation_lookback;
    // TODO: peak_window should always be in sync with planning interval.
    local peak_window = '1h';

    // Extra label matchers, prefixed with ", " when set so they slot into an existing label set.
    local promql_scheduler_matchers = if scheduler_matchers == '' then '' else ', %s' % scheduler_matchers;
    local promql_compactor_matchers = if compactor_matchers == '' then '' else ', %s' % compactor_matchers;

    local estimation_vars = {
      namespace: $._config.namespace,
      promql_compactor_matchers: promql_compactor_matchers,
      lookback: lookback,
      min_duration_samples: min_duration_samples,
    };

    local compaction_query = $._config.autoscaling_compactor_scheduler_compaction_bytes_per_second_query;
    local plan_query = $._config.autoscaling_compactor_scheduler_plan_job_seconds_query;

    // Turns outstanding bytes into seconds of work: divide by a configured throughput, or multiply by the seconds/byte we measure ourselves.
    local bytes_to_seconds =
      if compaction_query != '' then
        '/ ((%s) > 0)' % compaction_query
      else |||
        * (
          sum by (compaction_type) (histogram_sum(rate(cortex_compactor_job_duration_seconds{namespace="%(namespace)s", job_type="compaction", compaction_type=~"split|merge"%(promql_compactor_matchers)s}[%(lookback)s] @ end())))
          / sum by (compaction_type) (histogram_sum(rate(cortex_compactor_compaction_job_bytes{namespace="%(namespace)s", compaction_type=~"split|merge"%(promql_compactor_matchers)s}[%(lookback)s] @ end())))
          and sum by (compaction_type) (histogram_count(increase(cortex_compactor_job_duration_seconds{namespace="%(namespace)s", job_type="compaction", compaction_type=~"split|merge"%(promql_compactor_matchers)s}[%(lookback)s] @ end()))) >= %(min_duration_samples)d
        )
      ||| % estimation_vars;

    local plan_job_seconds =
      if plan_query != '' then
        '((%s) > 0)' % plan_query
      else |||
        histogram_avg(sum(rate(cortex_compactor_job_duration_seconds{namespace="%(namespace)s", job_type="plan"%(promql_compactor_matchers)s}[%(lookback)s] @ end())))
        and on() (sum(histogram_count(increase(cortex_compactor_job_duration_seconds{namespace="%(namespace)s", job_type="plan"%(promql_compactor_matchers)s}[%(lookback)s] @ end()))) >= %(min_duration_samples)d)
      ||| % estimation_vars;

    local indented(expr, spaces) = std.strReplace(std.rstripChars(expr, '\n'), '\n', '\n' + std.repeat(' ', spaces));

    // Lag trigger: multiplies the drain-time signal by a factor that grows the longer the pending
    // queue stays non-empty. Starts at 1, grows by `lag_period_increase` per period the queue has
    // been continuously non-empty, capped at `lag_max_multiplier`.
    local lag_period_seconds = $._config.autoscaling_compactor_scheduler_drain_target_seconds;
    local lag_period_increase = 0.1;
    local lag_max_multiplier = 2;
    local lag_max_periods = (lag_max_multiplier - 1) / lag_period_increase;
    local lag_lookback_seconds = lag_max_periods * lag_period_seconds;
    local lag_multiplier = |||
      # A [1;%(max_multiplier)d] multiplier, based on the time since we last saw an empty queue.
      # We increment %(period_increase)g every %(period_seconds)d seconds of continuous pending jobs.
      * (
        1 + %(period_increase)g * (
          floor(
            (
              time()
              -
              # Most recent timestamp within the lookback window where the pending queue was empty.
              # min_over_time catches sub-minute zero dips that the outer 1m subquery grid would miss.
              # `or on() vector(0)` treats missing series as an empty queue, making the multiplier no-op.
              last_over_time(
                timestamp(
                  (sum(min_over_time(cortex_compactor_scheduler_pending_jobs{namespace="%(namespace)s"%(promql_scheduler_matchers)s}[1m])) or on() vector(0))
                  == 0
                )[%(lookback_seconds)ds:1m]
              )
            ) / %(period_seconds)d
          )
          # If no zero observed in the lookback, cap at %(max_multiplier)dx
          or on() vector(%(max_periods)d)
        )
      )
    ||| % {
      namespace: $._config.namespace,
      period_seconds: lag_period_seconds,
      period_increase: lag_period_increase,
      lookback_seconds: lag_lookback_seconds,
      max_periods: lag_max_periods,
      max_multiplier: lag_max_multiplier,
      promql_scheduler_matchers: promql_scheduler_matchers,
    };

    // Same factor, but sourced from the cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds gauge.
    local lag_multiplier_last_empty = |||
      # A [1;%(max_multiplier)d] multiplier, based on the time since we last saw an empty queue.
      # We increment %(period_increase)g every %(period_seconds)d seconds of continuous pending jobs.
      * (
        clamp_max(
          1 + %(period_increase)g * floor(
            (time() - max(max_over_time(cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds{namespace="%(namespace)s"%(promql_scheduler_matchers)s}[%(lookback_seconds)ds]) > 0)) / %(period_seconds)d
          ),
          %(max_multiplier)d
        )
        or on() vector(2)
      )
    ||| % {
      namespace: $._config.namespace,
      period_seconds: lag_period_seconds,
      period_increase: lag_period_increase,
      lookback_seconds: lag_lookback_seconds,
      max_periods: lag_max_periods,
      max_multiplier: lag_max_multiplier,
      promql_scheduler_matchers: promql_scheduler_matchers,
    };

    local q = |||
      max_over_time(
        (
          (
            # Compaction jobs: outstanding bytes * seconds/byte per compaction type
            sum(
              (
                sum by (compaction_type) (cortex_compactor_scheduler_incomplete_compaction_jobs_bytes{namespace="%(namespace)s", compaction_type=~"split|merge"%(promql_scheduler_matchers)s})
                %(bytes_to_seconds)s
              )
              or
              sum by (compaction_type) (cortex_compactor_scheduler_incomplete_compaction_jobs_bytes{namespace="%(namespace)s", compaction_type=~"split|merge"%(promql_scheduler_matchers)s}) * %(default_compaction_seconds_per_byte)g
            )
            +
            # Plan jobs: pending jobs * seconds/job.
            sum(cortex_compactor_scheduler_pending_jobs{namespace="%(namespace)s", job_type="plan"%(promql_scheduler_matchers)s})
            * (
              %(plan_job_seconds)s
              or on() vector(%(default_plan_job_seconds)d)
            )
          )
          / %(drain_target_seconds)d
        )[%(peak_window)s:5m]
      )
      %(lag_multiplier)s
    ||| % {
      namespace: $._config.namespace,
      drain_target_seconds: $._config.autoscaling_compactor_scheduler_drain_target_seconds,
      bytes_to_seconds: indented(bytes_to_seconds, 10),
      plan_job_seconds: indented(plan_job_seconds, 8),
      default_compaction_seconds_per_byte: default_compaction_seconds_per_byte,
      default_plan_job_seconds: default_plan_job_seconds,
      peak_window: peak_window,
      promql_scheduler_matchers: promql_scheduler_matchers,
      lag_multiplier:
        if !$._config.autoscaling_compactor_scheduler_lag_trigger_enabled then ''
        else if $._config.autoscaling_compactor_scheduler_lag_trigger_use_last_empty_metric then lag_multiplier_last_empty
        else lag_multiplier,
    };

    self.newScaledObject(service_name, $._config.namespace, {
      min_replica_count: min_replicas,
      max_replica_count: max_replicas,
      triggers: [
        {
          metric_name: 'cortex_%s_drain_scheduler_hpa_%s' % [std.strReplace(service_name, '-', '_'), $._config.namespace],
          query: q,
          metric_type: 'AverageValue',  // HPA will compute desired replicas as "<query result> / <threshold>".
          threshold: '1',
          // We always expect results, unless something is wrong.
          ignore_null_values: false,
        },
      ],
    }, kind='StatefulSet') + {
      spec+: {
        advanced: {
          horizontalPodAutoscalerConfig: {
            // In general we want to minimize scale-up/down frequency to avoid ring disruptions,
            // But we are more tolerant to it when scaling up, as we prefer to not fall behind.
            behavior: {
              scaleUp: {
                policies: [{
                  // Allow for big jumps to quickly reach the desired replica count
                  type: 'Percent',
                  value: 100,
                  periodSeconds: $.util.parseDuration('10m'),
                }],
                selectPolicy: 'Max',  // This only applies when there are multiple policies.
                // React quickly to scale ups
                stabilizationWindowSeconds: $.util.parseDuration('5m'),
              },
              scaleDown: {
                policies: [{
                  // Allow for big jumps to quickly reach the desired replica count.
                  type: 'Percent',
                  value: 50,
                  periodSeconds: $.util.parseDuration('30m'),  // Maximum allowed by KEDA/HPA
                }],
                selectPolicy: 'Max',  // This only applies when there are multiple policies.
                // Probably the most important config: react slowly to scale downs.
                // The scheduler re-plans every hour, don't rush it.
                stabilizationWindowSeconds: $.util.parseDuration('1h'),
              },
            },
          },
        },
      },
    },

  // When the compactor-scheduler is enabled, scale compactors based on the scheduler queue drain time,
  // otherwise fall back to CPU-based autoscaling.
  compactor_scaled_object:
    if $._config.autoscaling_compactor_scheduler_drain_enabled then
      $.newCompactorSchedulerDrainScaledObject(
        'compactor',
        '',
        '',
        $._config.autoscaling_compactor_min_replicas,
        $._config.autoscaling_compactor_max_replicas,
      )
    else if $._config.autoscaling_compactor_enabled then
      $.newCompactorScaledObject(
        'compactor',
        $._config.autoscaling_compactor_min_replicas,
        $._config.autoscaling_compactor_max_replicas,
        $._config.autoscaling_compactor_cpu_target_utilization,
      )
    else null,

  compactor_statefulset: overrideSuperIfExists(
    'compactor_statefulset',
    if !$._config.autoscaling_compactor_enabled then {} else $.removeReplicasFromSpec
  ),

  //
  // Store-gateway autoscaling is in store-gateway-autoscaling.libsonnet due to needing
  // to be applied after multi-zone configuration.
  //
}
