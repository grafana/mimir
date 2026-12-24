(import 'mixin-compiled.libsonnet') + {
  _config+:: {
    // Names used by the Helm chart with the release name "mimir".
    scaling_deployment_names: {
      distributor: 'mimir-distributor',
      ingester: 'mimir-ingester',
      memcached: 'mimir-chunks-cache',
    },
    scaling_memcached_job_regex: '.+/chunks-cache',
  },
}
