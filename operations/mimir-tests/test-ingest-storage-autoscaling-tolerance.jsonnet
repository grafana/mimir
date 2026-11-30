// Ingest storage ingester autoscaling with a custom HPA tolerance.
(import 'test-ingest-storage-autoscaling-one-trigger.jsonnet') {
  _config+:: {
    ingest_storage_ingester_autoscaling_tolerance: 0.05,
  },
}
