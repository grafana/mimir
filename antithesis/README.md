# Antithesis workloads

## ingester-wal-replay

Tests that an ingester's WAL replay finds a series record for every record it replays: the
"Unknown series references" warnings of the TSDB. A record of an unknown series is dropped on
replay, so the warning means samples, exemplars or metadata that the ingester had accepted are
lost from its head.

### What it runs

`config/docker-compose.yaml`: Mimir with ingest storage (Kafka), a distributor, and three ingesters,
one per partition, plus the driver. Each ingester runs Mimir under `mimir/supervisor`, which kills
or stops Mimir when the driver asks and starts it again, so that it replays its WAL. The
supervisor also restarts Mimir when it exits by itself, as it does when it can't reach Kafka at
startup; the distributor runs under it for that reason. The TSDB
settings in `mimir/mimir.yaml` make the head and WAL lifecycle happen within minutes: 1m blocks,
small WAL segments, 10s head compaction checks, 30s idle compaction, idle TSDB closing after 1m (checked every 30s, with a test-only flag), early
compaction, and a 5m out-of-order window. The ingesters differ in WAL segment size, replay
concurrency, WAL compression, block shipping, chunk snapshots on shutdown and timely compaction.

The driver (`driver/`, a [hegel](https://hegel.dev) state machine in Go) writes with remote write,
with the API, OTLP and rule sources, to five tenants: floats, counters with exemplars, native
histograms with integer, float and custom buckets, and metadata. Its samples are recent, out of
order, too old or ahead of the clock, and a request can hold several samples of a series in any
order. It churns series and marks them stale, revives series the head may have dropped, writes
the same new series from two sources at once, makes tenants idle, asks ingesters to flush, and
kills or stops ingesters at any time, including during the replay of a previous restart.

### Properties

The guarantees are assertions in the vendored TSDB (`vendor/.../tsdb/antithesis_assertions.go`),
at each place the TSDB reports unknown references:

| Property | Type |
| --- | --- |
| WAL replay found samples of series without a series record | Unreachable |
| WAL replay found exemplars, metadata or tombstones of series without a series record | Unreachable |
| WAL replay found records of series before their series record | Unreachable |
| WAL replay found the series record of an earlier segment's unknown series | Unreachable |
| WBL replay found records of series without a series record | Unreachable |
| chunk snapshot replay found records of series without a series record | Unreachable |
| Mimir crashed with a Go panic or fatal error | Unreachable (supervisor) |
| ingester failed to open an existing TSDB | Unreachable (ingester) |
| ingesters serve again after faults stop and a final restart | Always (driver's eventually) |

Exploration assertions in the TSDB, the ingester and the driver mark the situations that lead
there: replays of checkpoints, of duplicate series records and of the WBL, checkpoints that drop
series records, head GC, samples rejected at commit, appends racing GC, idle and early
compactions, idle TSDBs closed, restarts during replay, and pushes of the same new series from
two sources.

These assertions are test-only: they are no-ops unless Mimir is built with the
`enable_antithesis_sdk` tag.

### Build, run locally, launch

```
antithesis/ingester-wal-replay/scripts/build.sh               # instrumented linux/amd64 images
antithesis/ingester-wal-replay/scripts/run-local.sh           # 5 minutes without faults
DURATION=120 EVENTUALLY_AFTER_SECONDS=60 antithesis/ingester-wal-replay/scripts/run-local.sh
antithesis/ingester-wal-replay/scripts/launch.sh 12 "description"
```

`run-local.sh` lists the assertions that would fail in a run, and keeps the logs and assertion
files in `.local/runs/`. Runs use `--fault-tolerance high_availability`, with the driver excluded
from faults.

### Findings

See `ingester-wal-replay/FINDINGS.md`.
