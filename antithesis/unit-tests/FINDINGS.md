# Findings from running the unit tests in Antithesis

Compute budget for this task: 300 compute hours.

## Runs

| Run | Shard | Compute hours | Result |
| --- | ----- | ------------- | ------ |
| `3a8456a5f70ba929d918eb2add909c66-67-43` | write | 12 | in progress |

## Harness and tooling issues

- **antithesis-go-toolexec v0.9.0 can't catalog packages with `.pb.go` files.** It skips `.pb.go`
  files when instrumenting, as intended, but then type-checks only the remaining files to catalog
  the package's assertions, so types defined in generated code are undefined:
  `type-checking github.com/grafana/mimir/pkg/blockbuilder/schedulerpb for cataloguing:
  pkg/blockbuilder/schedulerpb/client.go:27:27: undefined: JobKey`. The same happens for
  `pkg/streamingpromql/types`. Worked around with `ANTITHESIS_SKIP_CATALOG=1`; Mimir's assertions
  are all `Unreachable`, which need no catalog. Worth reporting on
  `antithesishq/antithesis-sdk-go`.

## Bugs
