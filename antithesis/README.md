# Antithesis workloads

## unit-tests

Runs Mimir's unit tests in [Antithesis](https://antithesis.com). Every package's test binary is
built with the race detector, the Antithesis SDK enabled (so Mimir's own SDK assertions are live)
and Antithesis coverage instrumentation of Mimir and dskit. In Antithesis, thread pausing, CPU
modulation and clock skips reach every process, so the tests run under interleavings and timing
that a normal run rarely sees.

**What the driver does.** The driver, `unit-tests/driver`, is the container's main process. After
setup it loops forever: it draws a package, one of its top-level tests (or, one run in ten, the
whole package with `-test.shuffle`) and a `GOMAXPROCS` of 1, 2, 4 or 8 from Antithesis, decompresses
the package's test binary, runs it in the package's source directory and classifies the output:
test failure, data race, panic, runtime fatal error, `-test.timeout` expiry, or crash. It doesn't use
hegel: a test runner has no model to check, so it draws straight from the SDK's random package.

**Properties.**

- `unit tests pass in <package>`, one per package: every run of the package's tests passes. Its
  details give the test, `GOMAXPROCS`, shuffle seed, failure kinds, failed tests, an excerpt of the
  output and the path of the full output, which the driver keeps for its last ten failed runs.
- `every selected test exists`: the manifest lists only real tests.
- `a unit test run passes` and `a unit test run fails` (sometimes): the harness runs tests at all,
  and failures are reachable.
- `the workload starts` (reachable), and Mimir's own `assert.Unreachable` assertions.

**Shards.** The Antithesis machine has 10 GB of RAM, which also holds the container's filesystem,
so the binaries can't all go in one image. `shards.txt` splits the packages into five shards of at most about 0.7 GB; each has
its own image, `mimir-unit-tests:<shard>`, and config directory, `config/<shard>`. Binaries are
stored zstd-compressed, and the driver decompresses only the ones it is running.

**Faults.** Launch with `--fault-tolerance resilient --fault-exclusions '^driver$'`. Excluding the
only container rules out node pauses and throttling, which would turn every timing assumption in a
test into a failure, but thread pausing, CPU modulation and clock skips still apply.

### Build, run locally and launch

Needs `go`, `zig` (the cross C compiler for cgo and the race detector), `zstd`, Docker and snouty.

```sh
cd antithesis/unit-tests
scripts/build.sh                # all test binaries and the driver, into .build/
scripts/shards.sh               # the size of each shard
scripts/image.sh <shard>        # mimir-unit-tests:<shard>
scripts/baseline.sh <shard>     # every package once, as CI does, without Antithesis
scripts/local-run.sh <shard>    # the driver as Antithesis runs it, for 5 minutes
scripts/launch.sh <shard> <compute hours>
```

`skip.txt` lists tests that can't run in Antithesis at all; a test that fails because of a bug
stays in. To rerun one test the way a run did, use the details of its failing example:

```sh
docker run --rm --platform linux/amd64 mimir-unit-tests:<shard> \
    driver -package <package> -test <test> -cpu <cpu> -count 20
```
