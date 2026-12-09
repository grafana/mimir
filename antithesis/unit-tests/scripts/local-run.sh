#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Runs a shard's driver locally as Antithesis would, without faults: it waits for setup complete,
# runs the first test command, lets the driver run for a while, then lists the assertions that
# would fail in a run.
#
# Usage: scripts/local-run.sh <shard> [seconds]   Writes .build/local/<shard>/.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
SHARD=${1:?usage: scripts/local-run.sh <shard> [seconds]}
SECONDS_TO_RUN=${2:-300}
OUT="${DIR}/.build/local/${SHARD}"
NAME="mimir-unit-tests-local-${SHARD}"

rm -rf "${OUT}"
mkdir -p "${OUT}"
docker rm -f "${NAME}" >/dev/null 2>&1 || true
trap 'docker rm -f "${NAME}" >/dev/null 2>&1 || true' EXIT

docker run -d --name "${NAME}" --platform linux/amd64 \
    -e ANTITHESIS_SDK_LOCAL_OUTPUT=/out/sdk.jsonl -v "${OUT}:/out" "mimir-unit-tests:${SHARD}" >/dev/null
timeout 300 sh -c "until grep -qs antithesis_setup '${OUT}/sdk.jsonl'; do sleep 2; done"
docker exec "${NAME}" /opt/antithesis/test/v1/main/first_start_workload
echo "setup complete; running for ${SECONDS_TO_RUN}s"
sleep "${SECONDS_TO_RUN}"
docker logs "${NAME}" >"${OUT}/driver.log" 2>&1

grep -c '^=== RUN' "${OUT}/driver.log" | xargs echo "runs started:"
grep -c '^=== PASS' "${OUT}/driver.log" | xargs echo "runs passed:"
grep '^=== FAIL' "${OUT}/driver.log" || true
echo
echo "Assertions that would fail in a run:"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "\(.[0].display_type)\t\(.[0].message)"' "${OUT}/sdk.jsonl"
