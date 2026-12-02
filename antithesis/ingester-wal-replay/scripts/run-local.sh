#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Runs the ingester-wal-replay workload locally, without faults, and lists the Antithesis
# assertions that would fail in a run. Build the images first with scripts/build.sh.
#
# Environment variables:
#   DURATION                  Seconds of workload after setup complete (default 300).
#   EVENTUALLY_AFTER_SECONDS  Run the driver's eventually after this many seconds (default off).
#   KEEP                      Set to 1 to keep the system running afterwards.
#
# The logs and assertion files of each run are kept in .local/runs/<time>.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "${DIR}"
export COMPOSE_FILE=config/docker-compose.yaml:docker-compose.local.yaml
export EVENTUALLY_AFTER_SECONDS=${EVENTUALLY_AFTER_SECONDS:-0}
if [ "${EVENTUALLY_AFTER_SECONDS}" != "0" ]; then
    export EVENTUALLY_DISABLED=
fi
DURATION=${DURATION:-300}
RUN_DIR=.local/runs/$(date +%Y%m%d-%H%M%S)

docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true
rm -rf .local/sdk && mkdir -p .local/sdk "${RUN_DIR}"
chmod 777 .local/sdk

collect() {
    docker compose logs --no-color --timestamps > "${RUN_DIR}/compose.log" 2>&1 || true
    cp .local/sdk/*.jsonl "${RUN_DIR}/" 2>/dev/null || true
    if [ "${KEEP:-0}" != "1" ]; then
        docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true
    fi
}
trap collect EXIT

docker compose up --detach
docker compose exec -T driver /opt/antithesis/test/v1/main/first_start_workload

echo "Waiting for setup complete"
timeout 600 sh -c 'until grep -qs antithesis_setup .local/sdk/driver.jsonl; do sleep 5; done'
echo "Setup complete; running the workload for ${DURATION}s"
sleep "${DURATION}"

echo
echo "Assertions that would fail in a run (expected without faults: only reach claims that need them):"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "\(.[0].display_type)\t\(.[0].message)"' .local/sdk/*.jsonl | sort -u
echo
echo "Assertions hit:"
jq -rs '[.[].antithesis_assert // empty | select(.hit)] | group_by(.message)[]
  | "\(length)\t\(.[0].display_type)\t\(.[0].message)"' .local/sdk/*.jsonl | sort -k3
echo
echo "Logs and assertions: ${RUN_DIR}"
