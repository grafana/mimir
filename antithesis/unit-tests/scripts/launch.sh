#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds a shard's image, validates its config and launches an Antithesis run of it. Check the
# task's compute budget before each launch.
#
# Usage: scripts/launch.sh <shard> <max compute hours>
# Environment:
#   SKIP_IMAGE  Set to 1 to launch the image already built by scripts/image.sh.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
SHARD=${1:?usage: scripts/launch.sh <shard> <max compute hours>}
HOURS=${2:?usage: scripts/launch.sh <shard> <max compute hours>}
PLUGIN_VERSION=0.2.4

if [ "${SKIP_IMAGE:-0}" != 1 ]; then
    "${DIR}/scripts/image.sh" "${SHARD}"
fi
# Validate a copy whose container has its own name, so it can't clash with another workload's
# local "driver" container.
VALIDATE=$(mktemp -d)
trap 'rm -rf "${VALIDATE}"' EXIT
sed 's/container_name: driver$/container_name: driver-unit-tests/' "${DIR}/config/${SHARD}/docker-compose.yaml" \
    >"${VALIDATE}/docker-compose.yaml"
snouty validate "${VALIDATE}"
snouty launch --launcher basic_test --config "${DIR}/config/${SHARD}" \
    --test-name "mimir-unit-tests-${SHARD}" \
    --description "Mimir unit tests, ${SHARD} shard, with -race and coverage instrumentation" \
    --source "mimir-unit-tests-${SHARD}" \
    --max-compute-hours "${HOURS}" \
    --fault-tolerance resilient \
    --fault-exclusions '^driver$' \
    --param "attrs.plugin_version=${PLUGIN_VERSION}" \
    --param attrs.workload=unit-tests \
    --param "attrs.shard=${SHARD}"
