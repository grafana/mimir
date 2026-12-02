#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds, validates and launches an Antithesis run of the ingester-wal-replay workload.
#
# Usage: scripts/launch.sh COMPUTE_HOURS [DESCRIPTION]
#
# Check the task's compute budget before each launch.
set -euo pipefail

if [ $# -lt 1 ]; then
    echo "usage: $0 COMPUTE_HOURS [DESCRIPTION]" >&2
    exit 2
fi
HOURS=$1
DESCRIPTION=${2:-ingester WAL replay}

DIR=$(cd "$(dirname "$0")/.." && pwd)
"${DIR}/scripts/build.sh"
snouty validate --timeout 10m "${DIR}/config"
snouty launch --launcher basic_test \
    --config "${DIR}/config" \
    --test-name ingester-wal-replay \
    --description "${DESCRIPTION}" \
    --max-compute-hours "${HOURS}" \
    --fault-tolerance high_availability \
    --fault-exclusions '^driver$' \
    --setup-timeout 10m \
    --param attrs.workload=ingester-wal-replay \
    --param attrs.plugin_version=0.2.4 \
    --param attrs.mimir_commit="$(git -C "${DIR}" rev-parse --short HEAD)"
