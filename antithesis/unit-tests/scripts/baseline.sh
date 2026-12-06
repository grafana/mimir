#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Runs every package of a shard once, whole and unshuffled as CI does, in the shard's image
# without Antithesis. A test that fails here fails without any faults: either the environment
# can't run it (list it in skip.txt) or it is broken outright.
#
# Usage: scripts/baseline.sh <shard> [parallel]   Writes .build/baseline/<shard>/.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
SHARD=${1:?usage: scripts/baseline.sh <shard> [parallel]}
PARALLEL=${2:-3}
OUT="${DIR}/.build/baseline/${SHARD}"

rm -rf "${OUT}"
mkdir -p "${OUT}"
docker run --rm --platform linux/amd64 -v "${OUT}:/baseline" "mimir-unit-tests:${SHARD}" \
    driver -baseline -baseline-parallel "${PARALLEL}" -baseline-out /baseline 2>&1 | tee "${OUT}/summary.txt"
