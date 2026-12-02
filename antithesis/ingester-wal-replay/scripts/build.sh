#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds the images of the ingester-wal-replay workload for linux/amd64, with Antithesis
# instrumentation, into the local image store, and pulls Kafka.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "${DIR}/../.." && pwd)

docker build --platform linux/amd64 -t walrp-mimir:latest \
    -f "${DIR}/mimir/Dockerfile" "${ROOT}"
docker build --platform linux/amd64 -t walrp-driver:latest \
    -f "${DIR}/driver/Dockerfile" "${DIR}"
docker pull --quiet --platform linux/amd64 confluentinc/cp-kafka:8.3.2 >/dev/null
