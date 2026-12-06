#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds mimir-unit-tests:<shard>, the image of one shard, from scripts/build.sh's output.
#
# Usage: scripts/image.sh <shard>
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
BUILD="${DIR}/.build"
SHARD=${1:?usage: scripts/image.sh <shard>}
CONTEXT="${BUILD}/context/${SHARD}"

rm -rf "${CONTEXT}"
mkdir -p "${CONTEXT}/tests"
"${DIR}/scripts/shards.sh" "${SHARD}" >"${CONTEXT}/tests/manifest.tsv"
if [ ! -s "${CONTEXT}/tests/manifest.tsv" ]; then
    echo "shard ${SHARD} has no packages" >&2
    exit 1
fi
# Hard links keep the context cheap; Docker copies their contents.
cut -f3 "${CONTEXT}/tests/manifest.tsv" | while read -r binary; do
    ln "${BUILD}/bin/${binary}" "${CONTEXT}/tests/${binary}"
done
ln "${BUILD}/src.tar" "${BUILD}/driver" "${CONTEXT}/"
cp -R "${BUILD}/symbols" "${CONTEXT}/symbols"
cp "${DIR}/driver/first_start_workload" "${DIR}/driver/serial_driver_wait" "${CONTEXT}/"

docker build --platform linux/amd64 -t "mimir-unit-tests:${SHARD}" -f "${DIR}/driver/Dockerfile" "${CONTEXT}"
echo "built mimir-unit-tests:${SHARD}: $(wc -l <"${CONTEXT}/tests/manifest.tsv" | tr -d ' ') packages, $(du -sh "${CONTEXT}/tests" | cut -f1) of binaries"
