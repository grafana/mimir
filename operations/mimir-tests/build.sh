#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only

set -euo pipefail

# Start from a clean setup.
rm -rf jsonnet-tests && mkdir jsonnet-tests
cd jsonnet-tests

# Initialise the Jsonnet project.
"${TANKA_BIN:-tk}" init --k8s=1.35

# Install Mimir jsonnet from this branch.
jb install ../operations/mimir

# Create a test environment.
mkdir -p "environments/test"

# Import all test files so we can have a test inheriting from another one.
cp ../operations/mimir-tests/test*.jsonnet environments/test/

# Run tests.
export PAGER=cat
TESTS=$(ls -1 ../operations/mimir-tests/test*.jsonnet)

for FILEPATH in $TESTS; do
  # Extract the filename (without extension).
  TEST_NAME=$(basename -s '.jsonnet' "$FILEPATH")

  echo "Importing $TEST_NAME"

  # Copy the desired test in main.jsonnet so that it will be compiled by default.
  cp "$FILEPATH" "environments/test/main.jsonnet"

  # The renderer needs an environment spec even when only generating manifests.
  cp environments/default/spec.json "environments/test/spec.json"

  START=$(date '+%s.%N')
  "${TANKA_BIN:-tk}" show --dangerous-allow-redirect "environments/test" > "../operations/mimir-tests/${TEST_NAME}-generated.yaml"
  END=$(date '+%s.%N')
  TIME=$(printf '%.2f' "$(echo "$END - $START" | bc)")
  echo "Compiled $TEST_NAME (${TIME}s)"
done
