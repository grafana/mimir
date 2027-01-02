#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
RULES_FILE="${SCRIPT_DIR}"/test-scaling-deployment-names/rules.yaml
FAILED=0

assert_failed() {
  echo ""
  echo -e "$1"
  echo ""
  FAILED=1
}

# The required_replicas scaling rules that set a static deployment label must use the configured names.
# The CPU and memory rules take the deployment label from the series, so they have none.
DEPLOYMENTS=$(yq -r '.groups[].rules[] | select(.record != null and (.record | test("required_replicas:count$")) and .labels.deployment != null) | .labels.deployment' "${RULES_FILE}" | sort -u | tr '\n' ' ')
EXPECTED="mimir-chunks-cache mimir-distributor mimir-ingester "
if [ "${DEPLOYMENTS}" != "${EXPECTED}" ]; then
  assert_failed "The required_replicas scaling rules use the deployment labels '${DEPLOYMENTS}', expected '${EXPECTED}'"
fi

# The memcached scaling rule must select memcached with the configured job regex.
MEMCACHED_EXPR=$(yq -r '.groups[].rules[] | select(.labels.deployment == "mimir-chunks-cache") | .expr' "${RULES_FILE}")
if ! grep -qF 'memcached_limit_bytes{job=~".+/chunks-cache"}' <<< "${MEMCACHED_EXPR}"; then
  assert_failed "The memcached scaling rule does not use the configured job regex:\n${MEMCACHED_EXPR}"
fi
if grep -qF '.+/memcached' <<< "${MEMCACHED_EXPR}"; then
  assert_failed "The memcached scaling rule still uses the default job regex:\n${MEMCACHED_EXPR}"
fi

exit $FAILED
