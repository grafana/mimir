#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
ALERTS_FILE="${SCRIPT_DIR}"/test-alert-summary/alerts.yaml
FAILED=0

assert_failed() {
  MSG=$1

  echo ""
  echo -e "$MSG"
  echo ""
  FAILED=1
}

echo "Checking ${ALERTS_FILE}"

# Every alert must have a non-empty summary annotation.
MISSING=$(yq eval '.groups[].rules[] | select(has("alert")) | select((.annotations.summary // "") == "") | .alert' "${ALERTS_FILE}")
if [ -n "$MISSING" ]; then
  assert_failed "The following alerts have no summary annotation:\n$MISSING"
fi

# Summaries built from alert names keep acronyms and proper nouns readable.
assert_summary() {
  ALERT=$1
  EXPECTED=$2

  ACTUAL=$(yq eval ".groups[].rules[] | select(.alert == \"${ALERT}\") | .annotations.summary" "${ALERTS_FILE}" | sort -u)
  if [ "$ACTUAL" != "$EXPECTED" ]; then
    assert_failed "Unexpected summary for ${ALERT}:\n  expected: ${EXPECTED}\n  actual:   ${ACTUAL}"
  fi
}

assert_summary MimirRingMembersMismatch "Mimir ring members mismatch."
assert_summary MimirKVStoreFailure "Mimir KV store failure."
assert_summary MimirIngesterTSDBWALCorrupted "Mimir ingester TSDB WAL corrupted."
assert_summary MimirIngesterKafkaReadFailed "Mimir ingester Kafka read failed."
assert_summary MimirDistributorGcUsesTooMuchCpu "Mimir distributor GC uses too much CPU."

if [ $FAILED -ne 0 ]; then
  exit 1
fi
