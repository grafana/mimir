#!/usr/bin/env bash
# Runs queries A-D (see README.md, "Case 2") against the query-frontend, with and without the cache, and prints the
# histogram_quantile info for each. Waits until just after a 10m boundary, so that one whole 10m split is before the
# freshness threshold (now-10m) and still inside the ingester window (now-20m).
set -euo pipefail

QF=${QF:-localhost:8007/prometheus/api/v1}

until m=$(($(date +%s) % 600)); [ $m -ge 20 ] && [ $m -lt 120 ]; do sleep 2; done

now=$(date +%s)
s0=$((now / 600 * 600 - 1200))
echo "now $(date -u +%T), split $(date -u -d @$s0 +%T)-$(date -u -d @$((s0 + 600)) +%T), freshness threshold $(date -u -d @$((now - 600)) +%T)"

q="histogram_quantile(0.$RANDOM, rate(anno_test_a_bucket[1m]))"

f() {
  jq -r '(.error // empty), "steps=\([.data.result[0].values[]?[0]] | length)", (.infos[]? | sub("PromQL info: input to histogram_quantile needed to be fixed for monotonicity \\(see [^)]*\\)"; "info"))' | paste -sd' '
}

r() {
  local h=()
  [ -n "${4:-}" ] && h=(-H 'Cache-Control: no-store')
  printf '%-26s %s-%s %-8s ' "$1" "$(date -u -d @"$2" +%H:%M)" "$(date -u -d @"$3" +%H:%M)" "${4:-cache}"
  curl -s "${h[@]}" "$QF/query_range" --data-urlencode "query=$q" -d start="$2" -d end="$3" -d step=60 | f
}

r "A writes cache" $((s0 + 180)) $((s0 + 420))
r "A again" $((s0 + 180)) $((s0 + 420))
r "B inside A" $((s0 + 240)) $((s0 + 300))
r "B" $((s0 + 240)) $((s0 + 300)) no-store
r "C = A 1 step later" $((s0 + 240)) $((s0 + 480))
r "C" $((s0 + 240)) $((s0 + 480)) no-store
r "D 1 step before A" $((s0 + 120)) $((s0 + 120))
r "D" $((s0 + 120)) $((s0 + 120)) no-store
