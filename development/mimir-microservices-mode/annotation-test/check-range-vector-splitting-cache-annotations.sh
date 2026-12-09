#!/usr/bin/env bash
# Checks the histogram_quantile info of an expression nested in a split subquery, when part of the result comes from the
# range vector splitting cache. Query 1 writes the cache entry for an aligned 10m split, query 2 (1m later) uses it, and
# query 3 is query 2 with no-store. Queries 2 and 3 must give the same details (count, time range) and a position.
#
# The cache doesn't store splits inside the out-of-order window (1h in config/mimir.yaml), and only ~20m of data is
# queryable, so this needs a short window for the tenant. See README.md, "Range vector splitting cache".
set -euo pipefail

QF=${QF:-localhost:8007}
QUERIERS=${QUERIERS:-localhost:8005 localhost:8009}

if ! curl -s "$QF/runtime_config?mode=diff" | grep -q 'out_of_order_time_window: 5m'; then
  echo "The 5m out-of-order window override is not loaded. See README.md, \"Range vector splitting cache\"." >&2
  exit 1
fi

now=$(date +%s)
b=$(((now - 360) / 600 * 600)) # A 10m boundary at least 6m ago, so the split before it is outside the 5m window.
q="max_over_time(histogram_quantile(0.$RANDOM, rate(anno_test_a_bucket[1m]))[15m:1m])"

# The range vector splitting cache runs in the queriers, because of remote execution.
cache_stats() {
  for p in $QUERIERS; do curl -s "$p/metrics"; done | awk '
    /^mimir_query_engine_intermediate_result_cache_hits_total/ {h += $2}
    /^mimir_query_engine_intermediate_result_cache_requests_total/ {r += $2}
    END {printf "cache requests=%d hits=%d", r, h}'
}

run() { # name, time, curl options...
  printf '%-16s t=%s, before: %s\n  ' "$1" "$(date -u -d @"$2" +%T)" "$(cache_stats)"
  curl -s "${@:3}" "$QF/prometheus/api/v1/query" --data-urlencode "query=$q" -d time="$2" | jq -c '.infos'
}

run "1 writes cache" $((b + 30))
run "2 cached split" $((b + 90))
run "3 no-store" $((b + 90)) -H 'Cache-Control: no-store'
echo "after: $(cache_stats) (query 2 must add 1 request and 1 hit, query 3 adds none)"
