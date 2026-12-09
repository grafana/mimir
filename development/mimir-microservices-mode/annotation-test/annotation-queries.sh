#!/usr/bin/env bash
# Annotation test queries for the microservices compose stack. Needs push-test-histograms.sh running (SERIES=8: 4
# non-monotonic series per metric) and, for the sgn() cases, the local "add test annotation" commit.
# Expected hq count = 4 x (steps with data) per metric. Each run uses a new quantile, so the first run of a query is
# never a cache hit.
set -euo pipefail

QF=${QF:-localhost:8007}/prometheus/api/v1
QUERIER=${QUERIER:-localhost:8005}/prometheus/api/v1
now=$(date +%s)
end=$((now - now % 60 - 60))
start=$((end - 900)) # 15m: two 10m splits, 16 steps
qt=0.$((RANDOM % 900 + 100))

run() { # name, api (query or query_range), base URL, query, curl options...
  local name=$1 api=$2 base=$3 query=$4
  shift 4
  local range=()
  # START overrides the start of a range query, for example for a query in a single split time range.
  [[ $api == query_range ]] && range=(-d start=${START:-$start} -d end=$end -d step=60)
  # TIME overrides the time of an instant query, for example to use the same cached splits at two times.
  [[ $api == query ]] && range=(-d time=${TIME:-$end})
  printf '%-34s ' "$name"
  curl -s "$@" "$base/$api" --data-urlencode "query=$query" "${range[@]}" | jq -c '{status, infos, warnings}'
}

NS=(-H 'Cache-Control: no-store')
HQ="histogram_quantile($qt, rate(anno_test_a_bucket[1m]))"

run "1 instant, sharded" query "$QF" "$HQ" "${NS[@]}"
run "2 range, split+sharded" query_range "$QF" "$HQ" "${NS[@]}"
run "3 range, not sharded" query_range "$QF" "$HQ" "${NS[@]}" -H 'Sharding-Control: 0'
run "4 a or b, 1 merged info (2x)" query_range "$QF" "$HQ or histogram_quantile($qt, rate(anno_test_b_bucket[1m]))" "${NS[@]}"
run "5 raw a or b (no name: 1 info, 2x)" query "$QF" "histogram_quantile($qt, anno_test_a_bucket) or histogram_quantile($qt, anno_test_b_bucket)" "${NS[@]}"
run "6 same expr twice (CSE)" query_range "$QF" "$HQ + $HQ" "${NS[@]}"
run "7 @ end(), 2 splits, no details" query_range "$QF" "histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))" "${NS[@]}"
run "7b @ end(), not sharded, no det." query_range "$QF" "histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))" "${NS[@]}" -H 'Sharding-Control: 0'
START=$((end - 300)) run "7c @ end(), 1 split, no details" query_range "$QF" "histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))" "${NS[@]}"
run "7d @ end() subquery, no details" query_range "$QF" "max_over_time(${HQ}[5m:1m] @ end())" "${NS[@]}"
run "7e @ end() in scalar, no details" query_range "$QF" "vector(1) * scalar(sum(histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))))" "${NS[@]}"
run "7f HQ + @ end(), 1 info, no det." query_range "$QF" "$HQ + on(instance) histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))" "${NS[@]}"
run "7g instant @ end(), details" query "$QF" "histogram_quantile($qt, rate(anno_test_a_bucket[1m] @ end()))" "${NS[@]}"
run "8 subquery spin-off" query "$QF" "max_over_time(${HQ}[10m:1m])" "${NS[@]}"
run "9 range vector splitting" query "$QF" "histogram_quantile($qt, sum by (le, instance) (rate(anno_test_a_bucket[30m])))" "${NS[@]}"
# histogram_quantile nested in a split subquery (range < 1h, so not spun off). The aligned 10m split is cached in the
# range vector splitting cache, which no-store skips. Run 2, 1m later, uses the cached split: its info must have the
# same details as the no-store run at the same time, and a position.
NESTED="max_over_time(${HQ}[15m:1m])"
TIME=$((end - 60)) run "9b nested, run 1 (writes cache)" query "$QF" "$NESTED"
run "9c nested, run 2 (cached split)" query "$QF" "$NESTED"
run "9d nested, no-store, = 9c details" query "$QF" "$NESTED" "${NS[@]}"
run "10 hq + custom sgn, 2 infos" query "$QF" "$HQ + on() group_left sum(sgn(anno_test_a_bucket))" "${NS[@]}"
run "11 cache run 1 (details)" query_range "$QF" "$HQ"
run "12 cache run 2 (cache hit)" query_range "$QF" "$HQ"
run "13 querier HTTP API, no details" query "$QUERIER" "$HQ"
