#!/usr/bin/env bash
# Pushes classic histograms with buckets that are not monotonic to the microservices compose environment, through the
# distributor's Influx endpoint (enable_influx_push: true in docker-compose.jsonnet), so histogram_quantile returns
# "input to histogram_quantile needed to be fixed for monotonicity" info annotations.
#
# Two metrics (anno_test_a_bucket, anno_test_b_bucket), each with SERIES instances. Only instances with an even number
# are not monotonic: their le="0.1" bucket grows faster than their le="0.5" bucket. So for a range query, the expected
# number of fixed samples for one metric is (SERIES / 2) * (number of steps with data).
#
# First it backfills BACKFILL_MINUTES of samples (must be less than the 1h out-of-order window), then it pushes a new
# sample every INTERVAL seconds until stopped. Set FOLLOW=false to only backfill.
set -euo pipefail

DISTRIBUTOR=${DISTRIBUTOR:-http://localhost:8000}
SERIES=${SERIES:-32}
INTERVAL=${INTERVAL:-15}
BACKFILL_MINUTES=${BACKFILL_MINUTES:-50}
FOLLOW=${FOLLOW:-true}
URL="$DISTRIBUTOR/api/v1/push/influx/write?precision=ms"

# lines prints the Influx lines for one timestamp (in seconds). Counter values come from the timestamp, so that they
# always increase, also when the script is started again.
lines() {
  local ts=$1 k=$(($1 / INTERVAL)) metric i inst
  for metric in anno_test_a anno_test_b; do
    for ((i = 0; i < SERIES; i++)); do
      printf -v inst 'i-%02d' "$i"
      if ((i % 2 == 0)); then
        # Not monotonic: rate(le=0.1) > rate(le=0.5).
        printf '%s,instance=%s,le=0.1 bucket=%d %d000\n' "$metric" "$inst" $((3 * k)) "$ts"
        printf '%s,instance=%s,le=0.5 bucket=%d %d000\n' "$metric" "$inst" $((2 * k)) "$ts"
      else
        printf '%s,instance=%s,le=0.1 bucket=%d %d000\n' "$metric" "$inst" $((2 * k)) "$ts"
        printf '%s,instance=%s,le=0.5 bucket=%d %d000\n' "$metric" "$inst" $((3 * k)) "$ts"
      fi
      printf '%s,instance=%s,le=1 bucket=%d %d000\n' "$metric" "$inst" $((5 * k)) "$ts"
      printf '%s,instance=%s,le=+Inf bucket=%d %d000\n' "$metric" "$inst" $((5 * k)) "$ts"
    done
  done
}

push() {
  curl -sS --fail-with-body -X POST --data-binary @- "$URL"
}

now=$(date +%s)
now=$((now - now % INTERVAL))
start=$((now - BACKFILL_MINUTES * 60))

echo "Backfilling from $(date -d "@$start" -u +%FT%TZ) to $(date -d "@$now" -u +%FT%TZ), every ${INTERVAL}s, $SERIES series per metric"
batch=40
for ((t = start; t <= now; t += batch * INTERVAL)); do
  for ((u = t; u < t + batch * INTERVAL && u <= now; u += INTERVAL)); do
    lines "$u"
  done | push
done
echo "Backfill done."

if [[ $FOLLOW != true ]]; then
  exit 0
fi

echo "Pushing a sample every ${INTERVAL}s. Stop with Ctrl-C."
t=$now
while true; do
  t=$((t + INTERVAL))
  sleep $((t - $(date +%s) > 0 ? t - $(date +%s) : 0))
  lines "$t" | push
done
