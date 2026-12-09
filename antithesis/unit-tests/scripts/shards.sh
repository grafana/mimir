#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Splits .build/manifest.tsv into shards, following shards.txt, and prints each shard's package
# count, test count and compressed size. A shard's image must fit in the Antithesis machine's
# RAM-backed filesystem alongside the tests it runs, so keep each one to about 2 GB.
#
# Usage: scripts/shards.sh            Prints the summary.
#        scripts/shards.sh <shard>    Prints the shard's manifest lines.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
BUILD="${DIR}/.build"

# shards.txt: "<shard> <package prefix>". A package belongs to the first line whose prefix
# matches it; "*" matches every package.
assign() {
    awk -F'\t' -v module="github.com/grafana/mimir/" '
        NR == FNR {
            if ($0 ~ /^[[:space:]]*(#|$)/) next
            split($0, f, /[[:space:]]+/)
            n++; shard[n] = f[1]; prefix[n] = f[2]
            next
        }
        {
            short = $1; sub("^" module, "", short)
            for (i = 1; i <= n; i++) {
                if (prefix[i] == "*" || short == prefix[i] || index(short, prefix[i] "/") == 1) {
                    print shard[i] "\t" $0
                    break
                }
            }
        }
    ' "${DIR}/shards.txt" "${BUILD}/manifest.tsv"
}

if [ $# -gt 0 ]; then
    assign | awk -F'\t' -v s="$1" '$1 == s' | cut -f2-
    exit 0
fi

assign | while IFS=$'\t' read -r shard _ _ binary tests; do
    size=$(stat -f %z "${BUILD}/bin/${binary}" 2>/dev/null || stat -c %s "${BUILD}/bin/${binary}")
    count=0
    [ -n "${tests}" ] && count=$(tr ',' '\n' <<<"${tests}" | wc -l)
    printf '%s\t%s\t%s\n' "${shard}" "${size}" "${count}"
done | awk -F'\t' '
    { pkgs[$1]++; bytes[$1] += $2; tests[$1] += $3 }
    END { for (s in pkgs) printf "%-12s %4d packages %6d tests %7.0f MB\n", s, pkgs[s], tests[s], bytes[s] / 1e6 }
' | sort
