#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Prints manifest.tsv for the test binaries in .build/bin. Each line is a package's import path,
# its directory, its binary, its top-level tests minus the ones skip.txt lists, and those skipped
# tests, both comma-separated. Test files are selected with the same GOOS, GOARCH, cgo, race and
# tags as the binaries, so a test excluded from a binary isn't listed.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "${DIR}/../.." && pwd)
BUILD="${DIR}/.build"
MODULE=github.com/grafana/mimir
TAGS=netgo,stringlabels,enable_antithesis_sdk
cd "${ROOT}"

# skip.txt: "<package> <test or *>", then an optional "# reason".
skips=$(sed -e 's/#.*//' -e '/^[[:space:]]*$/d' "${DIR}/skip.txt" | awk '{print $1" "$2}')

GOOS=linux GOARCH=amd64 CGO_ENABLED=1 GOFLAGS="-mod=vendor -race -tags=${TAGS}" \
    go list -f '{{.ImportPath}}{{"\t"}}{{.Dir}}{{"\t"}}{{range .TestGoFiles}}{{$.Dir}}/{{.}} {{end}}{{range .XTestGoFiles}}{{$.Dir}}/{{.}} {{end}}' ./... |
    while IFS=$'\t' read -r pkg dir files; do
        short=${pkg#"${MODULE}"/}
        binary="$(echo "${short}" | tr / _).test.zst"
        [ -f "${BUILD}/bin/${binary}" ] || continue
        if grep -qx "${short} \*" <<<"${skips}"; then
            continue
        fi
        # shellcheck disable=SC2086
        # Tests, and fuzz targets, whose seed corpus runs as a test.
        # shellcheck disable=SC2086
        all=$({ grep -hoE '^func (Test|Fuzz)([A-Z0-9_][A-Za-z0-9_]*)?\([A-Za-z_][A-Za-z0-9_]* \*testing\.[TF]\)' ${files} || true; } |
            sed -E 's/^func ((Test|Fuzz)[A-Za-z0-9_]*)\(.*/\1/' | sort -u)
        tests=$(while read -r t; do [ -z "${t}" ] || grep -qx "${short} ${t}" <<<"${skips}" || echo "${t}"; done <<<"${all}" | paste -sd, -)
        skipped=$(while read -r t; do { [ -n "${t}" ] && grep -qx "${short} ${t}" <<<"${skips}" && echo "${t}"; } || true; done <<<"${all}" | paste -sd, -)
        [ -n "${tests}" ] || continue
        printf '%s\t%s\t%s\t%s\t%s\n' "${pkg}" "${dir#"${ROOT}"/}" "${binary}" "${tests}" "${skipped}"
    done
