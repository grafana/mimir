#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Cross-compiles, for linux/amd64, the test binary of every package with tests and the driver,
# into .build/:
#
#   bin/<package>.test.zst  test binaries built with -race, the Antithesis SDK enabled and
#                           antithesis-go-toolexec coverage of Mimir and dskit, zstd-compressed
#   symbols/                the toolexec's symbol tables
#   manifest.tsv            every package: import path, directory, binary and top-level tests,
#                           minus the tests in skip.txt
#   driver                  the driver, uninstrumented
#   src.tar                 the source tree without vendor/, which the tests run in
#
# Builds natively with zig as the cross C compiler, so it needs go, zig and zstd on the PATH.
#
# Usage: scripts/build.sh [package...]   Packages default to every package with tests.
# Environment:
#   PARALLEL     Test binaries to build at once (default 4).
#   DRIVER_ONLY  Set to 1 to rebuild only the driver, manifest.tsv and src.tar.
set -euo pipefail

DIR=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "${DIR}/../.." && pwd)
BUILD="${DIR}/.build"
SDK_VERSION=v0.9.0
TAGS=netgo,stringlabels,enable_antithesis_sdk
PARALLEL=${PARALLEL:-4}
MODULE=github.com/grafana/mimir

for tool in go zig zstd; do
    command -v "${tool}" >/dev/null || { echo "${tool} is required" >&2; exit 1; }
done
mkdir -p "${BUILD}/bin" "${BUILD}/raw" "${BUILD}/tools" "${BUILD}/symbols"
cd "${ROOT}"

GOBIN="${BUILD}/tools" go install "github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@${SDK_VERSION}"

# For -ldflags=-w, Go passes -Wl,-S to the external linker, which zig takes as a full strip. Go
# already leaves out DWARF under -w, so drop the flag and keep the symbol table, which the
# instrumentation check needs.
cat >"${BUILD}/tools/cc" <<'EOF'
#!/bin/sh
for arg do
    shift
    [ "$arg" = "-Wl,-S" ] && continue
    set -- "$@" "$arg"
done
exec zig cc -target x86_64-linux-gnu.2.36 "$@"
EOF
chmod +x "${BUILD}/tools/cc"

export GOOS=linux GOARCH=amd64 CGO_ENABLED=1
export CC="${BUILD}/tools/cc"
# The toolexec keeps symbol tables in the build cache; a dedicated one keeps them, and the
# instrumented archives, apart from regular builds.
export GOCACHE="${BUILD}/gocache"
export ANTITHESIS_INSTRUMENT="${MODULE},github.com/grafana/dskit"
export ANTITHESIS_SYMBOLS_DIR="${BUILD}/symbols"
# antithesis-go-toolexec v0.9.0 type-checks only the files it instruments when it catalogs a
# package's assertions, and it never instruments .pb.go files, so cataloging fails on packages
# with both, such as pkg/blockbuilder/schedulerpb. Mimir's assertions are all Unreachable, which
# need no catalog.
export ANTITHESIS_SKIP_CATALOG=1

if [ "${DRIVER_ONLY:-0}" = 1 ]; then
    pkgs=()
elif [ $# -gt 0 ]; then
    pkgs=("$@")
else
    # shellcheck disable=SC2207
    pkgs=($(GOFLAGS="-mod=vendor -tags=${TAGS}" go list -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' ./... |
        grep -v -e "^${MODULE}/integration" -e "^${MODULE}/antithesis/"))
fi
echo "building ${#pkgs[@]} test binaries, ${PARALLEL} at a time"

build_one() {
    local pkg=$1 name
    name=$(echo "${pkg#"${MODULE}"/}" | tr / _)
    if ! go test -c -ldflags=-w -o "${BUILD}/raw/${name}.test" "${pkg}" >"${BUILD}/raw/${name}.log" 2>&1; then
        echo "FAILED ${pkg}: $(tail -5 "${BUILD}/raw/${name}.log")" >&2
        return 1
    fi
    # A package whose test files are all excluded by build tags produces no binary.
    if [ -f "${BUILD}/raw/${name}.test" ]; then
        zstd -q -12 -T2 --rm -f "${BUILD}/raw/${name}.test" -o "${BUILD}/bin/${name}.test.zst"
        echo "built ${pkg}"
    fi
    rm -f "${BUILD}/raw/${name}.log"
}
export -f build_one
export BUILD MODULE
if [ ${#pkgs[@]} -gt 0 ]; then
    printf '%s\n' "${pkgs[@]}" |
        GOFLAGS="-mod=vendor -race -tags=${TAGS} -toolexec=${BUILD}/tools/antithesis-go-toolexec" \
            xargs -P "${PARALLEL}" -I{} bash -c 'build_one "$@"' _ {}
fi

echo "building the driver"
GOFLAGS="-mod=vendor -tags=${TAGS}" go build -o "${BUILD}/driver" ./antithesis/unit-tests/driver

echo "writing manifest.tsv"
"${DIR}/scripts/manifest.sh" >"${BUILD}/manifest.tsv"

echo "writing src.tar"
# Of vendor/, tests read only Prometheus's sources, such as its API and PromQL test files.
{
    git ls-files -co --exclude-standard | grep -v -e '^vendor/' -e '^antithesis/unit-tests/.build/'
    git ls-files 'vendor/github.com/prometheus/prometheus/*'
} | while read -r f; do [ -f "${f}" ] && printf '%s\n' "${f}"; done >"${BUILD}/src.files"
COPYFILE_DISABLE=1 tar --no-xattrs --no-mac-metadata -cf "${BUILD}/src.tar" -T "${BUILD}/src.files"

echo "done: $(find "${BUILD}/bin" -name '*.test.zst' | wc -l | tr -d ' ') binaries, $(du -sh "${BUILD}/bin" | cut -f1) compressed"
