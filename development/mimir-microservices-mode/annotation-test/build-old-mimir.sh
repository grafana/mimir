#!/usr/bin/env bash
# Builds Mimir from a git revision into development/mimir-microservices-mode/mimir-old, for the mixed-version test
# (querier_2_old_binary: true in docker-compose.jsonnet).
# The revision defaults to the merge base of HEAD and origin/main, which is Mimir without the branch's changes.
# It uses git archive, so it does not change the checkout, the branch or the index.
#
# Usage: build-old-mimir.sh [revision]
set -euo pipefail

REPO=${REPO:-$(git -C "$(dirname "$0")" rev-parse --show-toplevel)}
REV=${1:-$(git -C "$REPO" merge-base HEAD origin/main)}
OUT="$REPO/development/mimir-microservices-mode/mimir-old"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/mimir-old.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

echo "Building $(git -C "$REPO" log -1 --format='%h %s' "$REV") into $OUT"
git -C "$REPO" archive "$REV" | tar -x -C "$WORK"
(cd "$WORK" && CGO_ENABLED=0 GOOS=linux go build -mod=vendor -tags=netgo,stringlabels -o "$OUT" ./cmd/mimir)
echo "Done."
