#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-only
#
# Prints the Docker images of the most recent weekly releases as a comma-separated list, newest
# release first. The downgrade integration tests roll back to these images, in addition to the
# stable release listed in integration.DefaultDowngradeVersionImages.
#
# Weekly release images are tagged r<release>-<commit>, and a release gets a new image for each
# commit pushed to its branch. For each release, the most recently pushed image is used.
#
# The list is empty when the target branch is neither main nor a weekly release branch, because
# the weekly releases can be newer than such a branch. For a weekly release branch, only older
# releases are listed.
#
# The script fails when it can't find the requested number of releases: a registry lookup that
# stops working must not turn the downgrade tests off without anyone noticing.

set -o errexit
set -o nounset
set -o pipefail

REPOSITORY="grafana/mimir"
TARGET_BRANCH=""
COUNT=2

while [[ $# -gt 0 ]]; do
  case "$1" in
    --target-branch)
      TARGET_BRANCH="$2"
      shift 2
      ;;
    --count)
      COUNT="$2"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

if [[ -z "$TARGET_BRANCH" ]]; then
  echo "No --target-branch provided." >&2
  exit 1
fi

# Releases at or above this number are ignored. Zero means no limit.
BELOW_RELEASE=0
if [[ "$TARGET_BRANCH" =~ ^r([0-9]+)$ ]]; then
  BELOW_RELEASE="${BASH_REMATCH[1]}"
elif [[ "$TARGET_BRANCH" != "main" ]]; then
  echo "Target branch '$TARGET_BRANCH' is neither main nor a weekly release branch: not listing weekly release images." >&2
  echo ""
  exit 0
fi

# The first page holds the 100 most recently pushed tags, which spans several months of releases.
TAGS_URL="https://hub.docker.com/v2/repositories/${REPOSITORY}/tags?page_size=100&ordering=last_updated"
if ! TAGS=$(curl --fail --silent --show-error --location --max-time 30 --retry 5 --retry-all-errors "$TAGS_URL"); then
  echo "Failed to list the tags of ${REPOSITORY}." >&2
  exit 1
fi

IMAGES=$(jq --raw-output \
  --arg repository "$REPOSITORY" \
  --argjson below "$BELOW_RELEASE" \
  --argjson count "$COUNT" '
    [
      .results[]
      | select(.tag_status == "active")
      | (.name | capture("^r(?<release>[0-9]+)-[0-9a-f]+$")) as $tag
      | {name, last_updated, release: ($tag.release | tonumber)}
      | select($below == 0 or .release < $below)
    ]
    | group_by(.release)
    | map(max_by(.last_updated))
    | sort_by(-.release)
    | .[:$count]
    | map($repository + ":" + .name)
    | join(",")
  ' <<<"$TAGS")

FOUND=0
if [[ -n "$IMAGES" ]]; then
  FOUND=$(tr ',' '\n' <<<"$IMAGES" | grep -c .)
fi
if [[ "$FOUND" -ne "$COUNT" ]]; then
  echo "Expected the images of $COUNT weekly releases of ${REPOSITORY} for target branch '$TARGET_BRANCH', found $FOUND: '$IMAGES'." >&2
  exit 1
fi

echo "$IMAGES"
