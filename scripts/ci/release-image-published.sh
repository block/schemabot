#!/usr/bin/env bash
# release-image-published.sh — say whether a release's images are already
# published, so a release image is published once and never replaced.
#
# Deploys verify a release by its version tag and then promote that tag, so a
# rerun that pushed a new build under it would run bytes nobody verified under
# a verified version. This reads every version tag in TAGS (v1.2.3, or
# 1.2.3-rc.1 for a prerelease; the newline-separated tags a metadata step
# outputs) and writes published=true or published=false to GITHUB_OUTPUT:
#
#   none published               published=false: publish as usual
#   all published from GITHUB_SHA published=true: skip the push, keep them
#   anything else                exit 1, nothing pushed
#
# "Anything else" is a tag published from another commit, only some version
# tags published, no version tag at all, or any registry answer other than
# "not found" for that exact tag. The commit-SHA, <major>.<minor> and latest
# tags are not versions and stay mutable.
set -euo pipefail

: "${TAGS:?TAGS must list the tags the build pushes}"
: "${GITHUB_SHA:?}"
: "${GITHUB_OUTPUT:?}"

err=$(mktemp)
trap 'rm -f "$err"' EXIT

published=0
unpublished=0
while IFS= read -r ref; do
  [[ "${ref##*:}" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || continue
  if ! revision=$(docker buildx imagetools inspect "$ref" \
      --format '{{ index (index .Image "linux/amd64").Config.Labels "org.opencontainers.image.revision" }}' 2>"$err"); then
    if [ "$(cat "$err")" = "ERROR: $ref: not found" ]; then
      echo "$ref is not published yet"
      unpublished=$((unpublished + 1))
      continue
    fi
    echo "::error::Cannot tell whether $ref is already published, so nothing is pushed: $(tr '\n' ' ' <"$err")"
    exit 1
  fi
  if [ "$revision" != "$GITHUB_SHA" ]; then
    echo "::error::$ref is already published from commit ${revision:-<no revision label>}, not $GITHUB_SHA. A release image is never replaced: cut a new tag."
    exit 1
  fi
  echo "$ref is already published from $GITHUB_SHA"
  published=$((published + 1))
done <<<"$TAGS"

flat=${TAGS//$'\n'/ }
if [ $((published + unpublished)) -eq 0 ]; then
  echo "::error::This tag push would publish no version tag, so there is no release image to check: $flat"
  exit 1
fi
if [ "$published" -gt 0 ] && [ "$unpublished" -gt 0 ]; then
  echo "::error::Only some of this release's version tags are published, and pushing the rest would replace the published ones: $flat"
  exit 1
fi
if [ "$published" -gt 0 ]; then
  echo "::notice::This release's version tags are already published from $GITHUB_SHA; skipping the push so the published image stays in place"
  echo "published=true" >>"$GITHUB_OUTPUT"
else
  echo "published=false" >>"$GITHUB_OUTPUT"
fi
