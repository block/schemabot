#!/usr/bin/env bash
# Keep the saved Go build cache to the entries the saving job used.
#
# Why this exists: the Build job in test.yaml is the only job that saves the Go
# cache, and it starts from the newest saved cache whenever go.sum changes, so
# every saved cache holds everything the one before it held. Go deletes an
# entry only once it has gone unused for five days, and a dependency bump
# rebuilds every package that imports the dependency, so with several bumps a
# day the cache grows by gigabytes in a week. Every job then spends longer
# restoring it.
#
# Usage, in the job that saves the cache:
#   go-build-cache.sh mark    right after the restore, before any go command
#   go-build-cache.sh prune   right before the save
#
# mark sets every entry's mtime to two hours ago, so the go command refreshes
# the mtime of each entry it uses (it skips entries used within the last
# hour). prune then deletes every entry that is still older than the marker.
# Two hours stays far inside the five-day window, so Go's own trim deletes
# nothing extra in between.

set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 mark|prune" >&2
  exit 2
fi

gocache="$(go env GOCACHE)"
marker="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/go-build-cache.marker"

# Cache entries live one level down, in the 256 two-hex-digit directories.
# An entry is a file, or a directory for a cached executable.
entries() {
  find "$gocache" -mindepth 2 -maxdepth 2 -path "$gocache/[0-9a-f][0-9a-f]/*" "$@"
}

case "$1" in
mark)
  if [[ ! -d "$gocache" ]]; then
    echo "No Go build cache was restored; nothing to mark."
    mkdir -p "$gocache"
  fi
  now="$(date +%s)"
  entries -exec touch -h -d "@$((now - 7200))" {} +
  touch -d "@$((now - 60))" "$marker"
  echo "Marked $(entries | wc -l | tr -d ' ') restored build cache entries as unused."
  ;;
prune)
  if [[ ! -f "$marker" ]]; then
    echo "::error::$marker is missing; run '$0 mark' right after restoring the cache"
    exit 1
  fi
  before="$(du -sm "$gocache" | cut -f1)"
  unused="$(entries ! -newer "$marker" | wc -l | tr -d ' ')"
  entries ! -newer "$marker" -exec rm -rf {} +
  after="$(du -sm "$gocache" | cut -f1)"
  echo "Deleted $unused build cache entries this job did not use: ${before} MB -> ${after} MB."
  echo "Module cache: $(du -sm "$(go env GOMODCACHE)" | cut -f1) MB."
  ;;
*)
  echo "usage: $0 mark|prune" >&2
  exit 2
  ;;
esac
