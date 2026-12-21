#!/usr/bin/env bash
# Print the Go packages one Unit Tests shard runs, one per line.
#
# tern-webhook takes the packages whose tests run longest, and per-package
# takes every other package. per-package is the exact inverse of the dedicated
# selector, so every package lands in exactly one shard: widening or narrowing
# the selector moves packages between the two shards, and can never run one
# twice or drop one from both. A new shard needs an entry here and a matrix
# leg in .github/workflows/test.yaml, added together.
#
# Usage: unit-shard-packages.sh <tern-webhook|per-package>
set -euo pipefail

shard=${1:?usage: unit-shard-packages.sh <tern-webhook|per-package>}

# The packages are $-anchored, so subpackages of pkg/tern and pkg/webhook other
# than pkg/webhook/templates stay in per-package.
dedicated='^github\.com/block/schemabot/pkg/(tern|webhook|webhook/templates)$'

case "$shard" in
  tern-webhook) match=-E ;;
  per-package) match=-vE ;;
  *)
    echo "::error::unit shard '$shard' has no selector; add it here and to the matrix in .github/workflows/test.yaml" >&2
    exit 1
    ;;
esac

all=$(go list ./...)
set +e
pkgs=$(printf '%s\n' "$all" | grep "$match" "$dedicated")
status=$?
set -e
# grep exits 1 when nothing matches and 2 when the selector is unusable.
if [ "$status" -gt 1 ]; then
  echo "::error::unit shard '$shard' selector $dedicated is unusable (grep exited $status)" >&2
  exit 1
fi
# An empty list would hand go test no packages, and it would test the working
# directory instead, reporting success for work never run.
if [ -z "$pkgs" ]; then
  echo "::error::unit shard '$shard' selected no packages" >&2
  exit 1
fi
printf '%s\n' "$pkgs"
