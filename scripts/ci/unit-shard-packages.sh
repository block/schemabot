#!/usr/bin/env bash
# Print the Go packages one Unit Tests shard runs, one per line.
#
# tern and webhook take the packages whose tests run longest, and
# other-packages takes every other package. other-packages is the exact
# inverse of the dedicated selectors, so every package lands in exactly one
# shard: widening or narrowing a selector moves packages between shards, and
# can never run one twice or drop one from every shard. A new shard needs an
# entry here and a matrix leg in .github/workflows/test.yaml, added together.
#
# Usage: unit-shard-packages.sh <tern|webhook|other-packages>
set -euo pipefail

shard=${1:?usage: unit-shard-packages.sh <tern|webhook|other-packages>}

# The selectors are $-anchored, so subpackages of pkg/tern and pkg/webhook
# other than pkg/webhook/templates stay in other-packages.
tern='^github\.com/block/schemabot/pkg/tern$'
webhook='^github\.com/block/schemabot/pkg/webhook(/templates)?$'

case "$shard" in
  tern) match=-E selector=$tern ;;
  webhook) match=-E selector=$webhook ;;
  other-packages) match=-vE selector="$tern|$webhook" ;;
  *)
    echo "::error::unit shard '$shard' has no selector; add it here and to the matrix in .github/workflows/test.yaml" >&2
    exit 1
    ;;
esac

all=$(go list ./...)
set +e
pkgs=$(printf '%s\n' "$all" | grep "$match" "$selector")
status=$?
set -e
# grep exits 1 when nothing matches and 2 when the selector is unusable.
if [ "$status" -gt 1 ]; then
  echo "::error::unit shard '$shard' selector $selector is unusable (grep exited $status)" >&2
  exit 1
fi
# An empty list would hand go test no packages, and it would test the working
# directory instead, reporting success for work never run.
if [ -z "$pkgs" ]; then
  echo "::error::unit shard '$shard' selected no packages" >&2
  exit 1
fi
printf '%s\n' "$pkgs"
