#!/usr/bin/env bash
# Show SchemaBot's logs, or the seed task's.
#
#   deploy/aws/scripts/logs.sh                 # last 30 minutes
#   deploy/aws/scripts/logs.sh --since 2h      # a longer window
#   deploy/aws/scripts/logs.sh -f              # follow
#   deploy/aws/scripts/logs.sh seed            # the seed task's output
set -euo pipefail

STREAM="schemabot"
ARGS=(--since 30m)
while [ $# -gt 0 ]; do
    case "$1" in
        seed) STREAM="seed"; shift ;;
        --since) ARGS=(--since "${2:-30m}"); shift 2 ;;
        -f|--follow) ARGS+=(--follow); shift ;;
        -h|--help) sed -n '2,7p' "$0"; exit 0 ;;
        *) echo "Unknown argument: $1" >&2; exit 2 ;;
    esac
done

cd "$(dirname "$0")/.."
REGION=$(sed -n 's/^aws_region *= *"\(.*\)"$/\1/p' schemabot.auto.tfvars)
aws logs tail "$(terraform output -raw log_group)" --region "$REGION" \
    --log-stream-name-prefix "$STREAM" --format short "${ARGS[@]}"
