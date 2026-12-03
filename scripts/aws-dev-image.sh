#!/usr/bin/env bash
# Builds the SchemaBot image from this checkout and pushes it to an ECR
# repository in the AWS account your credentials point at, so `schemabot aws
# create --image` can run a change that is not released yet.
#
# Usage: scripts/aws-dev-image.sh [region]
#
# The region defaults to AWS_REGION, then to your AWS config. The repository
# is schemabot-dev unless SCHEMABOT_DEV_REPO names another; it stays after
# `schemabot aws destroy`. Prints the image to pass to --image.
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
region="${1:-${AWS_REGION:-$(aws configure get region || true)}}"
if [[ -z "$region" ]]; then
  echo "no AWS region: pass one, or set AWS_REGION" >&2
  exit 1
fi
repo="${SCHEMABOT_DEV_REPO:-schemabot-dev}"

account="$(aws sts get-caller-identity --query Account --output text)"
registry="${account}.dkr.ecr.${region}.amazonaws.com"
commit="$(git -C "$root" rev-parse --short HEAD)"
tag="$commit"
if ! git -C "$root" diff --quiet HEAD ||
  [[ -n "$(git -C "$root" ls-files --others --exclude-standard)" ]]; then
  # Uncommitted changes, new files included, get their own tag, so a rebuild
  # is never mistaken for the committed image.
  tag="${commit}-dirty-$(date +%s)"
fi
image="${registry}/${repo}:${tag}"

if ! aws ecr describe-repositories --region "$region" --repository-names "$repo" >/dev/null 2>&1; then
  echo "Creating ECR repository ${repo} in ${region}" >&2
  aws ecr create-repository --region "$region" --repository-name "$repo" \
    --image-scanning-configuration scanOnPush=true >/dev/null
fi
aws ecr get-login-password --region "$region" |
  docker login --username AWS --password-stdin "$registry" >/dev/null

# The image carries the multi-env deployment configs, which are gitignored.
# A checkout without them builds with the examples, as deploy.sh does.
for env_dir in "$root"/deploy/aws-multi-env/staging "$root"/deploy/aws-multi-env/production; do
  if [[ ! -f "$env_dir/config.yaml" && -f "$env_dir/config.yaml.example" ]]; then
    echo "Copying config.yaml.example to config.yaml in ${env_dir#"$root"/}" >&2
    cp "$env_dir/config.yaml.example" "$env_dir/config.yaml"
  fi
done

# The module runs SchemaBot on ARM64 by default.
docker buildx build \
  --platform "${SCHEMABOT_DEV_PLATFORM:-linux/arm64}" \
  --build-arg VERSION="dev-${tag}" \
  --build-arg COMMIT="$commit" \
  --build-arg BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -f "$root/deploy/Dockerfile" \
  -t "$image" \
  --push \
  "$root" >&2

echo "$image"
