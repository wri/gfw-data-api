#!/bin/bash
#
# Builds a Docker image with buildx and pushes it to an ECR repository, with
# a registry build cache ("<repo>:buildcache-<platforms>") in the same repo.
# Used as the container_registry module's push_script, via a wrapper that
# sets BUILD_PLATFORMS (buildx_push_multiarch.sh).
#
# Usage: ./buildx_push.sh ROOT_DIR REPOSITORY_URL TAG DOCKER_PATH DOCKER_FILE
#
# BUILD_PLATFORMS: comma-separated platforms, e.g. "linux/amd64,linux/arm64"
# (default "linux/arm64").

set -euo pipefail

ROOT_DIR=${1:-.}
REPOSITORY_URL=$2
TAG=${3:-latest}
DOCKER_PATH="${4:-.}"
DOCKER_FILE="$DOCKER_PATH/${5:-Dockerfile}"
PLATFORMS="${BUILD_PLATFORMS:-linux/arm64}"
BUILDER_NAME="gfw-multiarch-builder"

pushd "$ROOT_DIR" > /dev/null

REGION="$(echo "$REPOSITORY_URL" | cut -d. -f4)"
# The general ECR URL - the REPOSITORY_URL with the repo-name removed.
ECR_URL="$(echo "$REPOSITORY_URL" | cut -d/ -f1)"

if ! docker buildx version > /dev/null 2>&1; then
  echo "ERROR: 'docker buildx' is not available. Install the buildx plugin" >&2
  echo "in the Terraform image (terraform/docker/Dockerfile)." >&2
  exit 1
fi

if ! command -v flock > /dev/null 2>&1; then
  echo "ERROR: 'flock' (util-linux) is not available; it serializes builder" >&2
  echo "creation across concurrent Terraform resources." >&2
  exit 1
fi

aws ecr get-login-password --region "$REGION" | docker login --username AWS \
          --password-stdin "${ECR_URL}"

# A persistent docker-container builder: the default "docker" driver can't
# push multi-platform images.
BUILDER_LOCK="/tmp/gfw-multiarch-builder.lock"
(
  flock -x 200
  if ! docker buildx inspect "$BUILDER_NAME" > /dev/null 2>&1; then
    docker buildx create --name "$BUILDER_NAME" --driver docker-container --use
  else
    docker buildx use "$BUILDER_NAME"
  fi
  docker buildx inspect --bootstrap
) 200>"$BUILDER_LOCK"

# Cache tag per platform set, e.g. "amd64-arm64" for "linux/amd64,linux/arm64".
CACHE_ARCH="$(echo "$PLATFORMS" | sed -e 's#linux/##g' -e 's#,#-#g' -e 's#/#-#g')"
CACHE_REF="${REPOSITORY_URL}:buildcache-${CACHE_ARCH}"

CACHE_FROM=(--cache-from "type=registry,ref=${CACHE_REF}")

# CI builds the arm64 half on an ARM runner first and leaves its build cache
# here. Reusing it saves emulating that build, which is much slower.
ARM_CACHE="arm_cache/$(basename "$DOCKER_FILE")"
if [ -f "$ARM_CACHE/index.json" ]; then
  echo "Using the arm64 build cache in $ARM_CACHE"
  CACHE_FROM+=(--cache-from "type=local,src=${ARM_CACHE}")
fi

docker buildx build \
  --platform "$PLATFORMS" \
  -t "$REPOSITORY_URL":"$TAG" \
  -f "$DOCKER_FILE" \
  "${CACHE_FROM[@]}" \
  --cache-to "type=registry,ref=${CACHE_REF},mode=max" \
  --push \
  .

popd > /dev/null
