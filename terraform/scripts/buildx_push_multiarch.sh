#!/bin/bash
#
# Builds and pushes one image for amd64 and arm64 under a single tag. ECS
# pulls the variant matching each instance.
set -euo pipefail
exec env BUILD_PLATFORMS="linux/amd64,linux/arm64" "$(dirname "${BASH_SOURCE[0]}")/buildx_push.sh" "$@"
