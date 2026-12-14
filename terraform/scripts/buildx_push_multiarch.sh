#!/bin/bash
#
# Builds and pushes one image for both amd64 and arm64 under a single tag
# (a multi-arch manifest). ECS pulls the variant matching each instance, so
# the same job definition runs on x86 and Graviton compute environments.
set -euo pipefail
exec env BUILD_PLATFORMS="linux/amd64,linux/arm64" "$(dirname "${BASH_SOURCE[0]}")/buildx_push.sh" "$@"
