#!/bin/bash
# hash_batch.sh with the platforms buildx_push_multiarch.sh builds.
set -euo pipefail
exec "$(dirname "${BASH_SOURCE[0]}")/hash_batch.sh" "$1" "$2" "amd64,arm64"
