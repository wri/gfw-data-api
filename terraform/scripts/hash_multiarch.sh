#!/bin/bash
# Thin wrapper around hash_batch.sh that folds the target platforms into
# the hash, matching buildx_push_multiarch.sh, so changing the platforms
# alone still triggers a rebuild.
set -euo pipefail
exec "$(dirname "${BASH_SOURCE[0]}")/hash_batch.sh" "$1" "$2" "amd64,arm64"
