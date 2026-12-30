#!/bin/bash
#
# Hashes the files under DOCKER_PATH, minus those its .dockerignore excludes,
# plus EXTRA_HASH_INPUT (the target platforms, so changing them triggers a
# rebuild). Used as the container_registry module's hash_script, via
# hash_multiarch.sh.
#
# Usage: ./hash_batch.sh ROOT_DIR DOCKER_PATH [EXTRA_HASH_INPUT]

set -euo pipefail

ROOT_DIR=${1:-.}
DOCKER_PATH=${2:-.}
EXTRA_HASH_INPUT=${3:-}

SCAN_DIR="${ROOT_DIR%/}/${DOCKER_PATH}"

cd "$SCAN_DIR"

find_args=(. -type f -not -name "*.pyc")

if [ -f ".dockerignore" ]; then
  while IFS= read -r pattern || [ -n "$pattern" ]; do
    # Blank lines and comments, matching standard .dockerignore syntax.
    [ -z "$pattern" ] && continue
    case "$pattern" in
      \#*) continue ;;
    esac
    # Patterns are relative to the build context; match find's "./" prefix.
    pattern="${pattern#/}"
    find_args+=(-not -path "./${pattern}" -not -path "./${pattern}/*")
  done < ".dockerignore"
fi

# Sorted so the result is stable regardless of filesystem traversal order.
file_hashes="$(find "${find_args[@]}" -exec md5sum {} \; | sort)"

hash="$(printf '%s%s' "$file_hashes" "$EXTRA_HASH_INPUT" | md5sum | cut -d' ' -f1)"

printf '{ "hash": "%s" }\n' "$hash"
