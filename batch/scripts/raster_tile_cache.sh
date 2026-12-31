#!/bin/bash

set -e

# requires arguments
# -d | --dataset
# -v | --version
# -I | --implementation
# --skip
# --target_bucket
# --zoom_level

# and positional arguments
# asset_prefix

ME=$(basename "$0")
. get_arguments.sh "$@"

ARG_ARRAY=("--dataset" "${DATASET}"
           "--version" "${VERSION}"
           "--implementation" "${IMPLEMENTATION}"
           "--target-bucket" "${TARGET_BUCKET}"
           "--zoom-level" "${ZOOM_LEVEL}"
           "--bit-depth" "${BIT_DEPTH}")

if [ -n "${SKIP}" ]; then
  ARG_ARRAY+=("--skip_empty_tiles")
fi

echo "Generate raster tile cache with GDAL2Tiles and upload to target S3 bucket"

# Log CPU, memory, disk and network use every MONITOR_INTERVAL_SECONDS (0
# disables), as "[monitor]" lines in the container log. See
# _monitor_resources.sh for what they mean.
. _monitor_helpers.sh
start_monitor

raster_tile_cache.py  "${ARG_ARRAY[@]}" "${POSITIONAL[@]}"
