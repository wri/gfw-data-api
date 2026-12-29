#!/bin/bash

set -e

# requires arguments
# -d | --dataset
# -v | --version
# -j | --json

# optional arguments
# --subset
# --overwrite

ME=$(basename "$0")
. get_arguments.sh "$@"

# in get_arguments.sh we call pushd to jump into the batchID subfolder
# pixETL expects /tmp as workdir and will make attempt to create subfolder itself
popd

echo "Build Raster Tile Set and upload to S3"

# Log CPU, memory, disk and network use every MONITOR_INTERVAL_SECONDS (0
# disables), as "[monitor]" lines in the container log. See
# _monitor_resources.sh for what they mean.
. _monitor_helpers.sh
start_monitor

# Build an array of arguments to pass to pixetl
ARG_ARRAY=("--dataset" "${DATASET}" "--version" "${VERSION}")

if [ -n "${OVERWRITE}" ]; then
  ARG_ARRAY+=("--overwrite")
fi

if [ -n "${SUBSET}" ]; then
  ARG_ARRAY+=("--subset")
  ARG_ARRAY+=("${SUBSET}")
fi

ARG_ARRAY+=("${JSON}")

# Run pixetl with the array of arguments
pixetl "${ARG_ARRAY[@]}"
