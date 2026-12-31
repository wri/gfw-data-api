#!/bin/bash

set -e

# requires arguments
# -d | --dataset
# -v | --version
# -s | --source
# -r | --resampling_method
# --zoom_level
# -T | --target

ME=$(basename "$0")
. get_arguments.sh "$@"

echo "Reproject to WM and resample"

# Log CPU, memory, disk and network use every MONITOR_INTERVAL_SECONDS (0
# disables), as "[monitor]" lines in the container log. See
# _monitor_resources.sh for what they mean.
. _monitor_helpers.sh
start_monitor

# Build an array of arguments to pass to resample.py
ARG_ARRAY=("--dataset" "${DATASET}" "--version" "${VERSION}")

ARG_ARRAY+=("--source-uri" "${SRC}")

ARG_ARRAY+=("--resampling-method" "${RESAMPLE}")

ARG_ARRAY+=("--target-zoom" "${ZOOM_LEVEL}")

ARG_ARRAY+=("--target-prefix" "${TARGET}")

# Run resample.py with the array of arguments
resample.py "${ARG_ARRAY[@]}"
