#!/bin/bash

set -e

# requires arguments
# -s | --source
# -T | --target
#      --target_crs

ME=$(basename "$0")
. get_arguments.sh "$@"

echo "Reproject to a common CRS"

# Number of gdalwarp processes to run at once. Defaults to NUM_PROCESSES, which
# report_status.sh halves for each previous attempt that ran out of memory.
WARP_PROCESSES="${WARP_PROCESSES:-${NUM_PROCESSES:-48}}"

# Per-process memory bounds for gdalwarp, in MB. They are exported so that
# _warp_and_upload.sh (run by xargs) picks them up.
#   WARP_CACHEMAX_MB: GDAL block cache (GDAL_CACHEMAX)
#   WARP_MEMORY_MB:   warp working buffers (gdalwarp -wm)
export WARP_CACHEMAX_MB="${WARP_CACHEMAX_MB:-2048}"
export WARP_MEMORY_MB="${WARP_MEMORY_MB:-1024}"

# Print the memory budget these settings imply, and warn if it looks too big
# for the container. The budget excludes fixed per-process overhead.
budget_mb=$(( WARP_PROCESSES * (WARP_CACHEMAX_MB + WARP_MEMORY_MB) ))
limit_bytes=""
if [[ -r /sys/fs/cgroup/memory.max ]]; then
  limit_bytes=$(cat /sys/fs/cgroup/memory.max)                      # cgroup v2
elif [[ -r /sys/fs/cgroup/memory/memory.limit_in_bytes ]]; then
  limit_bytes=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes)    # cgroup v1
fi
echo "Warp memory budget: ${WARP_PROCESSES} processes x (${WARP_CACHEMAX_MB} MB cache + ${WARP_MEMORY_MB} MB warp) = ${budget_mb} MB"
if [[ "${limit_bytes}" =~ ^[0-9]+$ ]]; then
  limit_mb=$(( limit_bytes / 1024 / 1024 ))
  echo "Container memory limit: ${limit_mb} MB"
  # A "no limit" value is huge (about 2^63), so only warn for realistic limits.
  if (( limit_mb < 100000000 && budget_mb * 2 > limit_mb )); then
    echo "WARNING: warp memory budget is more than half of the container memory limit"
  fi
fi

# Log CPU, memory, disk and network use every MONITOR_INTERVAL_SECONDS (0
# disables), as "[monitor]" lines in the container log. See
# _monitor_resources.sh for what they mean.
. _monitor_helpers.sh
start_monitor

DOWNLOAD_START=${SECONDS}

src_count=0
CMD_ARGS=()

for s in "${SRC[@]}"; do
  source_dir="SRC_${src_count}"
  mkdir -p "$source_dir"

  echo "Now recursively downloading $s to $source_dir"
  if [[ $s == gs://* ]]; then
    gsutil -m cp -r "$s" "$source_dir"
  elif [[ $s == s3://* ]]; then
    aws s3 cp --recursive --no-progress "$s" "$source_dir"
  fi
  echo "Done downloading $s to $source_dir"

  reprojected_dir="REPROJECTED_${src_count}"
  mkdir -p "$reprojected_dir"

  cd "${source_dir}"
  for d in $(find . -type d | sed 's/.\///'); do
    mkdir -p "../${reprojected_dir}/${d}"
  done

  for f in $(find . -iname "*.tif"| sed 's/.\///'); do
    local_src_file="${source_dir}/${f}"
    local_warped_file="${reprojected_dir}/${f}"
    remote_target_file="${TARGET}/SRC_${src_count}/${f}"

    CMD_ARGS+=("${local_src_file}" "${local_warped_file}" "${TARGET_CRS}" "${remote_target_file}")
  done
  cd ..

  src_count=$(($src_count+1))
done

echo "Download phase took $(( SECONDS - DOWNLOAD_START )) s; warping $(( ${#CMD_ARGS[@]} / 4 )) files with ${WARP_PROCESSES} processes"
WARP_START=${SECONDS}

# xargs reports any failed worker as 123, hiding the 137 that makes Batch retry
# after running out of memory. So workers create this file if they exit with 137.
# Remove it first: a retry on the same machine reuses this folder.
export WARP_KILLED_FILE="${PWD}/warp_killed"
rm -f "${WARP_KILLED_FILE}"

warp_status=0
echo "${CMD_ARGS[@]}" | xargs -n 4 -P "${WARP_PROCESSES}" _warp_and_upload.sh || warp_status=$?

echo "Warp and upload phase took $(( SECONDS - WARP_START )) s"

# xargs exits with 125 if a worker script was itself killed
if [[ -e "${WARP_KILLED_FILE}" || ${warp_status} -eq 125 ]]; then
  echo "A warp worker was killed (likely OOM)! Exiting with 137"
  exit 137
fi
exit "${warp_status}"
