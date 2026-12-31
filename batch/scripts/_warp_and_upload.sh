#!/bin/bash

set -e

# arguments:
# $0 - The name of this script
# $1 - local_src_file
# $2 - local_warped_file
# $3 - target_crs
# $4 - remote target file

# Tell unify_projection.sh if a command here was killed (likely OOM), since
# xargs doesn't pass on our exit code
note_if_killed() {
  if [[ $? -eq 137 && -n "${WARP_KILLED_FILE}" ]]; then
    touch "${WARP_KILLED_FILE}"
  fi
}
trap note_if_killed EXIT

if aws s3 ls "$4"; then
  echo "Remote target file $4 already exists, skipping..."
  exit 0
fi

# Bound the memory of each gdalwarp process. Without these, GDAL_CACHEMAX
# defaults to 5% of RAM *per process* and -wm to 64 MB, so memory use is
# neither small nor predictable when many warps run at once.
# Worst case per process is roughly WARP_CACHEMAX_MB + WARP_MEMORY_MB plus
# some fixed overhead. Both are plain integers in MB (GDAL 3.9 doesn't accept
# units or percentages here). unify_projection.sh exports them; the defaults
# here only apply if this script is run on its own.
warp_options=(
  "-co" "COMPRESS=DEFLATE" "-co" "TILED=yes"
  "--config" "GDAL_CACHEMAX" "${WARP_CACHEMAX_MB:-2048}"
  "-wm" "${WARP_MEMORY_MB:-1024}"
)

echo "Seeing if TIFF crosses the dateline"
crosses="$(_tiff_crosses_dateline.sh $1)"
if [ "${crosses}" = "true" ]; then
  echo "$1 crosses the dateline"
  warp_options+=("--config" "CENTER_LONG" "180")
else
  echo "$1 does not cross the dateline"
fi

# A killed attempt can leave a partial file, which gdalwarp would write into
rm -f "$2"

echo "Now warping $1 to $2"
gdalwarp "$1" "$2" -t_srs "$3" "${warp_options[@]}"
echo "Done warping $1 to $2"

echo "Now uploading $2 to $4"
aws s3 cp --no-progress "$2" "$4"
echo "Done uploading $2 to $4"

echo "Finally, deleting local files $1 and $2"
rm "$1" "$2"
echo "Done deleting local files $1 and $2"
