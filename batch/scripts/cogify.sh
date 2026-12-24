#!/bin/bash

set -e

# required arguments
# --block_size
# -I | --implementation
# --prefix
# -r | --resample
# -s | --source
# -t | --target
#
# optional arguments
# -G | --export_to_gee
# -n | --no_data

ME=$(basename "$0")
. get_arguments.sh "$@"

# GDAL's block cache, in MB. It should hold a few rows of blocks across the whole
# mosaic (a row of 2048 blocks of a 10/40000 UInt16 mosaic is 6 GB); more than
# that doesn't make GDAL faster, and leaves less memory for everything else.
CACHEMAX_MB="${COGIFY_CACHEMAX_MB:-16384}"

# Build overviews tile by tile in parallel, while the tiles are being merged,
# rather than from the merged raster (0 disables). See tile_overviews.py.
TILE_OVERVIEWS="${COGIFY_TILE_OVERVIEWS:-1}"
# Number of tiles to process at a time; 0 picks one from the CPUs and memory.
TILE_OVERVIEW_PROCESSES="${COGIFY_TILE_OVERVIEW_PROCESSES:-0}"

# Log CPU, memory, disk and network use every MONITOR_INTERVAL_SECONDS (0
# disables), as "[monitor]" lines in the container log. See
# _monitor_resources.sh for what they mean.
. _monitor_helpers.sh
start_monitor

# Stop tile_overviews.py, if running, and the GDAL processes it has started
TILE_OVERVIEWS_PID=""
stop_tile_overviews() {
  if [[ -n "${TILE_OVERVIEWS_PID}" ]]; then
    kill -- "-${TILE_OVERVIEWS_PID}" 2>/dev/null || kill "${TILE_OVERVIEWS_PID}" 2>/dev/null || true
    TILE_OVERVIEWS_PID=""
  fi
}

# The merged raster and its overviews are kept in ${PREFIX} until the job is
# done, so that a retry can skip making them. They're uploaded in the background,
# one after the other. A failure here isn't fatal: at worst, a retry has more to do.
UPLOAD_PID=""
wait_for_uploads() {
  if [[ -n "${UPLOAD_PID}" ]]; then
    wait "${UPLOAD_PID}" || echo "WARNING: could not upload all intermediate files"
    UPLOAD_PID=""
  fi
}

cleanup() {
  stop_tile_overviews
  # if the job failed, let these finish for the retry
  wait_for_uploads
  stop_monitor
}
trap cleanup EXIT

# Whether a file with exactly this name is in ${PREFIX} ("aws s3 ls" also lists
# names that merely start with it)
is_uploaded() {
  aws s3 ls "${PREFIX}/$1" | awk '{print $NF}' | grep -qxF "$1"
}

# Names of the merged raster's overview files that are in ${PREFIX}
list_uploaded_overviews() {
  aws s3 ls "${PREFIX}/${IMPLEMENTATION}_merged.tif.ovr" | awk '{print $NF}' || true
}

upload_merged() {
  aws s3 cp --no-progress "${IMPLEMENTATION}_merged.tif" "${PREFIX}/${IMPLEMENTATION}_merged.tif"
}

# The overviews are one file (.ovr) if made by gdaladdo, or several (.ovr,
# .ovr.ovr, ...) if made by tile_overviews.py. .ovr goes last, so if that one
# has been uploaded then they all have.
upload_overviews() {
  local f
  # remove any left by an attempt that failed while uploading them
  for f in $(list_uploaded_overviews); do
    aws s3 rm "${PREFIX}/${f}" || return 1
  done
  for f in $(ls -r "${IMPLEMENTATION}"_merged.tif.ovr*); do
    aws s3 cp --no-progress "${f}" "${PREFIX}/${f}" || return 1
  done
}

set -x
NO_DATA_VALUE="${NO_DATA}"
if [ -n "$NO_DATA" ]; then
    NO_DATA="-a_nodata ${NO_DATA}"
fi

# download all GeoTiff files

# If ${SRC} is a *.geojson file, then copy the files specified in the geojson file.
if ! is_uploaded "${IMPLEMENTATION}_merged.tif"; then
    if [[ "$SRC" == *.geojson ]]; then
	files=$(aws s3 cp ${SRC} - | jq -r '.features[].properties.name | split("/") | last' | tr '\n' ' ')
	# Get the path to the folder by removing the last component (e.g. '/tiles.geojson').
	path=${SRC%/*}
	for f in $files; do
	    if aws s3 ls  $path/$f; then
		aws s3 cp --no-progress $path/$f .
	    fi
	done
    else
	# Else copy all TIF files in the specified folder.
	aws s3 cp --no-progress --recursive --exclude "*" --include "*.tif" "${SRC}" .
    fi
fi

if [[ ${BLOCK_SIZE} -ge 2048 && "${TILE_OVERVIEWS}" -eq 0 ]]; then
  # For blocksize 2048 and greater, generate overviews internally.
  # create VRT of input files so we can use gdal_translate
  gdalbuildvrt "${IMPLEMENTATION}_merged.vrt" *.tif

  gdal_translate -of COG -co COMPRESS=DEFLATE -co PREDICTOR=2 -co BLOCKSIZE="${BLOCK_SIZE}" -co BIGTIFF=IF_SAFER -co NUM_THREADS=ALL_CPUS -co OVERVIEWS=AUTO -co OVERVIEW_RESAMPLING="${RESAMPLE}" --config COMPRESS_OVERVIEW DEFLATE -co SPARSE_OK=TRUE --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_NUM_THREADS ALL_CPUS ${NO_DATA} "${IMPLEMENTATION}_merged.vrt" "${IMPLEMENTATION}.tif"
else
  # GDAL makes overviews in chunks of at least 2 x 2 blocks (plus a margin). If a
  # chunk is over GDAL_OVR_CHUNK_MAX_SIZE, 10 MB by default, GDAL 3.9 instead goes
  # through a temporary file and remakes every level from full resolution, which
  # is several times slower and gives different pixels. With 2048 blocks even
  # UInt16 is over, so allow for 8 bytes per pixel.
  CHUNK_MAX_SIZE=$(( (2 * BLOCK_SIZE + 16) * (2 * BLOCK_SIZE + 16) * 8 ))

  if [[ ${BLOCK_SIZE} -ge 2048 ]]; then
    # as when overviews are generated internally, above
    MIN_SIZE="${BLOCK_SIZE}"
    COG_PREDICTOR="-co PREDICTOR=2"
  else
    MIN_SIZE=256
    COG_PREDICTOR=""
  fi

  MERGED_WAS_UPLOADED=""
  if is_uploaded "${IMPLEMENTATION}_merged.tif"; then
    MERGED_WAS_UPLOADED=1
    aws s3 cp --no-progress "${PREFIX}/${IMPLEMENTATION}_merged.tif" "${IMPLEMENTATION}_merged.tif"
  else
    # create VRT of input files so we can use gdal_translate
    gdalbuildvrt "${IMPLEMENTATION}_merged.vrt" *.tif

    if [[ "${TILE_OVERVIEWS}" -ne 0 ]]; then
      tile_overviews.py --vrt "${IMPLEMENTATION}_merged.vrt" --out "${IMPLEMENTATION}_merged_tiles.tif" --resample "${RESAMPLE}" --block_size "${BLOCK_SIZE}" --min_size "${MIN_SIZE}" --chunk_max_size "${CHUNK_MAX_SIZE}" --processes "${TILE_OVERVIEW_PROCESSES}" ${NO_DATA_VALUE:+--nodata="${NO_DATA_VALUE}"} &
      TILE_OVERVIEWS_PID=$!
    fi

    # merge all rasters into one huge raster using COG block size. This and any
    # overviews gdaladdo makes below are intermediate files that the final
    # gdal_translate re-encodes, so they use fast ZSTD level 1 compression.
    gdal_translate -of GTiff -co TILED=YES -co BLOCKXSIZE="${BLOCK_SIZE}" -co BLOCKYSIZE="${BLOCK_SIZE}" -co COMPRESS=ZSTD -co ZSTD_LEVEL=1 -co BIGTIFF=IF_SAFER -co NUM_THREADS=ALL_CPUS --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_NUM_THREADS ALL_CPUS ${NO_DATA} "${IMPLEMENTATION}_merged.vrt" "${IMPLEMENTATION}_merged.tif"
  fi

  if [[ -n "${MERGED_WAS_UPLOADED}" ]] && is_uploaded "${IMPLEMENTATION}_merged.tif.ovr"; then
    for f in $(list_uploaded_overviews); do
      aws s3 cp --no-progress "${PREFIX}/${f}" "${f}"
    done
  else
    SECONDS_BEFORE_WAIT=${SECONDS}
    if [[ -n "${TILE_OVERVIEWS_PID}" ]] && wait "${TILE_OVERVIEWS_PID}"; then
      TILE_OVERVIEWS_PID=""
      echo "Waited $(( SECONDS - SECONDS_BEFORE_WAIT ))s after the merge for tile_overviews.py"
      for f in "${IMPLEMENTATION}"_merged_tiles.tif.ovr*; do
        mv "${f}" "${f/_merged_tiles.tif/_merged.tif}"
      done
      # The merged raster goes last: a retry that finds it doesn't download the
      # tiles, so could then only make the overviews the slow way.
      { upload_overviews && upload_merged; } &
      UPLOAD_PID=$!
    else
      # generate overviews externally
      stop_tile_overviews
      echo "Generating overviews with gdaladdo"
      if [[ -z "${MERGED_WAS_UPLOADED}" ]]; then
        upload_merged &
        UPLOAD_PID=$!
      fi
      gdaladdo "${IMPLEMENTATION}_merged.tif" -r "${RESAMPLE}" -ro -minsize "${MIN_SIZE}" --config GDAL_NUM_THREADS ALL_CPUS --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_OVR_CHUNK_MAX_SIZE "${CHUNK_MAX_SIZE}" --config COMPRESS_OVERVIEW ZSTD --config ZSTD_LEVEL_OVERVIEW 1
      wait_for_uploads
      upload_overviews &
      UPLOAD_PID=$!
    fi
  fi

  # convert to COG using existing overviews, this adds some additional layout optimizations
  gdal_translate "${IMPLEMENTATION}_merged.tif" "${IMPLEMENTATION}.tif" -of COG -co COMPRESS=DEFLATE ${COG_PREDICTOR} -co BLOCKSIZE="${BLOCK_SIZE}" -co BIGTIFF=IF_SAFER -co NUM_THREADS=ALL_CPUS -co OVERVIEWS=FORCE_USE_EXISTING -co SPARSE_OK=TRUE --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_NUM_THREADS ALL_CPUS
fi

# upload to data lake
aws s3 cp --no-progress "${IMPLEMENTATION}.tif" "${TARGET}"

# delete intermediate files
wait_for_uploads
for f in $(list_uploaded_overviews); do
  aws s3 rm "${PREFIX}/${f}"
done
aws s3 rm "${PREFIX}/${IMPLEMENTATION}_merged.tif"

if [ -n "$EXPORT_TO_GEE" ]; then
  export_to_gee.py --dataset "${DATASET}" --implementation "${IMPLEMENTATION}"
fi

set +x
