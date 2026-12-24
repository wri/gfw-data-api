#!/bin/bash

set -e

# required arguments
# --block_size
# -I | --implementation
# -r | --resample
# -s | --source
# -t | --target
#
# optional arguments
# -G | --export_to_gee
# -n | --no_data
# --predictor (auto, 2 or 3; none if omitted)
# --prefix (no longer used)

ME=$(basename "$0")
. get_arguments.sh "$@"

# An attempt that was killed for running out of memory leaves its files behind. If
# this is a retry on the same host, don't mistake its output for source tiles.
rm -rf "${WORK_DIR:?}"/*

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

# Predictor for the COG, by the names GDAL's COG driver has for them
case "${PREDICTOR}" in
  "") COG_PREDICTOR="NO" ;;
  auto) COG_PREDICTOR="YES" ;;
  2) COG_PREDICTOR="STANDARD" ;;
  3) COG_PREDICTOR="FLOATING_POINT" ;;
  *)
    echo "ERROR: --predictor must be auto, 2 or 3, not '${PREDICTOR}'"
    exit 1
    ;;
esac

# Stop tile_overviews.py, if running, and the GDAL processes it has started
TILE_OVERVIEWS_PID=""
stop_tile_overviews() {
  if [[ -n "${TILE_OVERVIEWS_PID}" ]]; then
    kill -- "-${TILE_OVERVIEWS_PID}" 2>/dev/null || kill "${TILE_OVERVIEWS_PID}" 2>/dev/null || true
    TILE_OVERVIEWS_PID=""
  fi
}

cleanup() {
  stop_tile_overviews
  stop_monitor
}
trap cleanup EXIT

set -x
NO_DATA_VALUE="${NO_DATA}"
if [ -n "$NO_DATA" ]; then
    NO_DATA="-a_nodata ${NO_DATA}"
fi

# download all GeoTiff files
if [[ "$SRC" == *.geojson ]]; then
  # Copy the files listed in the geojson file, which are in the same folder as it
  files=$(aws s3 cp "${SRC}" - | jq -r '.features[].properties.name | split("/") | last' | tr '\n' ' ')
  path=${SRC%/*}
  for f in $files; do
    if aws s3 ls "${path}/${f}"; then
      aws s3 cp --no-progress "${path}/${f}" .
    fi
  done
else
  # Copy all TIF files in the folder
  aws s3 cp --no-progress --recursive --exclude "*" --include "*.tif" "${SRC}" .
fi

# GDAL makes overviews in chunks of at least 2 x 2 blocks (plus a margin). If a
# chunk is over GDAL_OVR_CHUNK_MAX_SIZE, 10 MB by default, GDAL 3.9 instead goes
# through a temporary file and remakes every level from full resolution, which
# is several times slower and gives different pixels. With 2048 blocks even
# UInt16 is over, so allow for 8 bytes per pixel.
CHUNK_MAX_SIZE=$(( (2 * BLOCK_SIZE + 16) * (2 * BLOCK_SIZE + 16) * 8 ))

# create VRT of input files so we can use gdal_translate
gdalbuildvrt merged.vrt *.tif

# GDAL would only complain about this when making the COG, after all the other work
if [[ "${COG_PREDICTOR}" == "FLOATING_POINT" ]] && ! gdalinfo merged.vrt | grep -q "Type=Float"; then
  echo "ERROR: predictor 3 only works with floating point data. Use 2 or auto instead."
  exit 1
fi

if [[ "${TILE_OVERVIEWS}" -ne 0 ]]; then
  tile_overviews.py --vrt merged.vrt --out tiles_merged.tif --resample "${RESAMPLE}" --block_size "${BLOCK_SIZE}" --chunk_max_size "${CHUNK_MAX_SIZE}" --processes "${TILE_OVERVIEW_PROCESSES}" ${NO_DATA_VALUE:+--nodata="${NO_DATA_VALUE}"} &
  TILE_OVERVIEWS_PID=$!
fi

# merge all rasters into one huge raster using COG block size. This and any
# overviews gdaladdo makes below are intermediate files that the final
# gdal_translate re-encodes, so they use fast ZSTD level 1 compression.
gdal_translate -of GTiff -co TILED=YES -co BLOCKXSIZE="${BLOCK_SIZE}" -co BLOCKYSIZE="${BLOCK_SIZE}" -co COMPRESS=ZSTD -co ZSTD_LEVEL=1 -co BIGTIFF=IF_SAFER -co NUM_THREADS=ALL_CPUS --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_NUM_THREADS ALL_CPUS ${NO_DATA} merged.vrt merged.tif

SECONDS_BEFORE_WAIT=${SECONDS}
if [[ -n "${TILE_OVERVIEWS_PID}" ]] && wait "${TILE_OVERVIEWS_PID}"; then
  TILE_OVERVIEWS_PID=""
  echo "Waited $(( SECONDS - SECONDS_BEFORE_WAIT ))s after the merge for tile_overviews.py"
  # one file per level: .ovr, .ovr.ovr, ...
  for f in tiles_merged.tif.ovr*; do
    mv "${f}" "${f#tiles_}"
  done
else
  stop_tile_overviews
  echo "Generating overviews with gdaladdo"
  gdaladdo merged.tif -r "${RESAMPLE}" -ro --config GDAL_NUM_THREADS ALL_CPUS --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_OVR_CHUNK_MAX_SIZE "${CHUNK_MAX_SIZE}" --config COMPRESS_OVERVIEW ZSTD --config ZSTD_LEVEL_OVERVIEW 1
fi

# convert to COG using existing overviews, this adds some additional layout optimizations
gdal_translate merged.tif cog.tif -of COG -co COMPRESS=DEFLATE -co PREDICTOR="${COG_PREDICTOR}" -co BLOCKSIZE="${BLOCK_SIZE}" -co BIGTIFF=IF_SAFER -co NUM_THREADS=ALL_CPUS -co OVERVIEWS=FORCE_USE_EXISTING -co SPARSE_OK=TRUE --config GDAL_CACHEMAX "${CACHEMAX_MB}" --config GDAL_NUM_THREADS ALL_CPUS

# upload to data lake
aws s3 cp --no-progress cog.tif "${TARGET}"

if [ -n "$EXPORT_TO_GEE" ]; then
  export_to_gee.py --dataset "${DATASET}" --implementation "${IMPLEMENTATION}"
fi

set +x
