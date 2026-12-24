#!/bin/bash

# Checks that the universal Batch image works on the architecture it was built
# for: that the tools and Python packages the jobs use can run. Used in CI:
#   docker run --rm --entrypoint smoke_test.sh IMAGE

set -euo pipefail

. "${VENV_DIR}"/bin/activate

uname -m

# Programs called by the scripts
gdal_translate --version
gdaladdo --version
ogr2ogr --version
psql --version
jq --version
aws --version
gsutil version
tippecanoe --version
tileputty --help > /dev/null
csvclean --help > /dev/null

# Packages with compiled parts, and those only used by some jobs
python -c "
import asyncpg, boto3, ee, numpy, pandas, psycopg2, rasterio, shapely, sqlalchemy
from osgeo import gdal
print('GDAL', gdal.__version__, '| rasterio', rasterio.__version__)
"

# Make a COG with overviews from two tiles, the way cogify.sh does
cd "$(mktemp -d)"
gdal_create -q -of GTiff -ot UInt16 -outsize 1024 1024 -burn 1 -a_srs EPSG:4326 -a_ullr 0 10 10 0 west.tif
gdal_create -q -of GTiff -ot UInt16 -outsize 1024 1024 -burn 2 -a_srs EPSG:4326 -a_ullr 10 10 20 0 east.tif
gdalbuildvrt -q merged.vrt west.tif east.tif
tile_overviews.py --vrt merged.vrt --out merged.tif --resample mode --block_size 512
gdal_translate -q -co TILED=YES merged.vrt merged.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co OVERVIEWS=FORCE_USE_EXISTING merged.tif cog.tif
gdalinfo cog.tif | grep "Overviews: 1024x512"

echo "OK"
