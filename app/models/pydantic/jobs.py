from typing import Any, Dict, List, Optional

from pydantic import validator

from ...settings.globals import (
    AURORA_JOB_QUEUE,
    DATA_LAKE_JOB_QUEUE,
    DEFAULT_JOB_DURATION,
    GDAL_PYTHON_JOB_DEFINITION,
    MAX_CORES,
    MAX_MEM,
    ON_DEMAND_COMPUTE_JOB_QUEUE,
    PIXETL_CORES,
    PIXETL_JOB_DEFINITION,
    PIXETL_JOB_MEMORY,
    PIXETL_JOB_QUEUE,
    PIXETL_JOB_VCPUS,
    PIXETL_MAX_MEM,
    POSTGRESQL_CLIENT_JOB_DEFINITION,
    TILE_CACHE_JOB_DEFINITION,
    TILE_CACHE_JOB_QUEUE,
)
from .base import StrictBaseModel


class Job(StrictBaseModel):
    dataset: str  # used for tagging resources
    job_name: str
    job_queue: str
    job_definition: str
    command: List[str]
    environment: List[Dict[str, str]] = []
    vcpus: int
    memory: int
    attempts: int
    attempt_duration_seconds: int
    num_processes: Optional[int] = None
    # Worker count for pixETL (PROCESS_WORKERS). Leave unset to let pixETL
    # choose one worker per physical core of the job's vCPU allocation.
    process_workers: Optional[int] = None
    # How many times fewer vCPUs a tile cache job gets per zoom level below the
    # top one. See scale_batch_job.
    zoom_shrink: float = 1.0
    parents: Optional[List[str]] = None
    # somehow mypy doesn't like the type when declared here?
    callback: Any  # Callable[[UUID, ChangeLog], Coroutine[Any, Any, Awaitable[None]]]

    @validator("environment", pre=True, always=True)
    def update_environment(cls, v, *, values, **kwargs):
        v = cls._update_environment(v, "CORES", values.get("vcpus"))
        v = cls._update_environment(v, "NUM_PROCESSES", values.get("num_processes"))
        return v

    @validator("vcpus", pre=True, always=True, allow_reuse=True)
    def update_max_cores(cls, v, *, values, **kwargs):
        cls.environment = cls._update_environment(values["environment"], "CORES", v)
        # pixETL starts one worker per physical core of this allocation.
        # Batch's vCPUs are a CPU share, not a limit, so pixETL can't tell
        # its share of a larger instance without it.
        cls.environment = cls._update_environment(
            values["environment"], "ALLOCATED_VCPUS", v
        )
        return v

    @validator("num_processes", pre=True, always=True, allow_reuse=True)
    def update_num_processes(cls, v, *, values, **kwargs):
        cls.environment = cls._update_environment(
            values["environment"], "NUM_PROCESSES", v
        )
        return v

    @validator("process_workers", pre=True, always=True, allow_reuse=True)
    def update_process_workers(cls, v, *, values, **kwargs):
        cls.environment = cls._update_environment(
            values["environment"], "PROCESS_WORKERS", v
        )
        return v

    @staticmethod
    def _update_environment(env: List[Dict[str, str]], name: str, value: Optional[str]):
        if value:
            found = False
            for i, item in enumerate(env):
                if item["name"] == name:
                    env[i]["value"] = str(value)
                    found = True
                    break
            if not found:
                env.append({"name": name, "value": str(value)})

        return env


class PostgresqlClientJob(Job):
    """Use for simple write operations to PostgreSQL."""

    job_queue = AURORA_JOB_QUEUE
    job_definition = POSTGRESQL_CLIENT_JOB_DEFINITION
    vcpus = 1
    memory = 1500
    attempts = 1
    attempt_duration_seconds = DEFAULT_JOB_DURATION


class GdalPythonImportJob(Job):
    """Use for write operations to PostgreSQL which require GDAL/Ogr2Ogr
    drivers.

    NOTE: JOB MUST BE SAFE TO RETRY!
    """

    job_queue = AURORA_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = 1
    memory = 2500
    attempts = 10
    attempt_duration_seconds = DEFAULT_JOB_DURATION


class GdalPythonExportJob(Job):
    """Use for export operations from PostgreSQL to S3 data lake which require
    GDAL/ Ogr2Ogr drivers."""

    job_queue = DATA_LAKE_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = 1
    memory = 15000
    attempts = 1
    attempt_duration_seconds = DEFAULT_JOB_DURATION


class TileCacheJob(Job):
    """Use for generating Vector Tile Cache using TippeCanoe."""

    job_queue = DATA_LAKE_JOB_QUEUE
    job_definition = TILE_CACHE_JOB_DEFINITION
    vcpus = max(int(MAX_CORES / 2), 1)
    num_processes = max(int(MAX_CORES / 3), 1)
    memory = max(int(MAX_MEM / 2), 1)
    attempts = 4
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class PixETLJob(Job):
    """Use for raster transformations using PixETL.

    Runs on the pixETL queue, whose only compute environment is
    general_nvme (Graviton m8gd), sized by PIXETL_JOB_VCPUS and
    PIXETL_JOB_MEMORY.
    """

    job_queue = PIXETL_JOB_QUEUE
    job_definition = PIXETL_JOB_DEFINITION
    vcpus = PIXETL_JOB_VCPUS
    memory = PIXETL_JOB_MEMORY
    num_processes = max(int(PIXETL_JOB_VCPUS * 2 / 3), 1)
    zoom_shrink = 1.5
    attempts = 10
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class ResampleJob(PixETLJob):
    """Use for resampling raster tiles (resample.sh) in the PixETL image.

    Same job definition as PixETLJob, but warping the top zoom level can
    take 7.5 GB per process, more than the pixETL queue's machines have.
    So this runs on the on-demand queue's memory optimized ones
    (Graviton, like the pixETL queue's). The full size needs an
    r8gd.24xlarge.
    """

    job_queue = ON_DEMAND_COMPUTE_JOB_QUEUE
    vcpus = 96
    memory = 700000
    num_processes = 64
    zoom_shrink = 1.5


class GDALCOGJob(Job):
    """Use for creating COG files using GDAL Python docker in on-demand compute
    queue.

    That queue's only compute environment is batch_cogify (Graviton),
    which resample jobs use too.
    """

    job_queue = ON_DEMAND_COMPUTE_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = 16
    memory = 115000  # fits a 4xlarge (128 GiB), with room for ECS and the OS
    num_processes = 16
    attempts = 5
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class GDALDEMJob(Job):
    """Use for applying color maps to raster tiles with gdaldem."""

    job_queue = DATA_LAKE_JOB_QUEUE
    job_definition = PIXETL_JOB_DEFINITION
    vcpus = PIXETL_CORES
    memory = PIXETL_MAX_MEM
    num_processes = max(int(PIXETL_CORES / 2), 1)
    attempts = 10
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class RasterTileCacheJob(Job):
    """Use for generating a raster tile cache (raster_tile_cache.sh) from web-
    mercator tiles.

    The tile cache queue shares the pixETL queue's compute environment
    (general_nvme, Graviton), so these jobs can start on machines that
    the pixETL jobs before them have just finished with. The full size
    fits an m8gd.24xlarge.
    """

    job_queue = TILE_CACHE_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = 96
    memory = 350000
    num_processes = 48
    attempts = 10
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class UnifyProjectionJob(Job):
    """Use for reprojecting source files to a common CRS
    (unify_projection.sh)."""

    job_queue = DATA_LAKE_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = MAX_CORES
    memory = MAX_MEM
    num_processes = max(int(MAX_CORES / 2), 1)
    attempts = 10
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)


class CopySoloTilesJob(Job):
    """Use for copying tiles that are missing from another raster tile set
    (copy_solo_tiles.sh).

    S3 does the copying, so this needs little CPU or memory. It follows
    a pixETL job, so on the same queue it can start on the machine that
    job used.

    NOTE: Not safe to retry! Tiles copied by a failed attempt would be
    left out of nonoverlap.geojson.
    """

    job_queue = PIXETL_JOB_QUEUE
    job_definition = GDAL_PYTHON_JOB_DEFINITION
    vcpus = 4
    memory = 8000
    num_processes = 16
    attempts = 1
    attempt_duration_seconds = int(DEFAULT_JOB_DURATION * 1.5)
