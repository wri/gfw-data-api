from uuid import uuid4

from app.models.pydantic.jobs import Job
from app.tasks import callback_constructor


def test_jobs_model():

    callback = callback_constructor(uuid4())

    job = Job(
        dataset="test",
        job_name="test",
        job_queue="test",
        job_definition="test",
        command=["1"],
        environment=[{"name": "TEST", "value": "TEST"}],
        vcpus=1,
        memory=2,
        attempts=1,
        attempt_duration_seconds=1,
        parents=None,
        callback=callback,
    )

    assert job.environment == [
        {"name": "TEST", "value": "TEST"},
        {"name": "CORES", "value": "1"},
        {"name": "ALLOCATED_VCPUS", "value": "1"},
    ]

    job.vcpus = 45
    assert job.environment == [
        {"name": "TEST", "value": "TEST"},
        {"name": "CORES", "value": "45"},
        {"name": "ALLOCATED_VCPUS", "value": "45"},
    ]

    job.memory = 100  # not passed on: no batch script reads MAX_MEM
    assert job.environment == [
        {"name": "TEST", "value": "TEST"},
        {"name": "CORES", "value": "45"},
        {"name": "ALLOCATED_VCPUS", "value": "45"},
    ]

    job.process_workers = 12
    assert {"name": "PROCESS_WORKERS", "value": "12"} in job.environment


def _pixetl_job(**kwargs):
    from app.models.pydantic.jobs import PixETLJob

    return PixETLJob(
        dataset="test",
        job_name="test",
        command=["run_pixetl.sh"],
        environment=[],
        callback=callback_constructor(uuid4()),
        **kwargs,
    )


def _env(job):
    return {item["name"]: item["value"] for item in job.environment}


def test_pixetl_job_leaves_worker_count_to_pixetl():
    job = _pixetl_job()
    env = _env(job)
    assert env["ALLOCATED_VCPUS"] == str(job.vcpus)
    assert "PROCESS_WORKERS" not in env


def test_scaled_pixetl_job_allocation_follows_vcpus():
    from app.tasks.raster_tile_cache_assets.utils import scale_batch_job

    job = scale_batch_job(_pixetl_job(vcpus=96), 6, top_zoom=6)  # 2 ** (6 - 4) vCPUs
    env = _env(job)
    assert job.vcpus == 4
    assert env["ALLOCATED_VCPUS"] == "4"
    assert "PROCESS_WORKERS" not in env


def test_scaled_pixetl_job_scales_explicit_worker_count():
    from app.tasks.raster_tile_cache_assets.utils import scale_batch_job

    job = _pixetl_job(vcpus=96, num_processes=48, process_workers=48)
    job = scale_batch_job(job, 7, top_zoom=7)  # 8 vCPUs
    assert job.process_workers == 4
    assert _env(job)["PROCESS_WORKERS"] == "4"


def test_resample_and_pixetl_jobs_have_their_own_sizes():
    from app.models.pydantic.jobs import PixETLJob, ResampleJob
    from app.settings.globals import PIXETL_JOB_MEMORY, PIXETL_JOB_VCPUS

    assert PixETLJob.__fields__["memory"].default == PIXETL_JOB_MEMORY
    assert PixETLJob.__fields__["vcpus"].default == PIXETL_JOB_VCPUS
    assert ResampleJob.__fields__["memory"].default == 700000
    assert ResampleJob.__fields__["vcpus"].default == 96
    # Same job definition as PixETLJob.
    assert ResampleJob.__fields__["job_definition"].default == (
        PixETLJob.__fields__["job_definition"].default
    )


def test_raster_jobs_use_the_queue_for_their_hardware():
    from app.models.pydantic.jobs import (
        CopySoloTilesJob,
        GDALDEMJob,
        PixETLJob,
        RasterTileCacheJob,
        ResampleJob,
        TileCacheJob,
        UnifyProjectionJob,
    )
    from app.settings.globals import (
        DATA_LAKE_JOB_QUEUE,
        ON_DEMAND_COMPUTE_JOB_QUEUE,
        PIXETL_JOB_QUEUE,
        TILE_CACHE_JOB_QUEUE,
    )

    for job_class in (PixETLJob, CopySoloTilesJob):
        assert job_class.__fields__["job_queue"].default == PIXETL_JOB_QUEUE
    assert RasterTileCacheJob.__fields__["job_queue"].default == TILE_CACHE_JOB_QUEUE
    assert ResampleJob.__fields__["job_queue"].default == ON_DEMAND_COMPUTE_JOB_QUEUE
    for job_class in (
        GDALDEMJob,
        UnifyProjectionJob,
        TileCacheJob,
    ):
        assert job_class.__fields__["job_queue"].default == DATA_LAKE_JOB_QUEUE


def test_scaled_jobs_keep_their_own_memory_per_vcpu():
    from app.models.pydantic.jobs import ResampleJob
    from app.tasks.raster_tile_cache_assets.utils import scale_batch_job

    pixetl = scale_batch_job(_pixetl_job(vcpus=96, memory=96 * 3500), 6, top_zoom=6)
    assert (pixetl.vcpus, pixetl.memory) == (4, 4 * 3500)

    resample = ResampleJob(
        dataset="test",
        job_name="resample",
        command=["resample.sh"],
        environment=[],
        callback=callback_constructor(uuid4()),
        vcpus=96,
        memory=96 * 7900,
    )
    resample = scale_batch_job(resample, 6, top_zoom=6)
    assert (resample.vcpus, resample.memory) == (4, 4 * 7900)


def test_jobs_shrink_at_their_own_rate_below_the_top_zoom():
    from app.models.pydantic.jobs import PixETLJob, RasterTileCacheJob, ResampleJob
    from app.tasks.raster_tile_cache_assets.utils import scale_batch_job

    def sizes(job_class, top_zoom, zoom_levels):
        jobs = (
            job_class(
                dataset="test",
                job_name="test",
                command=["test.sh"],
                environment=[],
                callback=callback_constructor(uuid4()),
                vcpus=96,
                memory=96 * 3500,
            )
            for _ in zoom_levels
        )
        return [
            scale_batch_job(job, zoom_level, top_zoom).vcpus
            for job, zoom_level in zip(jobs, zoom_levels)
        ]

    levels = (14, 13, 12, 11, 10, 9, 8, 7, 6, 4, 0)
    for job_class in (PixETLJob, ResampleJob):
        assert sizes(job_class, 14, levels) == [96, 64, 43, 29, 19, 13, 9, 6, 4, 1, 1]
    # Datasets with a lower top zoom level still get the full size there
    assert sizes(ResampleJob, 12, (12, 11)) == [96, 64]
    # Only the limit for low zoom levels applies to other jobs
    assert sizes(RasterTileCacheJob, 9, (9, 8, 4)) == [32, 16, 1]
