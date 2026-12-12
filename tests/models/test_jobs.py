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
        {"name": "MAX_MEM", "value": "2"},
    ]

    job.vcpus = 45
    assert job.environment == [
        {"name": "TEST", "value": "TEST"},
        {"name": "CORES", "value": "45"},
        {"name": "ALLOCATED_VCPUS", "value": "45"},
        {"name": "MAX_MEM", "value": "2"},
    ]

    job.memory = 100
    assert job.environment == [
        {"name": "TEST", "value": "TEST"},
        {"name": "CORES", "value": "45"},
        {"name": "ALLOCATED_VCPUS", "value": "45"},
        {"name": "MAX_MEM", "value": "100"},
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

    job = scale_batch_job(_pixetl_job(vcpus=96), zoom_level=6)  # 2 ** (6 - 4) vCPUs
    env = _env(job)
    assert job.vcpus == 4
    assert env["ALLOCATED_VCPUS"] == "4"
    assert "PROCESS_WORKERS" not in env


def test_scaled_pixetl_job_scales_explicit_worker_count():
    from app.tasks.raster_tile_cache_assets.utils import scale_batch_job

    job = _pixetl_job(vcpus=96, num_processes=48, process_workers=48)
    job = scale_batch_job(job, zoom_level=7)  # 8 vCPUs
    assert job.process_workers == 4
    assert _env(job)["PROCESS_WORKERS"] == "4"
