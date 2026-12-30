#!/usr/bin/env python

import os
import sys

import boto3

OOM_ERROR = "OutOfMemoryError: Container killed due to memory usage"


def calc_num_processes(job_id: str, original_num_proc, batch_client):
    jobs_desc = batch_client.describe_jobs(jobs=[job_id])

    new_num_proc = original_num_proc

    # For each previous attempt resulting in OOM, divide NUM_PROCESSES by 2
    for attempt in jobs_desc["jobs"][0]["attempts"]:
        if (
            attempt["container"].get("exitCode") == 137
            or attempt["container"].get("reason") == OOM_ERROR
        ):
            new_num_proc = max(1, int(new_num_proc / 2))

    return new_num_proc


def original_value(argv, environ) -> int:
    """Starting value to halve: the first argument if given, else
    NUM_PROCESSES, CORES or the CPU count."""
    if len(argv) > 1:
        return int(argv[1])
    value = environ.get("NUM_PROCESSES", environ.get("CORES", os.cpu_count()))
    if value is None:
        raise ValueError("Neither number of processes nor number of cores are set")
    return int(value)


if __name__ == "__main__":
    job_id = os.getenv("AWS_BATCH_JOB_ID")
    if job_id is None:
        raise ValueError("No AWS Batch Job ID found")
    original_num_proc = original_value(sys.argv, os.environ)

    batch_client = boto3.client("batch", region_name=os.getenv("AWS_REGION"))

    print(calc_num_processes(job_id, original_num_proc, batch_client))
