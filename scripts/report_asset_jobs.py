#!/usr/bin/env python3
"""Report how all the Batch jobs behind an asset performed.

Made for raster tile caches, which take several jobs per zoom level, but works
for any asset made by Batch jobs. Given an asset ID, this gets the list of jobs
from the asset's change log, their details from AWS Batch and their logs from
CloudWatch, and writes to a folder:

  jobs.csv         one row per job: size, instance type, times, attempts, CPU,
                   memory and swap
  report.pdf       a timeline of the jobs, and their usage by zoom level
  logs/*.json      one log per attempt, which plot_monitor_log.py can plot
  change_log.json, job_details.json

Instance type, CPU, memory and swap are only known for jobs that ran
_monitor_resources.sh.

Batch forgets about jobs after a week or so. Run this again on the same folder
to update a report while jobs are still running, or to remake one later: logs of
finished attempts and details of forgotten jobs are read from the folder.

Usage:
    AWS_PROFILE=gfw-dev AWS_REGION=us-east-1 \\
    uv run --with boto3 --with matplotlib python scripts/report_asset_jobs.py \\
    <asset ID> --api-url <URL of the Data API> [--output some_folder]
"""

import argparse
import csv
import json
import re
import time
import urllib.request
from pathlib import Path

import boto3
import matplotlib
from botocore.config import Config

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.backends.backend_pdf import PdfPages  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from plot_monitor_log import parse_samples  # noqa: E402

LOG_GROUP = "/aws/batch/job"
# Chosen to be told apart by colorblind readers, in this order
COLORS = (
    "#257de0",
    "#f47230",
    "#00b894",
    "#f2a600",
    "#ee7fac",
    "#008a17",
    "#6a4ce2",
    "#ec4647",
)
WAITING_COLOR = "#dddddd"
# From the first line that _monitor_resources.sh logs
INSTANCE_TYPE = re.compile(r"\[monitor\] started: .* instance=(\w+\.[\w-]+)")


# --------------------------------------------------------------------------
# Getting the data
# --------------------------------------------------------------------------
def get_job_ids(api_url, asset_id, folder):
    """Get the asset's job IDs from its change log, falling back on the saved
    one if the API can't provide it."""
    path = folder / "change_log.json"
    url = f"{api_url.rstrip('/')}/asset/{asset_id}/change_log"
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            change_log = json.load(response)
    except (OSError, ValueError) as error:
        if not path.exists():
            raise
        print(f"Couldn't get the change log ({error}), using the saved one")
        change_log = json.loads(path.read_text())

    job_ids = []
    for entry in change_log["data"]:
        # The entry for scheduling the jobs lists them all, as JSON
        try:
            jobs = json.loads(entry.get("detail") or "")
            job_ids += [job["job_id"] for job in jobs]
        except (ValueError, TypeError, KeyError):
            continue
    if job_ids:
        path.write_text(json.dumps(change_log, indent=2))
    return job_ids


def get_job_details(batch, job_ids, folder):
    """Describe the jobs, falling back on saved details for forgotten ones."""
    path = folder / "job_details.json"
    details = json.loads(path.read_text()) if path.exists() else {}
    for i in range(0, len(job_ids), 100):  # the most Batch allows per call
        response = batch.describe_jobs(jobs=job_ids[i : i + 100])
        details.update({job["jobId"]: job for job in response["jobs"]})
    path.write_text(json.dumps(details, indent=2, default=str))

    missing = [job_id for job_id in job_ids if job_id not in details]
    if missing:
        print(f"Batch no longer knows about {len(missing)} of {len(job_ids)} jobs")
    return [details[job_id] for job_id in job_ids if job_id in details]


def get_log(logs, stream, finished, path):
    """Save a log stream, unless that was already done after it finished."""
    if path.exists() and json.loads(path.read_text())["finished"]:
        return
    events, token = [], None
    while True:
        kwargs = {"nextToken": token} if token else {}
        try:
            page = logs.get_log_events(
                logGroupName=LOG_GROUP,
                logStreamName=stream,
                startFromHead=True,
                **kwargs,
            )
        except logs.exceptions.ResourceNotFoundException:
            print(f"No log stream {stream}")
            return
        events += page["events"]
        # The end is reached when the same token comes back
        if page["nextForwardToken"] == token:
            break
        token = page["nextForwardToken"]
    path.write_text(json.dumps({"finished": finished, "events": events}))


# --------------------------------------------------------------------------
# Working out each job's numbers
# --------------------------------------------------------------------------
def get_attempts(job):
    """List a job's attempts, including one that is still running."""
    attempts = [
        {
            "start": attempt.get("startedAt"),
            "stop": attempt.get("stoppedAt"),
            "machine": attempt["container"].get("containerInstanceArn"),
            "stream": attempt["container"].get("logStreamName"),
            "failed": attempt["container"].get("exitCode") != 0,
        }
        for attempt in job.get("attempts", [])
    ]
    if job["status"] == "RUNNING":
        attempts.append(
            {
                "start": job["startedAt"],
                "stop": None,
                "machine": job["container"].get("containerInstanceArn"),
                "stream": job["container"].get("logStreamName"),
                "failed": False,
            }
        )
    # An attempt whose machine went away early may never have started
    return [attempt for attempt in attempts if attempt["start"]]


def get_step_and_zoom(job):
    """Split a job name like wur_radd_alerts_v1_intensity_default_12 into what
    the job does, and its zoom level."""
    command = job["container"].get("command") or [""]
    name = job["jobName"]
    zoom = None
    match = re.fullmatch(r"(.+?)(?:_zoom)?_(\d+)", name)
    if match:
        name, zoom = match[1], int(match[2])
    if "-d" in command and "-v" in command:
        dataset = command[command.index("-d") + 1]
        version = command[command.index("-v") + 1]
        prefix = re.sub(r"[^A-Za-z0-9_-]", "_", f"{dataset}_{version}_")
        name = name[len(prefix) :] if name.startswith(prefix) else name
    return f"{name} ({command[0].removesuffix('.sh')})", zoom


def get_size(job):
    """Get the vCPUs and memory (GiB) the job asked for."""
    container = job["container"]
    size = {
        requirement["type"]: float(requirement["value"])
        for requirement in container.get("resourceRequirements", [])
    }
    vcpus = size.get("VCPU") or container["vcpus"]
    memory = size.get("MEMORY") or container["memory"]
    return vcpus, memory / 1024


def get_instance_types(log_paths):
    """List the instance types that a job's attempts ran on."""
    types = []
    for path in log_paths:
        for event in json.loads(path.read_text())["events"] if path.exists() else []:
            match = INSTANCE_TYPE.search(event["message"])
            if match:
                if match[1] not in types:
                    types.append(match[1])
                break
    return types


def summarize(job, all_jobs, now, log_paths):
    step, zoom = get_step_and_zoom(job)
    vcpus, memory = get_size(job)
    attempts = get_attempts(job)
    row = {
        "job": job["jobName"],
        "step": step,
        "zoom": zoom,
        "status": job["status"],
        "vcpus": vcpus,
        "memory_gib": memory,
        "instance_type": " ".join(get_instance_types(log_paths)) or None,
        "attempts": len(attempts),
        "waited_min": None,
        "ran_min": None,
        "avg_cpu_pct": None,
        "peak_cpu_pct": None,
        "peak_memory_pct": None,
        "peak_job_swap_gib": None,
        "peak_machine_swap_gib": None,
        "shared_machine_with": 0,
        "job_id": job["jobId"],
    }

    # A job can only start once the ones it depends on are done
    parents = [parent["jobId"] for parent in job.get("dependsOn", [])]
    ready = None
    if all(parent in all_jobs for parent in parents):
        done = [all_jobs[parent].get("stoppedAt") or 0 for parent in parents]
        ready = max([job["createdAt"], *done])
    chart = {"ready": ready, "attempts": attempts}
    if not attempts:
        return row, chart
    if ready is not None:
        row["waited_min"] = max(0, attempts[0]["start"] - ready) / 60000
    row["ran_min"] = sum((a["stop"] or now) - a["start"] for a in attempts) / 60000

    others = set()
    for attempt in attempts:
        for other in all_jobs.values():
            if other["jobId"] != job["jobId"] and any(
                attempt["machine"]
                and attempt["machine"] == b["machine"]
                and attempt["start"] < (b["stop"] or now)
                and b["start"] < (attempt["stop"] or now)
                for b in get_attempts(other)
            ):
                others.add(other["jobId"])
    row["shared_machine_with"] = len(others)

    samples, cpu_minutes, minutes = [], 0.0, 0.0
    for path in log_paths:
        previous = 0.0
        for sample in parse_samples(path) if path.exists() else []:
            # Not evenly spaced, so weigh them by the time they cover
            cpu_minutes += sample["cpu"] * (sample["minutes"] - previous)
            minutes += sample["minutes"] - previous
            previous = sample["minutes"]
            samples.append(sample)
    if minutes:
        row["avg_cpu_pct"] = 100 * cpu_minutes / minutes / vcpus
        row["peak_cpu_pct"] = 100 * max(s["cpu"] for s in samples) / vcpus
        row["peak_memory_pct"] = 100 * max(s["rss"] for s in samples) / memory
        row["peak_machine_swap_gib"] = max(s["swap"] for s in samples)
        job_swap = [s["job_swap"] for s in samples if s["job_swap"] is not None]
        if job_swap:
            row["peak_job_swap_gib"] = max(job_swap)
        elif row["peak_machine_swap_gib"] == 0:
            row["peak_job_swap_gib"] = 0.0
    return row, chart


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------
def write_table(rows, path):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {k: round(v, 2) if isinstance(v, float) else v for k, v in row.items()}
            )


def print_table(rows):
    columns = (
        ("zoom", "zoom", 4),
        ("status", "status", 9),
        ("vcpus", "vCPUs", 5),
        ("memory_gib", "GiB", 5),
        ("attempts", "tries", 5),
        ("waited_min", "waited", 6),
        ("ran_min", "ran", 6),
        ("avg_cpu_pct", "CPU%", 5),
        ("peak_cpu_pct", "peak%", 5),
        ("peak_memory_pct", "mem%", 5),
        ("peak_job_swap_gib", "swap", 6),
        ("peak_machine_swap_gib", "m.swap", 6),
        ("shared_machine_with", "shared", 6),
        ("instance_type", "instance", 14),
    )
    width = max(len(row["step"]) for row in rows)
    decimals = {"waited_min", "ran_min", "peak_job_swap_gib", "peak_machine_swap_gib"}

    def cell(name, value):
        if value is None:
            return "-"
        if isinstance(value, float):
            return f"{value:.1f}" if name in decimals else f"{value:.0f}"
        return str(value)

    print("step".ljust(width), *(title.rjust(size) for _, title, size in columns))
    for row in rows:
        cells = (cell(name, row[name]).rjust(size) for name, _, size in columns)
        print(row["step"].ljust(width), *cells)
    print(
        "\nTimes are in minutes. CPU and memory are shares of what the job asked "
        "for.\nswap is the job's own (GiB), and m.swap the whole machine's. shared "
        "is how many\nother jobs of this asset were on the same machine at some point."
    )


def plot_timeline(rows, charts, colors, title, first, now):
    fig, ax = plt.subplots(figsize=(14, max(4, 1.8 + 0.2 * len(rows))))

    def bar(y, start, stop, **kwargs):
        ax.barh(y, (stop - start) / 60000, left=(start - first) / 60000, **kwargs)

    for y, (row, chart) in enumerate(zip(rows, charts)):
        waiting_since = chart["ready"] or now
        for attempt in chart["attempts"]:
            stop = attempt["stop"] or now
            if attempt["start"] > waiting_since:
                bar(y, waiting_since, attempt["start"], color=WAITING_COLOR, height=0.3)
            bar(
                y,
                attempt["start"],
                stop,
                color=colors[row["step"]],
                height=0.7,
                # The outline keeps very short jobs visible
                edgecolor="white" if attempt["failed"] else colors[row["step"]],
                hatch="////" if attempt["failed"] else None,
            )
            waiting_since = stop

    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels(
        [
            row["step"].split(" (")[0]
            + (f", zoom {row['zoom']}" if row["zoom"] is not None else "")
            for row in rows
        ],
        fontsize=7,
    )
    ax.set_ylim(len(rows) - 0.4, -0.6)
    ax.set_xlim(left=0)
    ax.set_xlabel("Minutes since the first job was submitted")
    ax.grid(True, axis="x", alpha=0.25)
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    handles = [Patch(color=color, label=step) for step, color in colors.items()]
    handles.append(Patch(color=WAITING_COLOR, label="Waiting to start"))
    if any(attempt["failed"] for chart in charts for attempt in chart["attempts"]):
        handles.append(
            Patch(facecolor="white", edgecolor="#666666", hatch="////", label="Failed")
        )
    fig.suptitle(title)
    fig.legend(
        handles=handles, loc="outside lower center", ncol=3, fontsize=8, frameon=False
    )
    return fig


def plot_by_zoom(rows, colors, title):
    fig, axes = plt.subplots(2, 2, figsize=(14, 9))
    panels = (
        ("ran_min", "Run time", "Minutes"),
        ("avg_cpu_pct", "Average CPU use", "% of requested vCPUs"),
        ("peak_memory_pct", "Peak memory use (without file cache)", "% of limit"),
        ("peak_job_swap_gib", "Peak swap use (the job's own)", "GiB"),
    )
    zooms = sorted({row["zoom"] for row in rows})
    for ax, (name, heading, unit) in zip(axes.flat, panels):
        for step, color in colors.items():
            points = sorted(
                (row["zoom"], row[name], row["attempts"])
                for row in rows
                if row["step"] == step and row[name] is not None
            )
            if not points:
                continue
            x, y, attempts = zip(*points)
            ax.plot(x, y, color=color, marker="o", markersize=6, linewidth=2)
            if name == "ran_min":
                for point in points:
                    if point[2] > 1:
                        ax.annotate(
                            f"{point[2]} tries",
                            point[:2],
                            xytext=(0, 8),
                            textcoords="offset points",
                            ha="center",
                            fontsize=8,
                        )
        if name.endswith("_pct"):
            ax.axhline(100, color="#666666", linestyle="--", linewidth=1)
        if not ax.lines or not any(len(line.get_xdata()) for line in ax.lines):
            ax.text(0.5, 0.5, "No data", transform=ax.transAxes, ha="center")
        ax.set_title(heading, loc="left")
        ax.set_xlabel("Zoom level")
        ax.set_ylabel(unit)
        ax.set_xticks(zooms)
        ax.set_xlim(zooms[0] - 0.5, zooms[-1] + 0.5)
        if name == "ran_min":
            ax.set_yscale("log")
            ax.yaxis.set_major_formatter("{x:g}")
            ax.margins(y=0.1)
        else:
            ax.set_ylim(0, max(1, ax.get_ylim()[1] * 1.08))
        ax.grid(True, axis="y", alpha=0.25)
        ax.spines[["top", "right"]].set_visible(False)
    handles = [Patch(color=color, label=step) for step, color in colors.items()]
    fig.suptitle(title)
    fig.legend(
        handles=handles, loc="outside lower center", ncol=3, fontsize=9, frameon=False
    )
    return fig


def main():
    parser = argparse.ArgumentParser(
        description="Report how all the Batch jobs behind an asset performed."
    )
    parser.add_argument("asset_id")
    parser.add_argument("--api-url", required=True, help="URL of the Data API")
    parser.add_argument("--output", "-o", type=Path, help="folder; default: asset ID")
    args = parser.parse_args()

    folder = args.output or Path(args.asset_id)
    (folder / "logs").mkdir(parents=True, exist_ok=True)

    job_ids = get_job_ids(args.api_url, args.asset_id, folder)
    if not job_ids:
        parser.error("no Batch jobs in the asset's change log (yet)")

    config = Config(retries={"mode": "adaptive", "max_attempts": 10})
    jobs = get_job_details(boto3.client("batch", config=config), job_ids, folder)
    if not jobs:
        parser.error("Batch no longer knows about any of the asset's jobs")
    now = time.time() * 1000
    first = min(job["createdAt"] for job in jobs)
    logs = boto3.client("logs", config=config)
    all_jobs = {job["jobId"]: job for job in jobs}

    results = []
    for i, job in enumerate(jobs, start=1):
        print(f"\rGetting logs of job {i}/{len(jobs)}", end="", flush=True)
        log_paths = []
        for n, attempt in enumerate(get_attempts(job), start=1):
            if attempt["stream"]:
                # Names alone aren't unique: appending to a table reuses them
                path = folder / "logs" / f"{job['jobName']}.{job['jobId']}.{n}.json"
                get_log(logs, attempt["stream"], attempt["stop"] is not None, path)
                log_paths.append(path)
        results.append(summarize(job, all_jobs, now, log_paths))
    print()

    # Highest zoom level first, which is the order they run in
    results.sort(
        key=lambda result: (
            1 if result[0]["zoom"] is None else -result[0]["zoom"],
            result[1]["attempts"][0]["start"] if result[1]["attempts"] else now,
        )
    )
    rows = [row for row, _ in results]
    charts = [chart for _, chart in results]
    steps = sorted({row["step"] for row in rows})
    colors = dict.fromkeys(steps, "#999999")  # if there are more than COLORS
    colors.update(zip(steps, COLORS))

    write_table(rows, folder / "jobs.csv")
    print_table(rows)

    statuses = [row["status"] for row in rows]
    counts = ", ".join(
        f"{statuses.count(s)} {s.lower()}" for s in sorted(set(statuses))
    )
    title = f"Asset {args.asset_id}\n{len(rows)} jobs: {counts}"
    plt.rcParams["figure.constrained_layout.use"] = True
    with PdfPages(folder / "report.pdf") as pdf:
        pdf.savefig(plot_timeline(rows, charts, colors, title, first, now))
        zoom_rows = [row for row in rows if row["zoom"] is not None]
        if zoom_rows:
            pdf.savefig(plot_by_zoom(zoom_rows, colors, title))
    print(f"\nWrote {folder}/report.pdf and {folder}/jobs.csv")


if __name__ == "__main__":
    main()
