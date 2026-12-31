#!/usr/bin/env python3
"""Plot the "[monitor]" lines from a batch job log as a one-page PDF.

Takes a CloudWatch Logs JSON export of a job that ran _monitor_resources.sh,
and plots GDAL process count, memory, CPU and disk (/tmp) usage over time.

Usage:
    # First grab a log file for a job that runs _monitor_resources.sh
    # such as cogify
    AWS_PROFILE=gfw-dev AWS_REGION=us-east-1 aws logs filter-log-events \
    --log-group-name '/aws/batch/job' \
    --log-stream-names '<full log stream name>' \
    --output json > log_cogify_dist_2048.json

    python plot_monitor_log.py log_cogify_dist_2048.json [--output run-42.pdf]
    or
    uv run --with matplotlib python plot_monitor_log.py ...
"""

import argparse
import json
import re
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Not anchored to the start of the message, since GDAL's progress dots can come
# before it on the same line.
SAMPLE = re.compile(
    r"\[monitor\] t=(?P<h>\d+):(?P<m>\d+):(?P<s>\d+)"
    r" cpu=(?P<cpu>[\d.]+)/(?P<vcpus>\d+)"
    r".*? mem: rss=(?P<rss>[\d.]+)G"
    r".*? used=(?P<mem_used>[\d.]+)G limit=(?P<mem_limit>[\d.]+)G"
    r".*? /tmp: used=(?P<tmp_used>[\d.]+)G free=(?P<tmp_free>[\d.]+)G"
)
TOOL = re.compile(r"(gdal\w+):(\d+)")  # e.g. tools=gdal_translate:1,gdaladdo:26
SWAP = re.compile(r"swap: used=([\d.]+)G")  # missing if the machine has none
# The job's own share of that, which not every kernel keeps track of
JOB_SWAP = re.compile(r"swap: used=.* container=([\d.]+)G")


def parse_samples(path):
    samples = []
    for event in json.loads(path.read_text())["events"]:
        message = event["message"]
        match = SAMPLE.search(message)
        if not match:
            continue
        sample = {name: float(value) for name, value in match.groupdict().items()}
        sample["minutes"] = sample["h"] * 60 + sample["m"] + sample["s"] / 60
        sample["tools"] = {name: int(n) for name, n in TOOL.findall(message)}
        swap = SWAP.search(message)
        sample["swap"] = float(swap[1]) if swap else 0
        job_swap = JOB_SWAP.search(message)
        sample["job_swap"] = float(job_swap[1]) if job_swap else None
        samples.append(sample)
    return samples


def plot(samples, title, output):
    def column(name):
        return [sample[name] for sample in samples]

    x = column("minutes")
    fig, ((ax_proc, ax_mem), (ax_cpu, ax_disk)) = plt.subplots(2, 2, figsize=(14, 9))

    def limit_line(ax, value, label):
        ax.axhline(value, color="red", linestyle="--", linewidth=1, label=label)

    for tool in sorted({tool for sample in samples for tool in sample["tools"]}):
        counts = [sample["tools"].get(tool, 0) for sample in samples]
        ax_proc.step(x, counts, where="post", label=tool)

    ax_mem.plot(x, column("rss"), label="RSS (processes)")
    ax_mem.plot(x, column("mem_used"), label="Container used (RSS + cache)", alpha=0.6)
    if any(column("swap")):
        ax_mem.plot(x, column("swap"), label="Swap used", linestyle=":")
    mem_limit = max(column("mem_limit"))
    limit_line(ax_mem, mem_limit, f"Container limit ({mem_limit:.0f} GiB)")

    ax_cpu.plot(x, column("cpu"), label="CPU cores busy")
    vcpus = max(column("vcpus"))
    limit_line(ax_cpu, vcpus, f"vCPUs ({vcpus:.0f})")

    ax_disk.plot(x, column("tmp_used"), label="/tmp used")
    limit_line(
        ax_disk, samples[0]["tmp_used"] + samples[0]["tmp_free"], "/tmp capacity"
    )

    for ax, name, unit in (
        (ax_proc, "GDAL process count", "Processes"),
        (ax_mem, "Memory usage", "GiB"),
        (ax_cpu, "CPU usage", "Cores"),
        (ax_disk, "Disk usage (/tmp)", "GiB"),
    ):
        ax.set_title(name)
        ax.set_xlabel("Elapsed time (minutes)")
        ax.set_ylabel(unit)
        ax.set_xlim(0, x[-1])
        ax.set_ylim(0, ax.get_ylim()[1] * 1.22)  # room for the legend
        ax.grid(True, alpha=0.25)
        if ax.get_legend_handles_labels()[0]:
            ax.legend(loc="upper left", fontsize=8, ncol=2)

    peaks = (
        f"RSS {max(column('rss')):.0f} GiB, swap {max(column('swap')):.0f} GiB, "
        f"CPU {max(column('cpu')):.1f} cores, /tmp {max(column('tmp_used')):.0f} GiB"
    )
    fig.suptitle(
        f"{title}\n{len(samples)} samples over {x[-1]:.0f} min. Peaks: {peaks}"
    )
    fig.tight_layout()
    fig.savefig(output)


def main():
    parser = argparse.ArgumentParser(description="Plot a batch job's resource usage.")
    parser.add_argument("logfile", type=Path, help="CloudWatch Logs JSON export")
    parser.add_argument("--output", "-o", type=Path, help="default: <log name>.pdf")
    args = parser.parse_args()

    samples = parse_samples(args.logfile)
    if not samples:
        parser.error(f"no [monitor] samples in {args.logfile}")
    output = args.output or Path(args.logfile.stem + ".pdf")
    plot(samples, args.logfile.stem, output)
    print(f"Wrote {output} ({len(samples)} samples)")


if __name__ == "__main__":
    main()
