#!/usr/bin/env python
"""Build the overviews of a mosaic from overviews of its tiles, in parallel.

gdaladdo reads and writes from a single thread, so on a big mosaic most cores
sit idle. This gives the same overviews by:

  1. running one single-threaded gdaladdo per source tile, many at a time,
  2. joining the tiles' overviews into one TIFF per level, and
  3. running gdaladdo on the smallest joined level to make the rest.

The result is a chain of files, OUT.ovr, OUT.ovr.ovr, ..., which GDAL treats as
the overviews of a raster named OUT.

Tiles can only be reduced separately while their edges fall on whole overview
pixels, so step 1 stops at the largest power of two dividing every tile's size
and offset (64 for 10/40000 tiles, 32 for 10/100000). Going further gives wrong
pixels without any error from GDAL.

Exit codes: 0 done, 3 this mosaic can't be done this way (nothing written),
anything else is a failure. In both of the latter cases use gdaladdo instead.

Only the standard library and the GDAL command line tools are used.
"""

import argparse
import copy
import os
import shutil
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Set, Tuple

EXIT_UNSUITABLE = 3

# Methods whose result depends only on the pixels under each overview pixel.
# The others (bilinear, cubic, ...) also read neighbours, which would be missing
# at tile edges.
SEAMLESS_METHODS = {"near", "nearest", "average", "rms", "mode"}

SOURCE_TAGS = {"SimpleSource", "ComplexSource"}
# Anything else in a source (scaling, lookup tables, ...) changes pixel values
SOURCE_CHILD_TAGS = {
    "SourceFilename",
    "SourceBand",
    "SourceProperties",
    "SrcRect",
    "DstRect",
    "NODATA",
}

Rect = Tuple[int, int, int, int]


class Unsuitable(Exception):
    """The mosaic's overviews can't be built tile by tile."""


def log(message: str) -> None:
    print(f"[tile_overviews] {message}", flush=True)


# --------------------------------------------------------------------------
# Planning
# --------------------------------------------------------------------------


def whole(value: str) -> int:
    number = float(value)
    if abs(number - round(number)) > 1e-3:
        raise Unsuitable(f"a tile is not aligned to whole pixels ({value})")
    return round(number)


def rect(source: ET.Element, tag: str) -> Rect:
    element = source.find(tag)
    if element is None:
        raise Unsuitable(f"a tile has no {tag}")
    return (
        whole(element.attrib["xOff"]),
        whole(element.attrib["yOff"]),
        whole(element.attrib["xSize"]),
        whole(element.attrib["ySize"]),
    )


def same_nodata(a: Optional[str], b: Optional[str]) -> bool:
    if a is None or b is None:
        return a is b
    x, y = float(a), float(b)
    return x == y or (x != x and y != y)


def largest_common_power_of_two(values: Set[int]) -> int:
    combined = 0
    for value in values:
        combined |= value
    return combined & -combined


def overview_factors(width: int, height: int, min_size: int) -> List[int]:
    """The levels gdaladdo -minsize picks: until both sides are at most min_size."""
    factors: List[int] = []
    factor = 1
    while max(-(-width // factor), -(-height // factor)) > min_size:
        factor *= 2
        factors.append(factor)
    return factors


def check_overlaps(rects: List[Rect]) -> None:
    ordered = sorted(rects)
    for i, (x, y, w, h) in enumerate(ordered):
        for x2, y2, _, h2 in ordered[i + 1 :]:
            if x2 >= x + w:
                break
            if y2 < y + h and y < y2 + h2:
                raise Unsuitable("tiles overlap")


def plan(
    vrt: ET.Element, resample: str, nodata: Optional[str], min_size: int
) -> Tuple[List[str], List[int], List[int]]:
    """Return the tiles, the factors to build per tile, and all factors."""
    if resample not in SEAMLESS_METHODS:
        raise Unsuitable(f"'{resample}' resampling reads across tile edges")
    if vrt.find("MaskBand") is not None:
        raise Unsuitable("the tiles have mask bands")

    tiles: Dict[str, Rect] = {}
    bands = vrt.findall("VRTRasterBand")
    for band in bands:
        if band.get("subClass") or band.find("MaskBand") is not None:
            raise Unsuitable("the VRT has derived bands or mask bands")
        band_nodata = band.findtext("NoDataValue")
        if nodata is not None and not same_nodata(nodata, band_nodata):
            raise Unsuitable(f"no-data is being changed from {band_nodata} to {nodata}")

        seen: Set[str] = set()
        for source in band:
            if not source.tag.endswith("Source"):
                continue
            if source.tag not in SOURCE_TAGS:
                raise Unsuitable(f"the VRT has a {source.tag}")
            extra = {child.tag for child in source} - SOURCE_CHILD_TAGS
            if extra:
                raise Unsuitable(f"tiles are modified by {sorted(extra)}")
            if source.get("resampling"):
                raise Unsuitable("tiles are resampled")
            if not same_nodata(source.findtext("NODATA"), band_nodata):
                raise Unsuitable("tiles have differing no-data values")

            name = source.findtext("SourceFilename") or ""
            src, dst = rect(source, "SrcRect"), rect(source, "DstRect")
            properties = source.find("SourceProperties")
            if properties is None:
                raise Unsuitable("a tile's size is unknown")
            full = (
                0,
                0,
                int(properties.attrib["RasterXSize"]),
                int(properties.attrib["RasterYSize"]),
            )
            if src != full or dst[2:] != src[2:]:
                raise Unsuitable(f"{name} is cropped or rescaled")
            if name in seen or tiles.get(name, dst) != dst:
                raise Unsuitable(f"{name} is used more than once")
            seen.add(name)
            tiles[name] = dst

        if seen != set(tiles):
            raise Unsuitable("bands use different tiles")

    if not tiles:
        raise Unsuitable("the VRT has no tiles")
    check_overlaps(list(tiles.values()))

    limit = largest_common_power_of_two({v for r in tiles.values() for v in r})
    factors = overview_factors(
        int(vrt.attrib["rasterXSize"]), int(vrt.attrib["rasterYSize"]), min_size
    )
    tile_factors = [factor for factor in factors if factor <= limit]
    if not tile_factors:
        raise Unsuitable("tile edges don't line up with any overview level")
    return list(tiles), tile_factors, factors


def level_vrt(vrt: ET.Element, level: int, factor: int, tile_dir: str) -> ET.Element:
    """Copy of the mosaic VRT that uses the tiles' overviews instead.

    In a .ovr file directory n (from 1) holds overview level n.
    """
    out = copy.deepcopy(vrt)
    for axis in ("rasterXSize", "rasterYSize"):
        out.set(axis, str(-(-int(out.attrib[axis]) // factor)))

    transform = out.find("GeoTransform")
    if transform is not None:
        t = [float(v) for v in (transform.text or "").split(",")]
        for i in (1, 2, 4, 5):
            t[i] *= factor
        transform.text = ", ".join(repr(v) for v in t)

    # Statistics etc. of the full resolution data
    for parent in [out, *out.findall("VRTRasterBand")]:
        for tag in ("Metadata", "Histograms", "OverviewList", "Overview"):
            for element in parent.findall(tag):
                parent.remove(element)

    for source in out.iter():
        if source.tag not in SOURCE_TAGS:
            continue
        filename = source.find("SourceFilename")
        assert filename is not None
        ovr = os.path.abspath(os.path.join(tile_dir, f"{filename.text}.ovr"))
        filename.text = f"GTIFF_DIR:{level}:{ovr}"
        filename.set("relativeToVRT", "0")
        properties = source.find("SourceProperties")
        if properties is not None:
            source.remove(properties)
        for tag in ("SrcRect", "DstRect"):
            window = source.find(tag)
            assert window is not None
            for key, value in window.attrib.items():
                window.set(key, str(whole(value) // factor))
    return out


# --------------------------------------------------------------------------
# Running GDAL
# --------------------------------------------------------------------------


class Runner:
    """Runs commands, and can stop all the running ones."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running: Set[subprocess.Popen] = set()
        self.stopped = False

    def run(self, command: List[str]) -> None:
        with self.lock:
            if self.stopped:
                raise RuntimeError("stopped")
            process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.running.add(process)
        _, errors = process.communicate()
        with self.lock:
            self.running.discard(process)
        # gdaladdo can fail to write blocks, print errors, and still exit with 0
        if process.returncode != 0 or "ERROR" in errors:
            raise RuntimeError(
                f"exit code {process.returncode} from {' '.join(command)}: "
                f"{errors.strip()[-500:]}"
            )

    def stop(self) -> None:
        with self.lock:
            self.stopped = True
            for process in self.running:
                process.terminate()

    def run_all(self, commands: List[List[str]], processes: int, what: str) -> None:
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=processes) as executor:
            futures = [executor.submit(self.run, command) for command in commands]
            next_report = 10
            try:
                for done, future in enumerate(as_completed(futures), start=1):
                    future.result()
                    percent = 100 * done // len(commands)
                    if percent >= next_report:
                        log(
                            f"{what}: {done}/{len(commands)} after "
                            f"{time.monotonic() - start:.0f}s"
                        )
                        next_report = percent - percent % 10 + 10
            except BaseException:
                self.stop()
                for future in futures:
                    future.cancel()
                raise


def memory_limit_mb() -> int:
    """The container's memory limit, or the machine's memory if lower."""
    limits = [os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")]
    for path in (
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ):
        try:
            with open(path) as f:
                limits.append(int(f.read()))
        except (OSError, ValueError):  # missing, or "max"
            pass
    return min(limits) // 1024**2


def default_processes(cache_mb: int) -> int:
    """Leave some cores for the merge, and use at most half of the memory."""
    cpus = os.cpu_count() or 1
    by_memory = memory_limit_mb() // 2 // (2 * cache_mb)
    return max(1, min(cpus * 5 // 6, by_memory))


def build(args: argparse.Namespace, runner: Runner) -> None:
    vrt = ET.parse(args.vrt).getroot()
    tiles, tile_factors, factors = plan(vrt, args.resample, args.nodata, args.min_size)
    processes = args.processes or default_processes(args.tile_cache_mb)
    log(
        f"{len(tiles)} tiles, {processes} at a time; per tile up to "
        f"{tile_factors[-1]}x, whole mosaic up to {factors[-1]}x"
    )

    compression = {"COMPRESS": "DEFLATE", "PREDICTOR": "2", "ZLEVEL": "1"}

    # Work on links, so that the .ovr files don't appear next to the tiles
    # while something else (the merge) is reading those.
    shutil.rmtree(args.work_dir, ignore_errors=True)
    tile_dir = os.path.join(args.work_dir, "tiles")
    os.makedirs(tile_dir)
    source_dir = os.path.dirname(os.path.abspath(args.vrt))
    commands = []
    for tile in tiles:
        link = os.path.join(tile_dir, tile)
        os.makedirs(os.path.dirname(link), exist_ok=True)
        os.symlink(os.path.join(source_dir, tile), link)
        command = ["gdaladdo", "-q", "-ro", "-r", args.resample]
        command += ["--config", "GDAL_NUM_THREADS", "1"]
        command += ["--config", "GDAL_CACHEMAX", str(args.tile_cache_mb)]
        command += ["--config", "GDAL_TIFF_OVR_BLOCKSIZE", "512"]
        command += ["--config", "BIGTIFF_OVERVIEW", "IF_SAFER"]
        # No predictor: these files keep the tiles' NBITS, and libtiff can't use
        # one with e.g. NBITS=1.
        command += ["--config", "COMPRESS_OVERVIEW", "DEFLATE"]
        command += ["--config", "ZLEVEL_OVERVIEW", "1"]
        commands.append(command + [link] + [str(f) for f in tile_factors])
    runner.run_all(commands, processes, "tile overviews")

    joined = []
    commands = []
    for level, factor in enumerate(tile_factors, start=1):
        level_path = os.path.join(args.work_dir, f"level_{level}.vrt")
        ET.ElementTree(level_vrt(vrt, level, factor, tile_dir)).write(level_path)
        joined.append(os.path.join(args.work_dir, f"level_{level}.tif"))
        command = ["gdal_translate", "-q", "-of", "GTiff"]
        options = {
            **compression,
            "TILED": "YES",
            "BLOCKXSIZE": str(args.block_size),
            "BLOCKYSIZE": str(args.block_size),
            "BIGTIFF": "IF_SAFER",
            "NUM_THREADS": "ALL_CPUS",
        }
        for key, value in options.items():
            command += ["-co", f"{key}={value}"]
        command += ["--config", "GDAL_NUM_THREADS", "ALL_CPUS"]
        command += ["--config", "GDAL_CACHEMAX", str(args.join_cache_mb)]
        commands.append(command + [level_path, joined[-1]])
    # The levels shrink fourfold, so in effect this is the time of the first
    runner.run_all(commands, len(commands), "joined levels")

    remaining = [f // tile_factors[-1] for f in factors if f > tile_factors[-1]]
    if remaining:
        command = ["gdaladdo", "-q", "-ro", "-r", args.resample]
        command += ["--config", "GDAL_NUM_THREADS", "ALL_CPUS"]
        command += ["--config", "GDAL_CACHEMAX", str(args.join_cache_mb)]
        if args.chunk_max_size:
            command += ["--config", "GDAL_OVR_CHUNK_MAX_SIZE"]
            command.append(str(args.chunk_max_size))
        for key, value in compression.items():
            command += ["--config", f"{key}_OVERVIEW", value]
        runner.run(command + [joined[-1]] + [str(f) for f in remaining])
        joined.append(f"{joined[-1]}.ovr")

    # Last, so that a failure leaves no partial set of overviews
    for level, path in enumerate(joined, start=1):
        os.replace(path, args.out + ".ovr" * level)
    shutil.rmtree(args.work_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--vrt", required=True, help="mosaic made by gdalbuildvrt")
    parser.add_argument("--out", required=True, help="raster the overviews are for")
    parser.add_argument("--resample", required=True)
    parser.add_argument("--block_size", type=int, required=True)
    parser.add_argument("--nodata", help="no-data value the mosaic will be given")
    parser.add_argument(
        "--min_size",
        type=int,
        default=256,
        help="stop adding levels once both sides are at most this, as gdaladdo does",
    )
    parser.add_argument(
        "--chunk_max_size",
        type=int,
        default=0,
        help="GDAL_OVR_CHUNK_MAX_SIZE for the levels made from the whole mosaic",
    )
    parser.add_argument("--processes", type=int, default=0, help="0: automatic")
    parser.add_argument("--tile_cache_mb", type=int, default=512)
    parser.add_argument("--join_cache_mb", type=int, default=4096)
    parser.add_argument("--work_dir", default="tile_overviews")
    args = parser.parse_args()

    runner = Runner()

    # Lead a process group, so that the caller can stop this and every GDAL
    # process it has started with one signal to the group.
    os.setpgid(0, 0)

    start = time.monotonic()
    try:
        build(args, runner)
    except Unsuitable as e:
        log(f"not possible: {e}")
        return EXIT_UNSUITABLE
    except Exception as e:
        log(f"FAILED: {e}")
        shutil.rmtree(args.work_dir, ignore_errors=True)
        return 1
    log(f"done in {time.monotonic() - start:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
