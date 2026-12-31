#!/bin/bash
#
# Periodically log resource usage of the container this runs in, so that
# CPU, memory, disk and network use of a Batch job can be seen in the job's
# CloudWatch log stream without Container Insights.
#
# USAGE: _monitor_resources.sh [interval_seconds] &
#
# Meant to be started in the background by a job script and killed when that
# script exits (see unify_projection.sh). Needs only bash, awk and df, and
# reads /proc and the cgroup files (cgroup v1 or v2).
#
# One line is logged per sample (every 5 s for the first minute), e.g.:
#
#   [monitor] t=00:05:30 cpu=41.2/96 (43%) iowait=1% | mem: rss=85.1G cache=210.4G
#   used=295.5G limit=744.7G peak_used=412.0G | gdal: n=33 rss_sum=70.0G
#   rss_max=3.1G | aws=3 | /tmp: used=640G free=700G | net: rx=480MB/s tx=210MB/s
#   | disk: read=0MB/s write=300MB/s
#
# How to read it:
#   cpu       cores busy over the last interval, out of the vCPUs visible here
#             (vCPUs are hyperthreads, so ~50% busy can already mean all
#             physical cores are busy). iowait is host-wide.
#   mem rss   anonymous memory: what processes really hold. This is the number
#             to compare with the memory limit; the kernel drops page cache
#             before it kills anything.
#   mem cache page cache (file data). It grows to fill free memory and is not a
#             problem. "used" is rss + cache, which is what the cgroup reports.
#   gdal      GDAL processes running now (anything named gdal*: gdalwarp,
#             gdal_translate, gdaladdo, gdalbuildvrt, gdalinfo, ...), their
#             total RSS and the largest, and a per-tool count (tools=name:count,...).
#   net/disk  MB/s over the last interval. net covers all non-loopback
#             interfaces seen by the container; disk covers all NVMe/xvd
#             block devices on the host.
#
# Lines are written to the container's own stdout (PID 1) rather than ours, so
# they reach CloudWatch but stay out of the output file that report_status.sh
# crops and posts to the API: otherwise they could push the real error message
# out of that cropped tail.

INTERVAL="${1:-${MONITOR_INTERVAL_SECONDS:-30}}"
NCPU=$(nproc)

if [[ -n "${MONITOR_LOG_OUT}" ]]; then
  LOG_OUT="${MONITOR_LOG_OUT}"   # override, mainly for testing
elif [[ -w /proc/1/fd/1 ]]; then
  LOG_OUT=/proc/1/fd/1
else
  LOG_OUT=/dev/stdout
fi

log() {
  echo "[monitor] $*" >> "${LOG_OUT}"
}

# --- cgroup files (v2 first, then v1) ---------------------------------------
CG_VERSION=""
if [[ -r /sys/fs/cgroup/memory.current ]]; then
  CG_VERSION=2
elif [[ -r /sys/fs/cgroup/memory/memory.usage_in_bytes ]]; then
  CG_VERSION=1
fi

CG_CPU_V1=""
for f in /sys/fs/cgroup/cpuacct/cpuacct.usage /sys/fs/cgroup/cpu,cpuacct/cpuacct.usage; do
  [[ -r "$f" ]] && CG_CPU_V1="$f" && break
done

# Prints container CPU time used so far, in microseconds ("" if unknown).
cg_cpu_usec() {
  if [[ ${CG_VERSION} == 2 ]]; then
    awk '/^usage_usec/ {print $2}' /sys/fs/cgroup/cpu.stat 2>/dev/null
  elif [[ -n ${CG_CPU_V1} ]]; then
    echo $(( $(cat "${CG_CPU_V1}") / 1000 ))
  fi
}

# Prints "used_mb rss_mb cache_mb limit_mb peak_mb" for the container
# (0 where unknown; limit 0 means no limit).
cg_memory() {
  local used=0 rss=0 cache=0 limit=0 peak=0 v
  if [[ ${CG_VERSION} == 2 ]]; then
    used=$(cat /sys/fs/cgroup/memory.current)
    read -r rss cache < <(awk '$1=="anon"{a=$2} $1=="file"{f=$2} END{print a+0, f+0}' /sys/fs/cgroup/memory.stat)
    v=$(cat /sys/fs/cgroup/memory.max 2>/dev/null); [[ ${v} =~ ^[0-9]+$ ]] && limit=${v}
    v=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null); [[ ${v} =~ ^[0-9]+$ ]] && peak=${v}
  elif [[ ${CG_VERSION} == 1 ]]; then
    used=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes)
    read -r rss cache < <(awk '$1=="total_rss"{a=$2} $1=="total_cache"{f=$2} END{print a+0, f+0}' /sys/fs/cgroup/memory/memory.stat)
    v=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes 2>/dev/null); [[ ${v} =~ ^[0-9]+$ ]] && limit=${v}
    v=$(cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null); [[ ${v} =~ ^[0-9]+$ ]] && peak=${v}
  fi
  # A "no limit" value is about 2^63: report it as 0.
  (( limit > 1125899906842624 )) && limit=0
  echo $(( used / 1048576 )) $(( rss / 1048576 )) $(( cache / 1048576 )) $(( limit / 1048576 )) $(( peak / 1048576 ))
}

# Prints "iowait_ticks total_ticks" from /proc/stat (host-wide).
cpu_ticks() {
  awk '/^cpu / {t=0; for (i=2;i<=NF;i++) t+=$i; print $6, t; exit}' /proc/stat
}

# Prints "rx_bytes tx_bytes" summed over all non-loopback interfaces.
net_bytes() {
  sed 's/:/ /' /proc/net/dev | awk 'NR>2 && $1!="lo" {rx+=$2; tx+=$10} END{print rx+0, tx+0}'
}

# Prints "read_bytes write_bytes" summed over whole NVMe / xvd block devices.
disk_bytes() {
  awk '$3 ~ /^(nvme[0-9]+n[0-9]+|xvd[a-z]+)$/ {r+=$6; w+=$10} END{print r*512, w*512}' /proc/diskstats
}

# Prints "swap_used_mb swap_total_mb" for the host (the container sees the
# host's swap).
swap_host() {
  awk '/^SwapTotal:/ {t=$2} /^SwapFree:/ {f=$2} END {printf "%d %d\n", (t-f)/1024, t/1024}' /proc/meminfo
}

# Prints "pswpin_bytes pswpout_bytes": cumulative swap traffic since boot.
PAGE_SIZE=$(getconf PAGESIZE 2>/dev/null || echo 4096)
swap_io_bytes() {
  awk -v ps="${PAGE_SIZE}" '$1=="pswpin" {i=$2} $1=="pswpout" {o=$2} END {printf "%.0f %.0f\n", i*ps, o*ps}' /proc/vmstat
}

# Prints the container's own swap use in MB, or -1 if the kernel doesn't
# account for it (swap accounting is often off on ECS-optimized AMIs).
cg_swap_mb() {
  local v=""
  if [[ ${CG_VERSION} == 2 && -r /sys/fs/cgroup/memory.swap.current ]]; then
    v=$(cat /sys/fs/cgroup/memory.swap.current)
  elif [[ ${CG_VERSION} == 1 && -r /sys/fs/cgroup/memory/memory.stat ]]; then
    v=$(awk '$1=="total_swap" {print $2}' /sys/fs/cgroup/memory/memory.stat)
  fi
  if [[ ${v} =~ ^[0-9]+$ ]]; then echo $(( v / 1048576 )); else echo -1; fi
}

# Prints "gdal_count gdal_rss_sum_mb gdal_rss_max_mb aws_count tools". The
# gdal_* values cover every process named gdal* (gdalwarp, gdal_translate,
# gdaladdo, gdalbuildvrt, gdalinfo, ...). tools is a "name:count,..." breakdown,
# or "-" if there are none.
proc_stats() {
  # Read through cat, not as awk arguments: a process can exit between the
  # glob expanding and the file being opened, and mawk then aborts without
  # running END, which would log a count of 0. cat skips missing files.
  cat /proc/[0-9]*/status 2>/dev/null | awk '
    /^Name:/  { n=$2; if (n=="aws") a++ }
    /^VmRSS:/ { if (n ~ /^gdal/) { c++; s+=$2; if ($2>m) m=$2; cnt[n]++ } }
    END {
      k = 0
      for (name in cnt) names[++k] = name
      for (i=1; i<=k; i++) for (j=i+1; j<=k; j++)
        if (names[j] < names[i]) { t=names[i]; names[i]=names[j]; names[j]=t }
      tools = ""
      for (i=1; i<=k; i++) tools = tools (i>1 ? "," : "") names[i] ":" cnt[names[i]]
      if (tools == "") tools = "-"
      printf "%d %d %d %d %s\n", c, s/1024, m/1024, a, tools
    }
  '
}

# --- state for deltas and peaks ----------------------------------------------
now_ns() { date +%s%N; }
START_S=$(date +%s)
prev_ns=$(now_ns)
prev_cpu_usec=$(cg_cpu_usec)
read -r prev_io prev_tot < <(cpu_ticks)
read -r prev_rx prev_tx < <(net_bytes)
read -r prev_dr prev_dw < <(disk_bytes)
read -r prev_si prev_so < <(swap_io_bytes)

peak_cpu_x10=0 peak_rss=0 peak_used=0 peak_gdal_max=0 peak_gdal_n=0
peak_rx=0 peak_tx=0 peak_dw=0 peak_dr=0 min_free=-1 last_peak_cg=0
peak_swap=0 peak_cg_swap=0 peak_swin=0 peak_swout=0

summary() {
  log "summary: peak_cpu=$(awk -v x=${peak_cpu_x10} 'BEGIN{printf "%.1f", x/10}')/${NCPU} peak_rss=${peak_rss}MB peak_used=${peak_used}MB cgroup_peak=${last_peak_cg}MB peak_gdal_n=${peak_gdal_n} peak_gdal_rss_single=${peak_gdal_max}MB peak_net_rx=${peak_rx}MB/s peak_net_tx=${peak_tx}MB/s peak_disk_read=${peak_dr}MB/s peak_disk_write=${peak_dw}MB/s min_tmp_free=${min_free}MB peak_swap_used=${peak_swap}MB peak_container_swap=${peak_cg_swap}MB peak_swap_in=${peak_swin}MB/s peak_swap_out=${peak_swout}MB/s"
}

SLEEP_PID=""
on_exit() {
  [[ -n ${SLEEP_PID} ]] && kill "${SLEEP_PID}" 2>/dev/null
  summary
  exit 0
}
trap on_exit TERM INT

# EC2 gives the instance type as the machine's product name. (Very old types,
# like m4, say "HVM domU" instead.)
instance_type=$(cat /sys/class/dmi/id/product_name 2>/dev/null)
log "started: interval=${INTERVAL}s vcpus=${NCPU} cgroup=v${CG_VERSION:-unknown} instance=${instance_type:-unknown}"

while true; do
  # Sample more often in the first minute, so short jobs are covered too
  delay=${INTERVAL}
  (( $(date +%s) - START_S < 60 && delay > 5 )) && delay=5
  sleep "${delay}" &
  SLEEP_PID=$!
  wait "${SLEEP_PID}"
  SLEEP_PID=""

  now=$(now_ns)
  dt_ns=$(( now - prev_ns ))
  (( dt_ns <= 0 )) && continue
  dt_ms=$(( dt_ns / 1000000 ))

  # CPU: cores busy over the interval, in tenths of a core.
  cpu_x10=0
  cpu_usec=$(cg_cpu_usec)
  if [[ -n ${cpu_usec} && -n ${prev_cpu_usec} ]]; then
    cpu_x10=$(( (cpu_usec - prev_cpu_usec) * 10 * 1000 / dt_ns ))
  fi
  prev_cpu_usec=${cpu_usec}
  read -r io tot < <(cpu_ticks)
  iowait_pct=0
  (( tot > prev_tot )) && iowait_pct=$(( (io - prev_io) * 100 / (tot - prev_tot) ))
  prev_io=${io}; prev_tot=${tot}

  read -r used rss cache limit cg_peak < <(cg_memory)
  read -r gdal_n gdal_sum gdal_max aws_n gdal_tools < <(proc_stats)

  read -r rx tx < <(net_bytes)
  read -r dr dw < <(disk_bytes)
  rx_mbs=$(( (rx - prev_rx) * 1000 / dt_ms / 1048576 ))
  tx_mbs=$(( (tx - prev_tx) * 1000 / dt_ms / 1048576 ))
  dr_mbs=$(( (dr - prev_dr) * 1000 / dt_ms / 1048576 ))
  dw_mbs=$(( (dw - prev_dw) * 1000 / dt_ms / 1048576 ))
  prev_rx=${rx}; prev_tx=${tx}; prev_dr=${dr}; prev_dw=${dw}
  prev_ns=${now}

  read -r swap_used swap_total < <(swap_host)
  read -r si so < <(swap_io_bytes)
  swin_mbs=$(( (si - prev_si) * 1000 / dt_ms / 1048576 ))
  swout_mbs=$(( (so - prev_so) * 1000 / dt_ms / 1048576 ))
  prev_si=${si}; prev_so=${so}
  cg_swap=$(cg_swap_mb)

  read -r tmp_used tmp_free < <(df -Pm /tmp | awk 'NR==2 {print $3, $4}')

  # peaks
  (( cpu_x10 > peak_cpu_x10 )) && peak_cpu_x10=${cpu_x10}
  (( rss > peak_rss )) && peak_rss=${rss}
  (( used > peak_used )) && peak_used=${used}
  (( cg_peak > last_peak_cg )) && last_peak_cg=${cg_peak}
  (( gdal_max > peak_gdal_max )) && peak_gdal_max=${gdal_max}
  (( gdal_n > peak_gdal_n )) && peak_gdal_n=${gdal_n}
  (( rx_mbs > peak_rx )) && peak_rx=${rx_mbs}
  (( tx_mbs > peak_tx )) && peak_tx=${tx_mbs}
  (( dr_mbs > peak_dr )) && peak_dr=${dr_mbs}
  (( dw_mbs > peak_dw )) && peak_dw=${dw_mbs}
  (( swap_used > peak_swap )) && peak_swap=${swap_used}
  (( cg_swap > peak_cg_swap )) && peak_cg_swap=${cg_swap}
  (( swin_mbs > peak_swin )) && peak_swin=${swin_mbs}
  (( swout_mbs > peak_swout )) && peak_swout=${swout_mbs}
  if [[ -n ${tmp_free} ]] && { (( min_free < 0 )) || (( tmp_free < min_free )); }; then
    min_free=${tmp_free}
  fi

  elapsed=$(( $(date +%s) - START_S ))
  line=$(awk -v el="${elapsed}" -v cpu="${cpu_x10}" -v ncpu="${NCPU}" -v iow="${iowait_pct}" \
    -v rss="${rss}" -v cache="${cache}" -v used="${used}" -v limit="${limit}" -v pk="${cg_peak}" \
    -v wn="${gdal_n}" -v ws="${gdal_sum}" -v wm="${gdal_max}" -v wt="${gdal_tools}" -v an="${aws_n}" \
    -v tu="${tmp_used}" -v tf="${tmp_free}" \
    -v rx="${rx_mbs}" -v tx="${tx_mbs}" -v dr="${dr_mbs}" -v dw="${dw_mbs}" \
    -v su="${swap_used}" -v st="${swap_total}" -v si="${swin_mbs}" -v so="${swout_mbs}" -v cs="${cg_swap}" 'BEGIN {
      printf "t=%02d:%02d:%02d cpu=%.1f/%d (%d%%) iowait=%d%% | mem: rss=%.1fG cache=%.1fG used=%.1fG",
        el/3600, (el%3600)/60, el%60, cpu/10, ncpu, cpu/10/ncpu*100, iow, rss/1024, cache/1024, used/1024
      if (limit > 0) printf " limit=%.1fG", limit/1024
      if (pk > 0)    printf " cgroup_peak=%.1fG", pk/1024
      printf " | gdal: n=%d rss_sum=%.1fG rss_max=%.1fG tools=%s | aws=%d | /tmp: used=%.0fG free=%.0fG | net: rx=%dMB/s tx=%dMB/s | disk: read=%dMB/s write=%dMB/s",
        wn, ws/1024, wm/1024, wt, an, tu/1024, tf/1024, rx, tx, dr, dw
      if (st > 0) {
        printf " | swap: used=%.1fG/%.1fG in=%dMB/s out=%dMB/s", su/1024, st/1024, si, so
        if (cs >= 0) printf " container=%.1fG", cs/1024
      } else {
        printf " | swap: none"
      }
    }')
  log "${line}"
done
