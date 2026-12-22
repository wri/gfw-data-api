#!/bin/bash
#
# Helpers for logging resource usage from a job script. Source this file, then
# call start_monitor near the top of the script:
#
#   . _monitor_helpers.sh
#   start_monitor
#
# start_monitor runs _monitor_resources.sh in the background (see that script
# for what it logs) and arranges for it to be stopped, and its final summary
# line printed, when the calling script exits, however it exits.
#
# MONITOR_INTERVAL_SECONDS sets the interval in seconds (default 30); 0
# disables monitoring.
#
# Note: this sets an EXIT trap in the calling script, so a script that needs
# its own EXIT trap should call stop_monitor from it instead of using
# start_monitor's trap.

MONITOR_PID=""

stop_monitor() {
  if [[ -n "${MONITOR_PID}" ]]; then
    kill "${MONITOR_PID}" 2>/dev/null || true
    wait "${MONITOR_PID}" 2>/dev/null || true
    MONITOR_PID=""
  fi
}

start_monitor() {
  local interval="${MONITOR_INTERVAL_SECONDS:-30}"
  if (( interval > 0 )); then
    _monitor_resources.sh "${interval}" &
    MONITOR_PID=$!
    trap stop_monitor EXIT
  fi
}
