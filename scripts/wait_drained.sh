#!/usr/bin/env bash
# Phase 7: wait until status.py shows nothing waiting (0 files in landing/ not
# settled yet AND 0 in ready/ not processed yet), checking every 5 s, for at
# most MAX_S seconds. Prints one line per check, then
#   DRAINED <utc>      (exit 0)   or   NOT DRAINED after <MAX_S> s (exit 1)
# The UTC time is the host clock at the check that first showed nothing
# waiting. Read-only (status.py only reads).
#
# From Git Bash at the repo root:
#   bash scripts/wait_drained.sh 300 >> evidence/phase7/steps/<label>_drain.txt
set -u
max_s="${1:-300}"
start=$(date +%s)
while true; do
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    out=$(MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 \
          /opt/kloudkart/jobs/tools/status.py 2>/dev/null)
    unsettled=$(printf '%s\n' "$out" | sed -n 's/^ *in landing\/, not settled yet: *\([0-9]*\).*/\1/p')
    unprocessed=$(printf '%s\n' "$out" | sed -n 's/^ *in ready\/, not processed yet: *\([0-9]*\).*/\1/p')
    verdict=$(printf '%s\n' "$out" | sed -n 's/^VERDICT: //p')
    echo "$now not settled ${unsettled:-?}, not processed ${unprocessed:-?}; $verdict"
    if [ "${unsettled:-x}" = "0" ] && [ "${unprocessed:-x}" = "0" ]; then
        echo "DRAINED $now"
        exit 0
    fi
    if [ $(( $(date +%s) - start )) -ge "$max_s" ]; then
        echo "NOT DRAINED after $max_s s"
        exit 1
    fi
    sleep 5
done
