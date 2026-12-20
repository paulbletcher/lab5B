#!/usr/bin/env bash
# Phase 7: run one step of the load ladder, with the job already running.
#
#   bash scripts/run_load_step.sh LABEL RATE MINUTES [--flash-sale]
#
# 1. Checks free disk on the landing volume; under 3 GB it stops (exit 3).
# 2. Writes the step's start to evidence/phase7/steps/timeline.txt (host
#    clock, UTC), runs the generator in a container of its own,
#    kloudkart_gen (cohort load_LABEL, --rate RATE, MINUTES), its output to
#    steps/LABEL_generator.txt, then writes the end and the exit code.
# 3. Waits until status.py shows nothing waiting, at most 300 s
#    (scripts/wait_drained.sh, output steps/LABEL_drain.txt), then 30 s idle.
# Exit code: 0 drained; 1 not drained in 300 s; 2 the generator failed;
# 3 not enough disk.
# The x3 step (with the catch-up test) is run by hand instead: see README,
# "Load test".
set -u
label="${1:?label}"; rate="${2:?rate}"; minutes="${3:?minutes}"; flash="${4:-}"
steps=evidence/phase7/steps
tl=$steps/timeline.txt

avail_kb=$(MSYS_NO_PATHCONV=1 docker compose exec -T spark df -Pk /opt/kloudkart/landing | awk 'NR==2 {print $4}')
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: free disk on the landing volume before the step: $avail_kb KiB" >> "$tl"
if [ "${avail_kb:-0}" -lt $((3 * 1024 * 1024)) ]; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: STOP: free disk under 3 GB" >> "$tl"
    exit 3
fi

echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: START generator (cohort load_$label, --rate $rate $flash --minutes $minutes, container kloudkart_gen)" >> "$tl"
MSYS_NO_PATHCONV=1 docker compose run --rm -T --name kloudkart_gen spark sh -c \
    "python3 /opt/kloudkart/event_generator.py --cohort load_$label --out /opt/kloudkart/landing --rate $rate $flash --minutes $minutes 2>&1" \
    > "$steps/${label}_generator.txt"
code=$?
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: END generator, exit code $code" >> "$tl"
[ "$code" -eq 0 ] || exit 2

bash scripts/wait_drained.sh 300 > "$steps/${label}_drain.txt"
drained=$?
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: $(tail -n 1 "$steps/${label}_drain.txt")" >> "$tl"
sleep 30
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $label: 30 s idle done" >> "$tl"
exit $drained
