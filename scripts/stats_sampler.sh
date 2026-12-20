#!/usr/bin/env bash
# Phase 7: sample `docker stats --no-stream` every INTERVAL seconds (default 5)
# into a CSV, one line per running container per sample:
#
#   utc,name,cpu_pct,mem_used,mem_limit
#   2026-12-20T20:40:05Z,lab5b-spark-1,1.02,780.1MiB,4GiB
#
# utc is the host clock (date -u) when the sample was asked for; docker stats
# itself takes about a second or two to answer. cpu_pct: 100 = one CPU. It
# records every running container (spark, db, the generator kloudkart_gen,
# the alert kloudkart_alert, mailpit), so a container that starts mid-test
# appears from its first sample. Runs until stopped (Ctrl-C or kill).
#
# From Git Bash at the repo root:
#   bash scripts/stats_sampler.sh evidence/phase7/docker_stats.csv 5
set -u
out="${1:?usage: stats_sampler.sh OUT_CSV [INTERVAL_S]}"
interval="${2:-5}"
[ -s "$out" ] || echo "utc,name,cpu_pct,mem_used,mem_limit" > "$out"
while true; do
    started=$(date +%s)
    ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null \
        | awk -F',' -v ts="$ts" '{ gsub(/%/, "", $2); split($3, m, " / ");
                                   print ts "," $1 "," $2 "," m[1] "," m[2] }' >> "$out"
    left=$(( started + interval - $(date +%s) ))
    [ "$left" -gt 0 ] && sleep "$left"
done
