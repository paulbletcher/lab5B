#!/usr/bin/env python3
"""Phase 7: summarise one load-test step into evidence/phase7/steps/<label>_results.txt.

Host-side (plain Python 3, standard library only). Reads:
  - the generator's output (<label>_generator.txt): rows, files, elapsed and
    the "achieved N events/s" line it prints at the end of a --rate run;
  - the step query's output (<label>_sql.txt, sql/checks/phase7_load.sql):
    its "KV name value" lines;
  - the job's log (a copy of /opt/kloudkart/checkpoints/logs/stream_job.log):
    the "batch N: ..." lines of the step's batches (first_batch..last_batch
    from the SQL), only lines at or after --log-since, for the time split;
  - the docker stats sampler's CSV (scripts/stats_sampler.sh), between
    --t-start and --t-end;
  - Mailpit's message list (GET /api/v1/messages), messages created between
    --t-start and --cleared-at.
Writes the figures, the arithmetic, and the verdict by the Phase 7 rules:
  BROKEN          steady p95 >= 30 s, or last-minute p95 >= 30 s, or the
                  backlog did not clear within 300 s after the step, or the
                  job exited / a batch failed (--job-ok no, or an ERROR line
                  in the job log during the step)
  GENERATOR LIMIT achieved < 90 % of asked while the pipeline was OK
  OK              otherwise
Percentiles of the sampler's figures are linear-interpolated (as PostgreSQL's
percentile_cont).

Example:
  python scripts/phase7_step_summary.py --label x10 --asked 264 \
      --t-start 2026-12-20T21:00:00Z --t-end 2026-12-20T21:04:02Z \
      --steady-end 2026-12-20T21:04:02Z --cleared-at 2026-12-20T21:04:10Z \
      --job-ok yes --log evidence/phase7/job_log.txt --log-since 2026-12-20T20:40:00Z
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import statistics
import sys
import urllib.request
from pathlib import Path

STEPS = Path("evidence/phase7/steps")
NAMES = {"spark": "lab5b-spark-1", "db": "kloudkart_analytics", "gen": "kloudkart_gen",
         "alert": "kloudkart_alert"}
BATCH_RE = re.compile(
    r"^(?P<ts>\S+)Z INFO kloudkart\.stream: batch (?P<id>\d+): (?P<files>\d+) file\(s\), "
    r"(?P<rows>\d+) rows read .*?batch took (?P<took>[\d.]+)s; split ms: driver (?P<driver>\d+), "
    r"write (?P<write>\d+), recount (?P<recount>\d+), metrics\+commit (?P<mc>\d+)")
UNIT = {"B": 1 / 1048576, "KiB": 1 / 1024, "kB": 1000 / 1048576, "MiB": 1.0, "MB": 1e6 / 1048576,
        "GiB": 1024.0, "GB": 1e9 / 1048576}


def ts(text: str) -> dt.datetime:
    text = text.strip().replace(" ", "T")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    elif re.search(r"[+-]\d\d$", text):
        text += ":00"
    return dt.datetime.fromisoformat(text).astimezone(dt.timezone.utc)


def pct(values: list[float], q: float) -> float:
    """Linear interpolation between closest ranks, as percentile_cont."""
    v = sorted(values)
    if not v:
        return float("nan")
    k = (len(v) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def mib(text: str) -> float:
    m = re.match(r"^([\d.]+)\s*([A-Za-z]+)$", text.strip())
    return float(m.group(1)) * UNIT[m.group(2)]


def read_generator(path: Path) -> dict:
    text = path.read_text(encoding="ascii", errors="replace")
    out = {}
    m = re.search(r"achieved ([\d,]+) events/s against a target of (\S+), over ([\d,.]+)s", text)
    if m:
        out["achieved"] = int(m.group(1).replace(",", ""))
        out["elapsed_s"] = float(m.group(3).replace(",", ""))
    m = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", text)
    if m:
        out["files"], out["rows"] = int(m.group(1)), int(m.group(2))
    return out


def read_kv(path: Path) -> dict:
    kv = {}
    for line in path.read_text(encoding="ascii", errors="replace").splitlines():
        if line.startswith("KV "):
            parts = line.split(maxsplit=2)
            kv[parts[1]] = parts[2] if len(parts) > 2 else ""
    return kv


def read_batches(path: Path, since: dt.datetime, first: int, last: int) -> tuple[list[dict], list[str]]:
    batches, errors = [], []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        head = line.split(" ", 1)[0]
        if not head.endswith("Z") or len(head) < 20:
            continue
        try:
            when = ts(head)
        except ValueError:
            continue
        if when < since:
            continue
        if " ERROR " in line:
            errors.append(line)
        m = BATCH_RE.match(line)
        if m and first <= int(m.group("id")) <= last:
            batches.append({k: (float(v) if k not in ("ts",) else v) for k, v in m.groupdict().items()})
    return batches, errors


def read_stats(path: Path, start: dt.datetime, end: dt.datetime) -> dict:
    rows = {}
    for line in path.read_text(encoding="ascii").splitlines()[1:]:
        parts = line.split(",")
        if len(parts) != 5:
            continue
        when = ts(parts[0])
        if not start <= when <= end:
            continue
        rows.setdefault(parts[1], []).append((float(parts[2]), mib(parts[3])))
    return rows


def mailpit(url: str, start: dt.datetime, end: dt.datetime) -> list[tuple[str, str]]:
    with urllib.request.urlopen(url, timeout=10) as r:
        data = json.load(r)
    out = []
    for m in data.get("messages", []):
        when = ts(m["Created"])
        if start <= when <= end:
            out.append((when.strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z", m["Subject"]))
    return sorted(out)


def fmt(x: float, nd: int = 2) -> str:
    return "n/a" if x != x else f"{x:.{nd}f}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--label", required=True)
    ap.add_argument("--asked", type=float, required=True)
    ap.add_argument("--flash", action="store_true")
    ap.add_argument("--t-start", required=True)
    ap.add_argument("--t-end", required=True)
    ap.add_argument("--steady-end", required=True)
    ap.add_argument("--cleared-at", default="",
                    help="when status.py first showed nothing waiting after the step; empty = never")
    ap.add_argument("--job-ok", choices=["yes", "no"], required=True)
    ap.add_argument("--log", type=Path, required=True)
    ap.add_argument("--log-since", required=True)
    ap.add_argument("--stats", type=Path, default=Path("evidence/phase7/docker_stats.csv"))
    ap.add_argument("--mailpit", default="http://localhost:8025/api/v1/messages")
    ap.add_argument("--note", action="append", default=[])
    a = ap.parse_args()

    # The timeline's times are whole seconds (date -u); a window's end is the
    # END of its second, as in sql/checks/phase7_load.sql.
    t_start, t_end = ts(a.t_start), ts(a.t_end) + dt.timedelta(seconds=1)
    cleared = ts(a.cleared_at) if a.cleared_at else None
    gen = read_generator(STEPS / f"{a.label}_generator.txt")
    kv = read_kv(STEPS / f"{a.label}_sql.txt")
    first, last = int(kv.get("first_batch") or -1), int(kv.get("last_batch") or -2)
    batches, errors = read_batches(a.log, ts(a.log_since), first, last)
    step_errors = [e for e in errors if t_start <= ts(e.split(" ", 1)[0]) <= (cleared or t_end)]
    stats = read_stats(a.stats, t_start, t_end)
    mail_end = cleared or (t_end + dt.timedelta(minutes=5))
    mails = mailpit(a.mailpit, t_start, mail_end)

    L = []
    w = L.append
    w(f"== {a.label}: summary (scripts/phase7_step_summary.py)")
    w(f"window: {a.t_start} to the end of {a.t_end} = {(t_end - t_start).total_seconds():.0f} s; "
      f"steady window from start + 30 s to {a.steady_end}")
    w("")
    w("-- generator (from %s_generator.txt)" % a.label)
    w(f"asked rate:              {a.asked:g} events/s" + ("  [--flash-sale]" if a.flash else ""))
    w(f"rows, files written:     {gen.get('rows')} rows, {gen.get('files')} files, "
      f"over {gen.get('elapsed_s')} s")
    ach = gen.get("achieved")
    w(f"achieved (reported):     {ach} events/s")
    if gen.get("rows") and gen.get("elapsed_s"):
        w(f"achieved (rows / s):     {gen['rows']} / {gen['elapsed_s']} = "
          f"{gen['rows'] / gen['elapsed_s']:.2f} events/s")
        w(f"rows per file:           {gen['rows']} / {gen['files']} = {gen['rows'] / gen['files']:.1f}")
    ach_pct = 100.0 * ach / a.asked if ach is not None else float("nan")
    w(f"achieved / asked:        {ach} / {a.asked:g} = {fmt(ach_pct, 1)} %")
    w("")
    w("-- pipeline (from %s_sql.txt, KV lines)" % a.label)
    w(f"files, rows landed in window (first commit): {kv.get('files_landed')} files, "
      f"{kv.get('rows_landed')} rows (generator: {gen.get('files')} files, {gen.get('rows')} rows)")
    w(f"throughput:              {kv.get('throughput_rows')} rows read by batches committed "
      f"in the window / {(t_end - t_start).total_seconds():.0f} s = {kv.get('throughput_rows_per_s')} rows/s")
    w(f"steady per file:         {kv.get('steady_files')} files; p50 {kv.get('steady_p50_s')} s, "
      f"p95 {kv.get('steady_p95_s')} s, max {kv.get('steady_max_s')} s; "
      f"{kv.get('steady_files_30s_or_more')} at 30 s or more")
    w(f"last minute per file:    {kv.get('last_minute_files')} files; p95 {kv.get('last_minute_p95_s')} s")
    w(f"batches:                 {kv.get('batches')} (batch {first} to {last})")
    w(f"files per batch:         median {kv.get('files_per_batch_median')}, max {kv.get('files_per_batch_max')}")
    w(f"rows per batch:          median {kv.get('rows_per_batch_median')}, max {kv.get('rows_per_batch_max')}")
    w(f"batch duration:          p50 {kv.get('batch_p50_s')} s, p95 {kv.get('batch_p95_s')} s, "
      f"max {kv.get('batch_max_s')} s (committed_at - batch_started_at)")
    if "catchup_batch" in kv:
        w(f"catch-up first batch:    batch {kv.get('catchup_batch')}, {kv.get('catchup_files')} files, "
          f"{kv.get('catchup_rows')} rows, {kv.get('catchup_duration_s')} s "
          f"(started {kv.get('catchup_started_at')}, committed {kv.get('catchup_committed_at')}; "
          f"restart to commit {kv.get('catchup_restart_to_commit_s')} s)")
        w(f"recovery:                first minute of files (landing time, 5 s steps from the restart) "
          f"with p95 < 10 s starts {kv.get('recovered_window_start_after_restart_s')} s and ends "
          f"{kv.get('recovered_window_end_after_restart_s')} s after the restart (p95 "
          f"{kv.get('recovered_window_p95_s')} s)")
        w(f"final minute of the step: p95 {kv.get('final_minute_p95_s')} s")
    w("")
    w(f"-- time split (job log, batches {first} to {last}, lines at or after {a.log_since})")
    w(f"batch lines found:       {len(batches)}")
    if batches:
        for key, name in (("driver", "driver (read + collect + assemble + first_copies)"),
                          ("write", "write (stage + COPY + inserts)"),
                          ("recount", "recount (count + scoreboard)"),
                          ("mc", "metrics + commit"),
                          ("took", "batch took (s, from the log)")):
            vals = [b[key] for b in batches]
            unit = "s" if key == "took" else "ms"
            w(f"{name:<52} median {statistics.median(vals):.1f} {unit}, max {max(vals):.1f} {unit}")
        big = max(batches, key=lambda b: b["rows"])
        w(f"largest batch in the log: batch {int(big['id'])}: {int(big['files'])} files, {int(big['rows'])} rows, "
          f"took {big['took']} s; split ms: driver {int(big['driver'])}, write {int(big['write'])}, "
          f"recount {int(big['recount'])}, metrics+commit {int(big['mc'])}")
    w("")
    w(f"-- resources (docker_stats.csv, samples from {a.t_start} to the end of {a.t_end}; CPU 100 = one CPU)")
    for role in ("spark", "gen", "db", "alert"):
        rows = stats.get(NAMES[role], [])
        if not rows:
            w(f"{role:<6} ({NAMES[role]}): no samples")
            continue
        cpu = [r[0] for r in rows]
        mem = [r[1] for r in rows]
        w(f"{role:<6} ({NAMES[role]}): {len(rows)} samples; CPU median {statistics.median(cpu):.2f} %, "
          f"p95 {pct(cpu, 0.95):.2f} %, max {max(cpu):.2f} %; memory median {statistics.median(mem):.1f} MiB, "
          f"max {max(mem):.1f} MiB")
    w("")
    w(f"-- alert emails (Mailpit, created {a.t_start} to {mail_end.strftime('%Y-%m-%dT%H:%M:%SZ')})")
    w(f"messages: {len(mails)}")
    for when, subject in mails:
        w(f"  {when}  {subject}")
    w("")
    w("-- verdict")
    reasons = []
    sp95 = float(kv.get("steady_p95_s") or "nan")
    lp95 = float(kv.get("last_minute_p95_s") or "nan")
    if sp95 >= 30:
        reasons.append(f"steady p95 {sp95} s >= 30 s")
    if lp95 >= 30:
        reasons.append(f"last-minute p95 {lp95} s >= 30 s")
    if cleared is None:
        reasons.append("backlog did not clear within 300 s after the step")
    else:
        clear_s = (cleared - ts(a.t_end)).total_seconds()
        w(f"backlog cleared:         {a.cleared_at}, {clear_s:.0f} s after the generator ended")
        if clear_s > 300:
            reasons.append(f"backlog took {clear_s:.0f} s (> 300 s) to clear")
    if a.job_ok == "no":
        reasons.append("the job exited or a batch failed")
    if step_errors:
        reasons.append(f"{len(step_errors)} ERROR line(s) in the job log during the step")
    if reasons:
        verdict = "BROKEN: " + "; ".join(reasons)
    elif ach is not None and ach < 0.9 * a.asked:
        verdict = f"GENERATOR LIMIT: achieved {ach} < 90 % of {a.asked:g} ({0.9 * a.asked:.1f})"
    else:
        verdict = (f"OK: steady p95 {sp95} s and last-minute p95 {lp95} s under 30 s, backlog cleared, "
                   f"job ran, achieved {fmt(ach_pct, 1)} % of asked")
    w(f"VERDICT {a.label}: {verdict}")
    for n in a.note:
        w(f"note: {n}")

    out = STEPS / f"{a.label}_results.txt"
    with out.open("a", encoding="ascii", newline="\n") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))
    return 0


if __name__ == "__main__":
    sys.exit(main())
