#!/usr/bin/env python3
r"""
bench_clean.py - how fast ONE Python process on ONE core cleans the feed.

Phase 7 asks whether Spark is justified at this volume (ADR-004). The simpler
design it is compared with is a single Python process that polls the landing
folder, applies the same settle rule, cleans each line with the same code and
writes each batch in the same one transaction. This script measures that
design's per-line Python cost: the same work the job's UDF and driver do,
without Spark:

  split_file_lines   (common.batch; what the UDF does to a whole file)
  clean_line         (common.cleaning; the UDF, once per line)
  header lines dropped, rows built as assemble_batch builds them
  first_copies       (common.batch; the driver, once per batch)

Reading the files from disk is done BEFORE the clock starts, so the figure is
CPU time for cleaning only. The database write is not here: its cost per row
comes from the job's own time split in the load test.

It reads data lines (header lines are cleaned too but not counted as data)
from the landing folder, files in sequence order, until --max-lines data lines
(default 50,000), and treats them as ONE batch. The process is pinned to one
CPU (os.sched_setaffinity), and the run is repeated --repeats times (default
3). For each repeat it prints lines, seconds and lines per second, then the
median.

Read-only: it only reads files. No database, no network.

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/bench_clean.py --last-seq 401

Options: --landing PATH (default $LANDING_DIR, else /opt/kloudkart/landing),
--max-lines N, --repeats N, --last-seq N (read only files whose sequence
number is at most N; the load test's files come after Phase 6's cohort_1
files, events_000002 to events_000401, so --last-seq 401 keeps the benchmark
on cohort_1), -v.

Exit codes: 0 done; 2 could not run (no landing folder, no files, an
unexpected error).
"""

from __future__ import annotations

import argparse
import logging
import os
import statistics
import sys
import time
from pathlib import Path

# Make jobs/ importable, so "common.*" resolves when the file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.batch import file_order_key, file_sequence, first_copies, split_file_lines  # noqa: E402
from common.cleaning import KIND_HEADER, RESULT_KEYS, clean_line  # noqa: E402

log = logging.getLogger("bench_clean")

EXIT_OK = 0
EXIT_CANNOT_RUN = 2


class CannotRun(Exception):
    """Nothing to measure: the reason is logged and the exit code is 2."""


def load_files(landing: Path, last_seq: int | None) -> list[tuple[str, str]]:
    """(path, text) of every generator file in landing/, in sequence order,
    optionally only up to sequence number last_seq. Read before timing."""
    if not landing.is_dir():
        raise CannotRun(f"landing folder {landing} does not exist")
    paths = []
    for entry in os.scandir(landing):
        if not entry.is_file(follow_symlinks=False) or entry.name.startswith("."):
            continue
        seq = file_sequence(entry.name)
        if seq is None or (last_seq is not None and seq > last_seq):
            continue
        paths.append(entry.path)
    paths.sort(key=file_order_key)
    if not paths:
        raise CannotRun(f"no generator files in {landing}"
                        + (f" with sequence <= {last_seq}" if last_seq is not None else ""))
    return [(p, Path(p).read_text(encoding="utf-8")) for p in paths]


def clean_batch(files: list[tuple[str, str]], max_lines: int) -> tuple[int, int, int, int]:
    """The timed work: split, clean, build rows, first_copies, over the
    files in order until max_lines data lines. Returns (data lines, all lines
    cleaned, files touched, rows kept by first_copies)."""
    rows: list[dict] = []
    all_lines = 0
    files_used = 0
    for path, text in files:
        if len(rows) >= max_lines:
            break
        files_used += 1
        for line_no, raw in enumerate(split_file_lines(text), start=1):
            if len(rows) >= max_lines:
                break
            result = clean_line(raw)
            all_lines += 1
            if result["kind"] == KIND_HEADER:
                continue
            row = {key: result[key] for key in RESULT_KEYS}
            row.update(line_no=line_no, raw_line=raw, source_file=path)
            rows.append(row)
    kept, _duplicates = first_copies(rows)
    return len(rows), all_lines, files_used, len(kept)


def pin_to_one_cpu() -> int | None:
    """Run on one CPU only. Returns the CPU number, or None where the OS
    can't pin (not Linux); then it is still one single-threaded process."""
    if not hasattr(os, "sched_setaffinity"):
        return None
    cpu = min(os.sched_getaffinity(0))
    os.sched_setaffinity(0, {cpu})
    return cpu


def run(landing: Path, max_lines: int, repeats: int, last_seq: int | None) -> str:
    cpu = pin_to_one_cpu()
    log.info("pinned to CPU %s", cpu if cpu is not None else "(not supported)")
    files = load_files(landing, last_seq)
    log.info("read %d file(s) into memory (not timed)", len(files))

    out = [f"landing folder:    {landing}",
           f"files available:   {len(files)} (sequence order"
           + (f", sequence <= {last_seq})" if last_seq is not None else ")"),
           f"max data lines:    {max_lines}",
           f"pinned to CPU:     {cpu if cpu is not None else 'not supported'}",
           f"python:            {sys.version.split()[0]}",
           "",
           "repeat  data_lines  all_lines  files  kept  seconds  lines_per_second"]
    seconds = []
    rates = []
    for i in range(1, repeats + 1):
        start = time.perf_counter()
        data_lines, all_lines, files_used, kept = clean_batch(files, max_lines)
        took = time.perf_counter() - start
        if data_lines == 0:
            raise CannotRun("the files hold no data lines")
        seconds.append(took)
        rates.append(data_lines / took)
        out.append(f"{i:>6}  {data_lines:>10}  {all_lines:>9}  {files_used:>5}  {kept:>4}  "
                   f"{took:>7.3f}  {data_lines / took:>16,.0f}")
    out += ["",
            f"median seconds:          {statistics.median(seconds):.3f}",
            f"median lines per second: {statistics.median(rates):,.0f} "
            f"(data lines / seconds, one process, one CPU)",
            f"median microseconds per data line: {1e6 / statistics.median(rates):.1f}"]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Time the feed's cleaning in one Python "
                                             "process on one CPU (read-only).")
    ap.add_argument("--landing", type=Path,
                    default=Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")),
                    help="the landing folder (default $LANDING_DIR, else /opt/kloudkart/landing)")
    ap.add_argument("--max-lines", type=int, default=50_000,
                    help="data lines to clean per repeat (default 50000)")
    ap.add_argument("--repeats", type=int, default=3, help="repeats (default 3)")
    ap.add_argument("--last-seq", type=int, default=None,
                    help="only files with sequence number <= N (default: all)")
    ap.add_argument("-v", "--verbose", action="store_true", help="more logging")
    args = ap.parse_args(argv)
    if args.max_lines < 1 or args.repeats < 1:
        ap.error("--max-lines and --repeats must be at least 1")

    handler = logging.StreamHandler(sys.stderr)
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime          # UTC timestamps
    handler.setFormatter(formatter)
    log.addHandler(handler)
    log.setLevel(logging.DEBUG if args.verbose else logging.INFO)

    start = time.monotonic()
    log.info("bench_clean started")
    try:
        report = run(args.landing, args.max_lines, args.repeats, args.last_seq)
    except CannotRun as exc:
        log.error("%s", exc)
        log.info("finished in %.1f s, exit code %d", time.monotonic() - start, EXIT_CANNOT_RUN)
        return EXIT_CANNOT_RUN
    except Exception:                          # unexpected: say where
        log.exception("unexpected error")
        return EXIT_CANNOT_RUN
    print(report)
    sys.stdout.flush()      # the report before the final log line in saved evidence
    log.info("finished in %.1f s, exit code %d", time.monotonic() - start, EXIT_OK)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
