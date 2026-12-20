#!/usr/bin/env python3
r"""
reconcile.py - check the landing feed against raw_events, quarantine and the
scoreboard: nothing lost, nothing counted twice.

The brief asks for the outage drill to be proven "with a reconciliation
against the feed". So this script opens the feed files itself and compares
every line with what the database holds. It deliberately does NOT re-run the
pipeline's cleaning (clean_line, first_copies, the category lookup): a bug
shared by the pipeline and its checker would pass unnoticed. Whether a line
SHOULD have been quarantined is the unit tests' job, not this script's. Nor
does it trust the pipeline's own counts on their own: every count in
pipeline_file_metrics is compared with the feed and with the table rows.

What it checks, and why each check exists:

  1. Nothing lost. Every data line of every finished file is in a table:
     its first field is an event_id in raw_events or quarantine, or, for a
     line with no usable ID, its exact text is a raw_line in quarantine.
     A line in neither place was silently dropped.
  2. Nothing twice. No event_id is in both raw_events and quarantine, and
     quarantine holds no event_id and no raw_line twice. The database's keys
     should already make this impossible; the script checks, not assumes.
  3. Nothing invented. Every table row comes from a file in the feed, and
     its event_id (or, without one, its raw line) is really in that file.
     Every pipeline_file_metrics row names a file in the feed.
  4. Every line read, and the per-file counts match the tables. Each
     committed attempt that read a file read all its data lines (a half-read
     file shows up here), and the rows inserted and quarantined, summed over
     the file's attempts, equal the table rows from that file. A file read
     twice (the outage drill's re-run reads it again, all duplicates) is
     fine and is listed.
  5. The scoreboard follows from raw_events (SQL, in the same snapshot):
     5a. every cell equals a fresh recount of the on-time raw_events rows of
         its minute, category and event type, in count AND in value
         (value_ghs, the sum of quantity * unit_price_ghs), and no recounted
         cell is missing (the same rule as RECOUNT_MINUTES in
         jobs/common/writer.py, but not the same query);
     5b. scoreboard total + too-late events = raw_events rows, so every
         stored event is either on the scoreboard or knowingly left off;
     5c. the too-late events recorded in pipeline_file_metrics = the
         too-late events found in raw_events.
     The late limit comes from LATE_THRESHOLD in jobs/common/config.py, so
     there is one source for the number.

Safe while the job and the generator run (during a drill). It reads the
database in ONE read-only REPEATABLE READ transaction, so every table is seen
at the same moment, and only then lists the feed. A file the snapshot shows
as finished (it has a pipeline_file_metrics row) is therefore already on
disk and complete. Files with no metrics row yet are listed as pending, with
their age, and their lines are not checked.

Read-only: it only SELECTs, and never changes the landing folder.

Runs inside the Spark container, which has Python, psycopg, the PG*
variables and the landing volume (Windows can't read the volume):

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py

Options: --landing PATH (default $LANDING_DIR, else /opt/kloudkart/landing)
and -v (more logging). The report goes to standard output, log lines to
standard error.

Exit codes:
    0  PASS: every check passed and no file is pending
    1  FAIL: at least one check failed (even if files are also pending)
    2  could not run: database unreachable, landing folder missing, or an
       unexpected error
    3  PASS SO FAR: every check passed, but some files are not processed
       yet; run it again once the job has caught up
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import logging
import os
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

# Make jobs/ importable, so "common.*" resolves when the file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# Only facts are imported, never pipeline logic: the generator's column names
# (to recognise header lines) and the late limit (one source for the number).
from common.cleaning import HEADER, HEADER_WITH_VARIANT  # noqa: E402
from common.config import LATE_THRESHOLD  # noqa: E402

log = logging.getLogger("reconcile")

EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_CANNOT_RUN = 2
EXIT_PASS_SO_FAR = 3

MAX_EXAMPLES = 10           # examples printed per failing check
CONNECT_TIMEOUT_S = 10
STATEMENT_TIMEOUT = "60s"


# ------------------------------------------------------------------ the SQL

# The snapshot's first query. In REPEATABLE READ the snapshot is taken at the
# first query, so the feed is listed only AFTER this has run: every file the
# snapshot shows as finished is then already on disk.
SNAPSHOT_TIME = "SELECT clock_timestamp()"

RAW_EVENTS = "SELECT event_id, source_file FROM raw_events"

QUARANTINE = "SELECT event_id, raw_line, source_file FROM quarantine"

# One row per file per committed batch attempt. A batch's metrics commit in
# the same transaction as its rows, so a file with a row here is finished.
FILE_METRICS = """
SELECT m.metric_id, m.stream_name, m.batch_id, f.source_file,
       f.rows_read, f.rows_inserted, f.rows_quarantined, f.rows_duplicate,
       f.rows_too_late
FROM pipeline_file_metrics f
JOIN pipeline_metrics m USING (metric_id)
ORDER BY m.metric_id, f.source_file
"""

# Committed batch attempts per stream, for the summary (a batch could in
# principle have no file rows, so this is not taken from FILE_METRICS).
BATCHES_BY_STREAM = """
SELECT stream_name, count(*) FROM pipeline_metrics GROUP BY stream_name
ORDER BY stream_name
"""

# 5a: the cells where the scoreboard and a fresh recount of on-time
# raw_events disagree, or where one side has a cell the other lacks. Same
# rule as RECOUNT_MINUTES in jobs/common/writer.py ("on time" is
# file_landed_at - event_time <= limit), over every minute at once, with the
# limit passed in from config.LATE_THRESHOLD. Minutes are cut in UTC (the
# session's time zone is set to UTC first), as the job cuts them. A cell
# differs if its count OR its value (sum of quantity * unit_price_ghs)
# differs. This recount is written here on purpose, not imported from the
# writer, so a bug in the job's query can't hide from the check.
SCOREBOARD_DIFF = """
WITH recount AS (
    SELECT date_trunc('minute', event_time) AS window_start, category, event_type,
           count(*) AS event_count, sum(quantity * unit_price_ghs) AS value_ghs
    FROM raw_events
    WHERE file_landed_at - event_time <= %(late)s
    GROUP BY 1, 2, 3
)
SELECT coalesce(s.window_start, r.window_start) AS window_start,
       coalesce(s.category, r.category)         AS category,
       coalesce(s.event_type, r.event_type)     AS event_type,
       s.event_count AS scoreboard_count,
       r.event_count AS recount_count,
       s.value_ghs   AS scoreboard_value,
       r.value_ghs   AS recount_value
FROM scoreboard s
FULL OUTER JOIN recount r
  ON r.window_start = s.window_start
 AND r.category     = s.category
 AND r.event_type   = s.event_type
WHERE s.event_count IS DISTINCT FROM r.event_count
   OR s.value_ghs   IS DISTINCT FROM r.value_ghs
ORDER BY 1, 2, 3
"""

# 5b and 5c: the scoreboard's size and total, the raw_events count, how many
# raw_events rows are too late for the scoreboard by the same rule, and how
# many too-late rows the per-file metrics recorded.
SCOREBOARD_TOTALS = """
SELECT (SELECT count(*) FROM scoreboard)                        AS cells,
       (SELECT coalesce(sum(event_count), 0) FROM scoreboard)   AS scoreboard_total,
       (SELECT count(*) FROM raw_events)                        AS raw_events_rows,
       (SELECT count(*) FROM raw_events
        WHERE file_landed_at - event_time > %(late)s)           AS too_late,
       (SELECT coalesce(sum(rows_too_late), 0)
        FROM pipeline_file_metrics)                             AS metrics_too_late
"""

# For the summary: the scoreboard's value per event type (purchase = revenue,
# add_to_cart = value going into carts).
SCOREBOARD_VALUE_BY_TYPE = """
SELECT event_type, coalesce(sum(value_ghs), 0) FROM scoreboard GROUP BY event_type
"""

# The value types shown in the summary, in this order.
EVENT_TYPES = ("view", "add_to_cart", "purchase")


# ------------------------------------------------------- reading the feed

def split_lines(text: str) -> list[str]:
    """The lines of a file, without their line endings.

    The same documented rule as the job's split_file_lines, written again
    here on purpose so a bug in the job's splitter can't hide itself (a test
    checks the two agree):
    - split on "\n" only, never on form feed, "\u2028" or other characters
      that str.splitlines() treats as line breaks;
    - one "\r" at the end of each line is removed;
    - the newline after the last line does not make an extra empty line;
    - an empty line in the middle is kept as "".
    """
    if text == "":
        return []
    parts = text.split("\n")
    if parts[-1] == "":
        parts.pop()
    return [p[:-1] if p.endswith("\r") else p for p in parts]


def csv_fields(line: str) -> list[str]:
    """The fields csv parses from one line ([] for an empty line, or for a
    line csv can't parse, which then counts as data with no first field)."""
    try:
        return next(csv.reader([line]), [])
    except csv.Error:
        return []


def is_header_line(line: str) -> bool:
    """True if the line is the generator's header, with or without
    ab_variant. Every other line, an empty one included, is a data line."""
    names = [f.strip() for f in csv_fields(line)]
    return names == HEADER or names == HEADER_WITH_VARIANT


def first_field(line: str) -> str:
    """The line's first field, stripped ("" if there is none)."""
    fields = csv_fields(line)
    return fields[0].strip() if fields else ""


def file_name(path: str) -> str:
    """The file's name from a stored source_file (a URI of the ready/ link):
    the part after the last "/"."""
    return path.rsplit("/", 1)[-1]


def decode_feed(raw: dict[str, bytes]) -> tuple[dict[str, str], dict[str, str]]:
    """Decode each file as strict UTF-8. Returns (texts, errors): a file that
    can't be decoded is not guessed at; its error is reported instead."""
    texts, errors = {}, {}
    for name, data in raw.items():
        try:
            texts[name] = data.decode("utf-8")
        except UnicodeDecodeError as exc:
            errors[name] = f"not valid UTF-8: {exc}"
    return texts, errors


# --------------------------------------------------------------- the checks

@dataclass
class Check:
    number: str
    title: str
    passed: bool = True
    counts: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)

    def fail(self, message: str) -> None:
        self.passed = False
        self.failures.append(message)


@dataclass
class Result:
    checks: list[Check]
    summary: list[tuple[str, str]]
    pending: list[tuple[str, float | None]]     # (name, age in seconds)
    rerun_files: list[tuple[str, int]]          # (name, attempts)

    @property
    def failed_checks(self) -> list[str]:
        return [c.number for c in self.checks if not c.passed]


@dataclass
class DataLine:
    file: str
    line_no: int
    text: str
    first: str


def run_checks(feed: dict[str, str], raw_rows: list[dict], quarantine_rows: list[dict],
               file_metrics: list[dict], scoreboard: dict,
               ages: dict[str, float] | None = None,
               unreadable: dict[str, str] | None = None,
               batches_by_stream: dict[str, int] | None = None) -> Result:
    """Run checks 1-5 on in-memory data.

    feed            - {file name: text} of the feed files that were read
    raw_rows        - raw_events rows: {"event_id", "source_file"}
    quarantine_rows - quarantine rows: {"event_id" (or None), "raw_line",
                      "source_file"}
    file_metrics    - one dict per file per committed attempt: metric_id,
                      stream_name, batch_id, source_file, rows_read,
                      rows_inserted, rows_quarantined (others are ignored)
    scoreboard      - the SQL results: diff_cells (list of (window_start,
                      category, event_type, scoreboard_count, recount_count,
                      scoreboard_value, recount_value)), cells,
                      scoreboard_total, raw_events_rows, too_late,
                      metrics_too_late, value_by_type ({event type: GHS})
    ages            - {file name: seconds since it was last modified} for
                      every file in the landing folder; a file listed here
                      but not in feed was not read (it is pending)
    unreadable      - {file name: error} for files that could not be decoded
    batches_by_stream - committed attempts per stream, for the summary

    A feed file is finished if some file_metrics row has its name; only
    finished files' lines are checked.
    """
    ages = ages or {}
    unreadable = unreadable or {}
    feed_names = set(feed) | set(ages) | set(unreadable)

    attempts: dict[str, list[dict]] = defaultdict(list)
    for m in file_metrics:
        attempts[file_name(m["source_file"])].append(m)
    finished = sorted(n for n in feed_names if n in attempts)
    pending = sorted(n for n in feed_names if n not in attempts)

    # The data lines of every finished, readable file.
    lines_by_file: dict[str, list[DataLine]] = {}
    header_lines = 0
    for name in finished:
        if name in unreadable or name not in feed:
            continue
        data = []
        for line_no, text in enumerate(split_lines(feed[name]), start=1):
            if is_header_line(text):
                header_lines += 1
            else:
                data.append(DataLine(name, line_no, text, first_field(text)))
        lines_by_file[name] = data
    all_lines = [dl for name in finished for dl in lines_by_file.get(name, [])]

    raw_ids = Counter(r["event_id"] for r in raw_rows)
    q_ids = Counter(q["event_id"] for q in quarantine_rows if q["event_id"] is not None)
    q_lines = Counter(q["raw_line"] for q in quarantine_rows)
    table_ids = set(raw_ids) | set(q_ids)

    # ---- 1. nothing lost
    c1 = Check("1", "Nothing lost")
    ids_found: set[str] = set()
    texts_found: set[str] = set()
    by_id = by_text = 0
    for dl in all_lines:
        if dl.first and dl.first in table_ids:
            ids_found.add(dl.first)
            by_id += 1
        elif dl.text in q_lines:
            texts_found.add(dl.text)
            by_text += 1
        else:
            c1.fail(f"LOST {dl.file} line {dl.line_no}: {dl.text!r}")
    c1.counts.append(f"{len(all_lines):,} data lines in finished files: {by_id:,} found "
                     f"by event_id, {by_text:,} by raw line, {len(c1.failures):,} lost")

    # ---- 2. nothing twice
    c2 = Check("2", "Nothing twice")
    in_both = sorted(set(raw_ids) & set(q_ids))
    q_id_twice = sorted(i for i, n in q_ids.items() if n > 1)
    q_line_twice = sorted(t for t, n in q_lines.items() if n > 1)
    for i in in_both:
        c2.fail(f"event_id {i} is in raw_events and in quarantine")
    for i in q_id_twice:
        c2.fail(f"event_id {i} is in quarantine {q_ids[i]} times")
    for t in q_line_twice:
        c2.fail(f"raw_line {t!r} is in quarantine {q_lines[t]} times")
    c2.counts.append(f"event_ids in both tables: {len(in_both)}; event_ids twice in "
                     f"quarantine: {len(q_id_twice)}; raw lines twice in quarantine: "
                     f"{len(q_line_twice)}")

    # ---- 3. nothing invented
    c3 = Check("3", "Nothing invented")
    firsts = {n: {dl.first for dl in dls if dl.first} for n, dls in lines_by_file.items()}
    texts = {n: {dl.text for dl in dls} for n, dls in lines_by_file.items()}
    not_in_feed = not_in_file = 0

    def where_from(table: str, row: dict, ident: str) -> str | None:
        """Why the row's source file can't vouch for it, or None if it can
        be checked; an unreadable file is already a check 4 failure."""
        name = file_name(row["source_file"])
        if name not in feed_names:
            return f"{table} row {ident} comes from {name}, which is not in the feed"
        if name not in attempts:
            return f"{table} row {ident} comes from {name}, which the snapshot shows as unfinished"
        return None

    for r in raw_rows:
        ident = r["event_id"]
        problem = where_from("raw_events", r, ident)
        name = file_name(r["source_file"])
        if problem:
            not_in_feed += 1
            c3.fail(problem)
        elif name in lines_by_file and ident not in firsts[name]:
            not_in_file += 1
            c3.fail(f"raw_events row {ident} is not the first field of any data line of {name}")
    for q in quarantine_rows:
        ident = q["event_id"] if q["event_id"] is not None else repr(q["raw_line"])
        problem = where_from("quarantine", q, ident)
        name = file_name(q["source_file"])
        if problem:
            not_in_feed += 1
            c3.fail(problem)
        elif name in lines_by_file:
            if q["event_id"] is not None:
                ok = q["event_id"] in firsts[name]
            else:
                ok = q["raw_line"] in texts[name]
            if not ok:
                not_in_file += 1
                c3.fail(f"quarantine row {ident} is not in any data line of {name}")
    orphan_metrics = sorted({file_name(m["source_file"]) for m in file_metrics}
                            - feed_names)
    for name in orphan_metrics:
        c3.fail(f"pipeline_file_metrics has rows for {name}, which is not in the feed")
    c3.counts.append(f"rows checked: {len(raw_rows):,} raw_events, "
                     f"{len(quarantine_rows):,} quarantine; from a file not in the feed "
                     f"(or unfinished): {not_in_feed}; not found in their own file: "
                     f"{not_in_file}; metrics files not in the feed: {len(orphan_metrics)}")

    # ---- 4. every line read, per-file counts match the tables
    c4 = Check("4", "Every line read, per-file counts match the tables")
    raw_per_file = Counter(file_name(r["source_file"]) for r in raw_rows)
    q_per_file = Counter(file_name(q["source_file"]) for q in quarantine_rows)
    files_ok = 0
    for name in finished:
        if name in unreadable or name not in feed:
            c4.fail(f"{name}: could not be read: {unreadable.get(name, 'not read')}")
            continue
        n_lines = len(lines_by_file[name])
        ok = True
        for m in attempts[name]:
            if m["rows_read"] != n_lines:
                ok = False
                c4.fail(f"{name}: attempt metric_id {m['metric_id']} ({m['stream_name']} "
                        f"batch {m['batch_id']}) read {m['rows_read']} rows, the file has "
                        f"{n_lines} data lines")
        inserted = sum(m["rows_inserted"] for m in attempts[name])
        quarantined = sum(m["rows_quarantined"] for m in attempts[name])
        if inserted != raw_per_file[name]:
            ok = False
            c4.fail(f"{name}: rows_inserted over its attempts = {inserted}, raw_events "
                    f"rows from it = {raw_per_file[name]}")
        if quarantined != q_per_file[name]:
            ok = False
            c4.fail(f"{name}: rows_quarantined over its attempts = {quarantined}, "
                    f"quarantine rows from it = {q_per_file[name]}")
        files_ok += ok
    rerun = sorted((n, len(attempts[n])) for n in finished if len(attempts[n]) > 1)
    c4.counts.append(f"finished files: {len(finished)}; matching: {files_ok}; with more "
                     f"than one attempt (re-runs): {len(rerun)}")

    # ---- 5. the scoreboard follows from raw_events
    c5 = Check("5", "Scoreboard follows from raw_events")
    diff = scoreboard["diff_cells"]
    wrong = [d for d in diff if d[3] is not None]
    missing = [d for d in diff if d[3] is None]
    for start, category, event_type, sb, rc, sbv, rcv in diff:
        c5.fail(f"5a cell {start} {category} {event_type}: scoreboard count {sb} value "
                f"{sbv}, recount count {rc} value {rcv}")
    total, too_late = scoreboard["scoreboard_total"], scoreboard["too_late"]
    raw_count = scoreboard["raw_events_rows"]
    if total + too_late != raw_count:
        c5.fail(f"5b scoreboard total {total:,} + too late {too_late:,} = "
                f"{total + too_late:,}, raw_events rows = {raw_count:,}")
    if scoreboard["metrics_too_late"] != too_late:
        c5.fail(f"5c rows_too_late in pipeline_file_metrics = "
                f"{scoreboard['metrics_too_late']:,}, too late in raw_events = {too_late:,}")
    c5.counts.append(f"5a cells wrong or extra: {len(wrong)}, recount cells missing: "
                     f"{len(missing)}")
    c5.counts.append(f"5b scoreboard {total:,} + too late {too_late:,} = "
                     f"{total + too_late:,}; raw_events {raw_count:,}")
    c5.counts.append(f"5c too late in file metrics {scoreboard['metrics_too_late']:,}; "
                     f"in raw_events {too_late:,}")

    # ---- summary
    # Duplicates are counted among the lines FOUND in a table only, so a lost
    # line (already reported by check 1) is never mistaken for a duplicate.
    distinct = len(ids_found) + len(texts_found)
    lost = len(c1.failures)
    duplicates = by_id + by_text - distinct
    tables = len(raw_rows) + len(quarantine_rows)
    if batches_by_stream is None:
        seen: dict[str, set] = defaultdict(set)
        for m in file_metrics:
            seen[m["stream_name"]].add(m["metric_id"])
        batches_by_stream = {s: len(ids) for s, ids in seen.items()}
    file_rows_by_stream = Counter(m["stream_name"] for m in file_metrics)
    streams = sorted(set(batches_by_stream) | set(file_rows_by_stream))
    summary = [
        ("feed files", f"{len(feed_names)} (finished {len(finished)}, pending {len(pending)})"),
        ("data lines in finished files", f"{len(all_lines):,}"),
        ("header lines in finished files", f"{header_lines:,}"),
        ("distinct events in finished files", f"{distinct:,}"),
        ("duplicates in the feed", f"{duplicates:,}"),
        ("lost data lines (see check 1)", f"{lost:,}"),
        ("data lines = distinct + duplicates + lost",
         f"{len(all_lines):,} = {distinct:,} + {duplicates:,} + {lost:,}"),
        ("raw_events rows", f"{len(raw_rows):,}"),
        ("quarantine rows", f"{len(quarantine_rows):,}"),
        ("raw_events + quarantine = distinct events",
         f"{tables:,} = {distinct:,}: {'yes' if tables == distinct else 'NO'}"),
        ("scoreboard", f"{scoreboard['cells']:,} cells, total {total:,}"),
        ("scoreboard value (GHS)", "; ".join(
            f"{t} {scoreboard['value_by_type'].get(t, 0):,.2f}" for t in EVENT_TYPES)),
        ("too late (left off the scoreboard)", f"{too_late:,}"),
    ]
    for s in streams or ["(none)"]:
        summary.append((f"committed batch attempts, {s}",
                        f"{batches_by_stream.get(s, 0):,} "
                        f"({file_rows_by_stream.get(s, 0):,} file metric rows)"))
    summary.append(("files with re-run attempts", f"{len(rerun)}"))

    return Result(checks=[c1, c2, c3, c4, c5], summary=summary,
                  pending=[(n, ages.get(n)) for n in pending], rerun_files=rerun)


def exit_code(failed: bool, pending: int) -> int:
    """0 PASS with nothing pending, 1 any check failed (even with files
    pending), 3 PASS so far with files pending."""
    if failed:
        return EXIT_FAIL
    return EXIT_PASS_SO_FAR if pending else EXIT_PASS


def result_line(result: Result) -> str:
    """The report's final line."""
    if result.failed_checks:
        return f"RESULT: FAIL (checks: {', '.join(result.failed_checks)})"
    if result.pending:
        ages = [a for _, a in result.pending if a is not None]
        oldest = f", oldest landed {max(ages):.0f} s ago" if ages else ""
        return f"RESULT: PASS SO FAR ({len(result.pending)} files pending{oldest})"
    return "RESULT: PASS"


def format_report(result: Result, header: list[tuple[str, str]]) -> str:
    """The whole report as text."""
    out = ["Reconciliation: landing feed vs raw_events, quarantine and scoreboard", ""]
    width = max(len(k) for k, _ in header + result.summary) + 2
    for key, value in header:
        out.append(f"  {key + ':':<{width}} {value}")
    out += ["", "Summary"]
    for key, value in result.summary:
        out.append(f"  {key + ':':<{width}} {value}")
    out += ["", "Checks"]
    for c in result.checks:
        out.append(f"  {c.number}. {c.title}: {'PASS' if c.passed else 'FAIL'}")
        for line in c.counts:
            out.append(f"       {line}")
        if c.failures:
            shown = c.failures[:MAX_EXAMPLES]
            word = "problem" if len(c.failures) == 1 else "problems"
            out.append(f"       {len(c.failures):,} {word}; "
                       f"{'first ' + str(len(shown)) if len(shown) < len(c.failures) else 'all'}:")
            for f in shown:
                out.append(f"         - {f}")
    if result.pending:
        out += ["", f"Pending files (no committed batch yet, lines not checked): "
                    f"{len(result.pending)}"]
        for name, age in result.pending:
            out.append(f"  {name}  landed {age:.0f} s ago" if age is not None else f"  {name}")
    if result.rerun_files:
        out += ["", f"Files read by more than one committed attempt: {len(result.rerun_files)}"]
        for name, n in result.rerun_files:
            out.append(f"  {name}  {n} attempts")
    out += ["", result_line(result)]
    return "\n".join(out)


# -------------------------------------------------------- the thin I/O layer

class CannotRun(Exception):
    """An expected reason the script can't run: exit 2, no traceback."""


def list_feed(landing: Path) -> dict[str, float]:
    """{name: modification time} of the feed files at the top of the landing
    folder: regular .csv files whose names don't start with ".". Not ready/
    (hard links to the same files) and not the generator's .partial files."""
    files = {}
    with os.scandir(landing) as entries:
        for e in entries:
            if (e.name.endswith(".csv") and not e.name.startswith(".")
                    and e.is_file(follow_symlinks=False)):
                files[e.name] = e.stat(follow_symlinks=False).st_mtime
    return files


def timed(label: str, cur, sql: str, params: dict | None = None) -> list[tuple]:
    start = time.monotonic()
    cur.execute(sql, params)
    rows = cur.fetchall()
    log.debug("%s: %d rows in %.2f s", label, len(rows), time.monotonic() - start)
    return rows


def reconcile(landing: Path) -> tuple[str, int]:
    """Read the snapshot and the feed, run the checks; (report, exit code)."""
    import psycopg

    if not landing.is_dir():
        raise CannotRun(f"landing folder {landing} does not exist")
    try:
        conn = psycopg.connect(connect_timeout=CONNECT_TIMEOUT_S)   # PG* env vars
    except psycopg.OperationalError as exc:
        raise CannotRun(f"cannot connect to the database: {exc}".strip()) from None

    try:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        with conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")
            cur.execute("SET TIME ZONE 'UTC'")
            (snapshot_at,) = timed("snapshot", cur, SNAPSHOT_TIME)[0]

            # Only now list the feed (see SNAPSHOT_TIME).
            listed_at = time.time()
            mtimes = list_feed(landing)
            ages = {n: listed_at - m for n, m in mtimes.items()}
            log.info("snapshot at %s; %d feed files listed", snapshot_at.isoformat(), len(mtimes))

            raw_rows = [{"event_id": e, "source_file": s}
                        for e, s in timed("raw_events", cur, RAW_EVENTS)]
            quarantine_rows = [{"event_id": e, "raw_line": r, "source_file": s}
                               for e, r, s in timed("quarantine", cur, QUARANTINE)]
            keys = ("metric_id", "stream_name", "batch_id", "source_file", "rows_read",
                    "rows_inserted", "rows_quarantined", "rows_duplicate", "rows_too_late")
            file_metrics = [dict(zip(keys, row))
                            for row in timed("file metrics", cur, FILE_METRICS)]
            batches = dict(timed("batches", cur, BATCHES_BY_STREAM))
            late = {"late": LATE_THRESHOLD}
            diff = timed("scoreboard diff", cur, SCOREBOARD_DIFF, late)
            cells, sb_total, raw_count, too_late, metrics_too_late = timed(
                "scoreboard totals", cur, SCOREBOARD_TOTALS, late)[0]
            value_by_type = dict(timed("scoreboard value", cur, SCOREBOARD_VALUE_BY_TYPE))
    except psycopg.errors.UndefinedColumn as exc:
        raise CannotRun(f"{str(exc).strip()}: apply sql/035_scoreboard_value.sql "
                        "first") from None
    except psycopg.Error as exc:
        raise CannotRun(f"database error: {exc}".strip()) from None
    finally:
        conn.rollback()
        conn.close()

    # Read only the files the snapshot shows as finished.
    finished = {file_name(m["source_file"]) for m in file_metrics} & set(mtimes)
    start = time.monotonic()
    raw_bytes = {}
    for name in sorted(finished):
        raw_bytes[name] = (landing / name).read_bytes()
    feed, unreadable = decode_feed(raw_bytes)
    log.debug("read %d finished files in %.2f s", len(raw_bytes), time.monotonic() - start)

    result = run_checks(
        feed, raw_rows, quarantine_rows, file_metrics,
        {"diff_cells": diff, "cells": cells, "scoreboard_total": sb_total,
         "raw_events_rows": raw_count, "too_late": too_late,
         "metrics_too_late": metrics_too_late, "value_by_type": value_by_type},
        ages=ages, unreadable=unreadable, batches_by_stream=batches)
    header = [("snapshot time (UTC)", snapshot_at.astimezone(dt.timezone.utc).isoformat()),
              ("landing folder", str(landing)),
              ("late limit", str(LATE_THRESHOLD))]
    return format_report(result, header), exit_code(bool(result.failed_checks),
                                                    len(result.pending))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check the landing feed against raw_events, "
                                             "quarantine and the scoreboard (read-only).")
    ap.add_argument("--landing", type=Path,
                    default=Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")),
                    help="the landing folder (default $LANDING_DIR, else /opt/kloudkart/landing)")
    ap.add_argument("-v", "--verbose", action="store_true", help="more logging")
    args = ap.parse_args(argv)

    handler = logging.StreamHandler(sys.stderr)
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime          # UTC timestamps
    handler.setFormatter(formatter)
    log.addHandler(handler)
    log.setLevel(logging.DEBUG if args.verbose else logging.INFO)

    start = time.monotonic()
    log.info("reconcile started; landing folder %s", args.landing)
    try:
        report, code = reconcile(args.landing)
    except CannotRun as exc:
        log.error("%s", exc)
        log.info("finished in %.1f s, exit code %d", time.monotonic() - start, EXIT_CANNOT_RUN)
        return EXIT_CANNOT_RUN
    except Exception:                          # unexpected: say where
        log.exception("unexpected error")
        return EXIT_CANNOT_RUN
    print(report)
    sys.stdout.flush()      # the report before the final log line in saved evidence
    log.info("finished in %.1f s, exit code %d", time.monotonic() - start, code)
    return code


if __name__ == "__main__":
    sys.exit(main())
