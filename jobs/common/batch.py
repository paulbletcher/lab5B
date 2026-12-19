"""Where each line came from: splitting a whole file into numbered lines, and
the order of files within a batch.

Plain Python with no Spark inside, so it can be tested with unittest
(jobs/tests/test_batch.py).

Why this exists (decision 3.6): within one micro-batch the same event_id can
appear more than once, and the first copy must win, "first" meaning first by
file, then by line. Spark reads each file whole (option "wholetext"), so the
job can number the lines itself instead of relying on the order Spark happens
to produce rows in.
"""

from __future__ import annotations

import datetime as dt
import re
from collections import Counter
from dataclasses import dataclass, field

from common.cleaning import KIND_HEADER, RESULT_KEYS, clean_line

# The generator's file names: events_<6-digit sequence>_<write time>.csv.
# Re-uploads get NEW sequence numbers that continue after the last one, so
# sequence order is arrival order. Same pattern as profile_feed.py's FILE_RE.
FILE_NAME_RE = re.compile(r"^events_(\d+)_\d{8}T\d{6}\.csv$")


def split_file_lines(text: str) -> list[str]:
    """The lines of one file, in order, without their line endings.

    Line i of the file is element i-1 of the result, so the job can number
    lines 1, 2, 3, ... (decision 3.6).
    - Splits on "\\n" only, and removes one "\\r" at the end of each line, so
      Windows line endings are handled. str.splitlines() is NOT used: it also
      splits on rarer characters (form feed, \\u2028 and others), which would
      silently cut one data line into two.
    - The newline at the end of the last line does not create an extra empty
      line. A last line with no newline (a half-written file) is kept as it
      is, and clean_line will quarantine it if it is cut short.
    - An empty line in the middle is kept as "": it is a line of the file,
      and clean_line quarantines it as short_row, so it is counted, never
      silently skipped. The generator never writes one.
    - Header lines are kept here; clean_line drops them.
    """
    if text == "":
        return []
    lines = text.split("\n")
    if lines[-1] == "":
        lines.pop()          # the newline after the last line
    return [line[:-1] if line.endswith("\r") else line for line in lines]


def file_name(path: str) -> str:
    """The file's name from Spark's file path (a URI such as
    file:///opt/kloudkart/landing/ready/events_000013_20261219T164005.csv)."""
    return path.rsplit("/", 1)[-1]


def file_sequence(path: str) -> int | None:
    """The generator's sequence number in the file name, or None if the name
    doesn't follow the generator's pattern."""
    match = FILE_NAME_RE.match(file_name(path))
    return int(match.group(1)) if match else None


def file_order_key(path: str) -> tuple[int, int, str]:
    """Sort key for "first file" within a batch (decision 3.6).

    Generator files are ordered by sequence number as a number, so
    events_1000000 comes after events_999999 (sorting the text would get that
    wrong). A file whose name doesn't follow the pattern (for example one
    dropped in by hand during a drill) comes after all generator files,
    ordered by name, so the order is still the same on every run.
    """
    sequence = file_sequence(path)
    if sequence is None:
        return (1, 0, file_name(path))
    return (0, sequence, file_name(path))


def first_copies(rows: list[dict]) -> tuple[list[dict], Counter]:
    """Keep the first copy of each event_id in one batch (decision 3.6).

    Each row is a dict with at least "source_file", "line_no", "event_id"
    (None when clean_line found no valid ID) and "raw_line". Header lines
    must already be removed.

    Rows are put in order first by file (file_order_key), then by line, and
    for each event_id only the first row is kept. That first row may be clean
    or quarantined: an ID is used up the first time it is seen, in either
    table (decision 2.4). So a clean-looking fake that comes after a broken
    row with the same ID is a duplicate, not a new event.

    Rows with no event_id (broken rows) are matched by their raw line
    instead: only the first of identical lines is kept. That is the rule the
    database already applies with its unique index on md5(raw_line), applied
    here first, so every row sent to PostgreSQL is unique by event_id or raw
    line, and each outcome PostgreSQL reports back (RETURNING) can be matched
    to exactly one row and its file (writer.py).

    Returns (kept, duplicates):
      kept       - the rows to send to PostgreSQL, in file-then-line order;
      duplicates - how many rows were dropped as duplicates, per source_file,
                   so every row read can be accounted for per file
                   (rows read = kept + duplicates; decision 2.3).
    """
    ordered = sorted(rows, key=lambda r: (file_order_key(r["source_file"]), r["line_no"]))
    seen: set[tuple[str, str]] = set()
    kept: list[dict] = []
    duplicates: Counter = Counter()
    for row in ordered:
        key = row_key(row)
        if key in seen:
            duplicates[row["source_file"]] += 1
        else:
            seen.add(key)
            kept.append(row)
    return kept, duplicates


def row_key(row: dict) -> tuple[str, str]:
    """What makes a row "the same" as another: its event ID, or its raw line
    when it has no valid ID. Used by first_copies and by writer.py to match
    PostgreSQL's RETURNING output back to rows."""
    if row["event_id"] is not None:
        return ("id", row["event_id"])
    return ("line", row["raw_line"])


# ------------------------------------------------- used by the Spark job

def parse_file(text: str | None) -> list[dict]:
    """What the job's UDF does with one whole file (decisions 3.2 and 3.6):
    split it into numbered lines and run clean_line on each.

    Returns one dict per line: line_no (1, 2, 3...), raw_line, and every key
    of clean_line's result. Header lines are included (kind "header"), so
    the job can count them per file. An empty file gives [].
    """
    lines = []
    for line_no, raw in enumerate(split_file_lines(text or ""), start=1):
        result = clean_line(raw)
        lines.append({"line_no": line_no, "raw_line": raw,
                      **{key: result[key] for key in RESULT_KEYS}})
    return lines


def as_utc(value: dt.datetime | None) -> dt.datetime | None:
    """A datetime marked as UTC. Spark hands timestamps back to Python
    without a time zone; the job runs with its time zone set to UTC, so they
    ARE UTC, and this makes that explicit before they reach PostgreSQL."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


@dataclass
class AssembledBatch:
    """One micro-batch, ready for first_copies and the writer."""
    files: dict[str, dt.datetime] = field(default_factory=dict)  # file -> landed at
    rows: list[dict] = field(default_factory=list)       # every non-header line
    headers: Counter = field(default_factory=Counter)    # header lines, per file
    unusable_product_ids: Counter = field(default_factory=Counter)  # per file


def assemble_batch(collected: list[dict]) -> AssembledBatch:
    """Turn the rows Spark collected for one batch into an AssembledBatch.

    Each collected dict has source_file, file_landed_at and the fields of one
    line from parse_file. A file with no lines at all arrives as one dict
    whose line_no is None (Spark's explode_outer keeps it), so it still gets
    its metrics row. Header lines are counted, then dropped; lines with an
    unusable product ID are counted (decision 3.5) and kept. Times are marked
    as UTC.
    """
    batch = AssembledBatch()
    for row in collected:
        path = row["source_file"]
        batch.files[path] = as_utc(row["file_landed_at"])
        if row["line_no"] is None:
            continue                       # an empty file
        if row["kind"] == KIND_HEADER:
            batch.headers[path] += 1
            continue
        if row["product_id_unusable"]:
            batch.unusable_product_ids[path] += 1
        batch.rows.append(dict(row, event_time=as_utc(row["event_time"]),
                               file_landed_at=batch.files[path]))
    return batch
