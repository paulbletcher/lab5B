"""Writing one micro-batch to PostgreSQL in ONE transaction (ADR-001,
decision 2.18).

Steps, all inside one transaction:
  1. COPY the batch's rows into a temporary staging table (dropped at commit).
  2. Insert the clean rows into raw_events, deciding each category in SQL
     (decision 2.7), skipping IDs already in raw_events (ON CONFLICT) or in
     quarantine (decision 2.4). RETURNING says exactly which rows went in.
  3. Insert the broken rows into quarantine, skipping IDs already in
     raw_events and repeats of the same row (ON CONFLICT). RETURNING again.
  4. Count, per file: every row read is inserted, a duplicate or quarantined
     (decision 2.3), and how many inserted rows are too late for the
     scoreboard (decision 4.2, ADR-003). count_outcomes() is plain Python,
     unit-tested. Then recount the scoreboard: step 2's RETURNING rows only
     say WHICH minutes changed; those minutes are recounted from raw_events
     and their cells overwritten, never added to (decision 4.1, ADR-002).
     No new rows, no minutes touched, nothing runs.
  5. Write pipeline_metrics and pipeline_file_metrics. Their CHECKs refuse
     counts that don't add up.
  6. Stamp committed_at with PostgreSQL's clock as the very last statement,
     then COMMIT (decision 3.7).
If any step fails, nothing from the batch is saved and the error is raised, so
the job stops loudly (decision 2.1); Spark re-runs the batch after a fix.

Counts come from what each INSERT reported back, in separate statements:
never by checking a write inside the statement that does it (decision 2.16).

Timing (Phase 7 load test): the result also carries "timings_ms", how long
the database side of the batch took, in milliseconds, in three parts:
  write          - steps 1-3: staging table, COPY, the raw_events and
                   quarantine inserts
  recount        - step 4: counting (plain Python) and the scoreboard recount
  metrics_commit - steps 5-6 and the COMMIT (write_batch adds the COMMIT;
                   write_batch_rows alone, as the rolled-back tests call it,
                   has no COMMIT to time)
Nothing is logged from inside the transaction: the job logs the result after
the COMMIT. Timing changes nothing the batch does.
"""

from __future__ import annotations

import datetime as dt
import time
from collections import Counter
from dataclasses import dataclass

from common.batch import row_key
from common.config import LATE_THRESHOLD

# ------------------------------------------------------------------ the SQL

# Temporary table for one batch. ON COMMIT DROP: it disappears at commit or
# rollback, so a crash can never leave staging rows behind (ADR-001).
CREATE_STAGE = """
CREATE TEMP TABLE stage (
    row_no          integer       PRIMARY KEY,
    kind            text          NOT NULL,
    reason          text,
    event_id        text,
    event_time      timestamptz,
    session_id      text,
    customer_id     text,
    product_id      integer,
    category_text   text,
    event_type      text,
    quantity        integer,
    unit_price_ghs  numeric(12,2),
    currency        text,
    device          text,
    city            text,
    ab_variant      text,
    raw_line        text          NOT NULL,
    source_file     text          NOT NULL,
    file_landed_at  timestamptz   NOT NULL
) ON COMMIT DROP
"""

STAGE_COLUMNS = (
    "row_no", "kind", "reason", "event_id", "event_time", "session_id",
    "customer_id", "product_id", "category_text", "event_type", "quantity",
    "unit_price_ghs", "currency", "device", "city", "ab_variant",
    "raw_line", "source_file", "file_landed_at",
)

COPY_STAGE = f"COPY stage ({', '.join(STAGE_COLUMNS)}) FROM STDIN"

# Category, decision 2.7: the catalogue first; else the text, only if it is
# EXACTLY a real category; else 'unknown'. The text join excludes 'unknown'
# itself: it is a row of categories (for the foreign key), so a feed row whose
# text is literally "unknown" would otherwise count as source 'text' and break
# raw_events' rule that 'unknown' goes with source 'none', failing the batch.
INSERT_RAW_EVENTS = """
INSERT INTO raw_events (
    event_id, event_time, session_id, customer_id, product_id,
    category, category_source,
    event_type, quantity, unit_price_ghs, currency, device, city, ab_variant,
    raw_line, source_file, file_landed_at, loaded_batch_id)
SELECT s.event_id, s.event_time, s.session_id, s.customer_id, s.product_id,
       CASE WHEN pc.category IS NOT NULL THEN pc.category
            WHEN c.category  IS NOT NULL THEN c.category
            ELSE 'unknown' END,
       CASE WHEN pc.category IS NOT NULL THEN 'product'
            WHEN c.category  IS NOT NULL THEN 'text'
            ELSE 'none' END,
       s.event_type, s.quantity, s.unit_price_ghs, s.currency, s.device,
       s.city, s.ab_variant,
       s.raw_line, s.source_file, s.file_landed_at, %(batch_id)s
FROM stage s
LEFT JOIN product_catalog pc ON pc.product_id = s.product_id
LEFT JOIN categories c       ON c.category = s.category_text
                            AND c.category <> 'unknown'
WHERE s.kind = 'clean'
  AND NOT EXISTS (SELECT 1 FROM quarantine q WHERE q.event_id = s.event_id)
ORDER BY s.row_no
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id, event_time, file_landed_at
"""

# ON CONFLICT DO NOTHING with no target covers both unique indexes on
# quarantine: the same event_id, or the same md5(raw_line) (decision 2.5).
INSERT_QUARANTINE = """
INSERT INTO quarantine (
    event_id, reason, raw_line, source_file, file_landed_at, loaded_batch_id)
SELECT s.event_id, s.reason, s.raw_line, s.source_file, s.file_landed_at,
       %(batch_id)s
FROM stage s
WHERE s.kind = 'quarantine'
  AND NOT EXISTS (SELECT 1 FROM raw_events r WHERE r.event_id = s.event_id)
ORDER BY s.row_no
ON CONFLICT DO NOTHING
RETURNING event_id, raw_line
"""

# Step 4's scoreboard recount: SET, not add (decision 4.1, ADR-002). For each
# touched minute, count the on-time raw_events rows (decision 4.2) and
# overwrite the cell, so running it twice gives the same answer and a wrong
# cell repairs itself. It is a separate statement after the insert, in the
# same transaction, so it sees the new rows (decision 2.16's lesson: a
# statement can't see its own writes). The range join, not
# date_trunc(...) IN (...), lets PostgreSQL use the event_time index.
# Written so that the same query, given every minute of a day, can rebuild the
# whole scoreboard (the Drill 2 rebuild). jobs/tools/reconcile.py deliberately
# does not reuse it: it checks the result with its own read-only recount, using
# the same rule and the same LATE_THRESHOLD, so a bug in this query can't hide
# from the checker. Rows are only ever inserted into raw_events, so a touched
# cell's count never needs to go down (no cell has to be deleted).
# The cell also holds the value of the events it counts (value_ghs, the sum
# of quantity * unit_price_ghs), recounted and overwritten with the count.
RECOUNT_MINUTES = """
INSERT INTO scoreboard (window_start, category, event_type, event_count, value_ghs,
                        updated_at)
SELECT m.window_start, r.category, r.event_type, count(*),
       sum(r.quantity * r.unit_price_ghs), clock_timestamp()
FROM unnest(%(minutes)s::timestamptz[]) AS m(window_start)
JOIN raw_events r
  ON r.event_time >= m.window_start
 AND r.event_time <  m.window_start + interval '1 minute'
WHERE r.file_landed_at - r.event_time <= %(late)s
GROUP BY m.window_start, r.category, r.event_type
ON CONFLICT (window_start, category, event_type)
DO UPDATE SET event_count = EXCLUDED.event_count, value_ghs = EXCLUDED.value_ghs,
              updated_at = EXCLUDED.updated_at
"""

# committed_at is first set to the current clock and stamped again as the
# very last statement (STAMP_COMMITTED_AT), because the row must exist before
# the per-file rows that point to it.
INSERT_METRICS = """
INSERT INTO pipeline_metrics (
    stream_name, batch_id, batch_started_at, committed_at, files,
    rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late,
    oldest_file_landed_at, newest_file_landed_at)
VALUES (%(stream_name)s, %(batch_id)s, %(batch_started_at)s, clock_timestamp(),
        %(files)s, %(rows_read)s, %(rows_inserted)s, %(rows_duplicate)s,
        %(rows_quarantined)s, %(rows_too_late)s, %(oldest)s, %(newest)s)
RETURNING metric_id
"""

INSERT_FILE_METRICS = """
INSERT INTO pipeline_file_metrics (
    metric_id, source_file, file_landed_at,
    rows_read, rows_inserted, rows_duplicate, rows_quarantined, rows_too_late)
VALUES (%(metric_id)s, %(source_file)s, %(file_landed_at)s,
        %(rows_read)s, %(rows_inserted)s, %(rows_duplicate)s,
        %(rows_quarantined)s, %(rows_too_late)s)
"""

# Decision 3.7: the true commit time can't be known inside the transaction,
# so the last statement before COMMIT stamps PostgreSQL's clock. Only the
# COMMIT itself (a few milliseconds) is missing from landed-to-queryable;
# latency_report.md states this.
STAMP_COMMITTED_AT = """
UPDATE pipeline_metrics SET committed_at = clock_timestamp()
WHERE metric_id = %(metric_id)s
RETURNING committed_at
"""


# ------------------------------------------------------------ late data

def is_too_late(event_time: dt.datetime, file_landed_at: dt.datetime,
                threshold: dt.timedelta) -> bool:
    """Decision 4.2 (ADR-003): too late for the scoreboard if the file landed
    MORE than threshold after the event. Lateness is measured to when the file
    landed, not to when the job processed it, so a job outage never makes
    events late. Exactly threshold is on time; an event_time after landing
    (negative lateness) is on time. The only copy of this rule in Python;
    RECOUNT_MINUTES has the same rule in SQL."""
    return file_landed_at - event_time > threshold


def touched_minutes(returned_rows, late_threshold: dt.timedelta) -> list[dt.datetime]:
    """The minutes (UTC, seconds zeroed) the scoreboard must recount, from
    the (event_time, file_landed_at) of the rows raw_events reported back.
    Too-late rows touch nothing: they are not on the scoreboard, so their
    minute's cells can't have changed. Deduplicated and sorted."""
    minutes = {
        event_time.astimezone(dt.timezone.utc).replace(second=0, microsecond=0)
        for event_time, file_landed_at in returned_rows
        if not is_too_late(event_time, file_landed_at, late_threshold)
    }
    return sorted(minutes)


# ---------------------------------------------------------------- counting

@dataclass
class Counts:
    """What happened to the rows of one file, or of a whole batch.
    read = inserted + duplicate + quarantined, always (decision 2.3).
    too_late is NOT a fourth bucket: it is the part of inserted left off the
    scoreboard (decision 4.2), so 0 <= too_late <= inserted."""
    read: int = 0
    inserted: int = 0
    duplicate: int = 0
    quarantined: int = 0
    too_late: int = 0

    def add(self, other: "Counts") -> None:
        self.read += other.read
        self.inserted += other.inserted
        self.duplicate += other.duplicate
        self.quarantined += other.quarantined
        self.too_late += other.too_late

    def adds_up(self) -> bool:
        return self.read == self.inserted + self.duplicate + self.quarantined

    def too_late_fits(self) -> bool:
        return 0 <= self.too_late <= self.inserted


def count_outcomes(files: list[str], kept: list[dict], in_batch_duplicates: Counter,
                   inserted: set[tuple[str, str]],
                   quarantined: set[tuple[str, str]],
                   too_late: set[tuple[str, str]]) -> dict[str, Counts]:
    """Per file: how many rows were read, inserted, duplicates, quarantined.

    files               - every file in the batch, including any with no rows
                          (only a header, or empty), so each gets its metrics row
    kept                - the rows sent to PostgreSQL (after first_copies)
    in_batch_duplicates - rows first_copies dropped, per file
    inserted            - row_key of each row raw_events reported back
    quarantined         - row_key of each row quarantine reported back
    too_late            - row_key of each inserted row that is too late for
                          the scoreboard (decision 4.2); a subset of inserted

    A kept row that was neither inserted nor quarantined was skipped by the
    database because its ID (or raw line) was already used in an earlier
    batch: a duplicate across batches.
    """
    counts = {f: Counts() for f in files}
    for f, n in in_batch_duplicates.items():
        counts[f].read += n
        counts[f].duplicate += n
    for row in kept:
        c = counts[row["source_file"]]
        c.read += 1
        key = row_key(row)
        if row["kind"] == "clean" and key in inserted:
            c.inserted += 1
            if key in too_late:
                c.too_late += 1
        elif row["kind"] == "quarantine" and key in quarantined:
            c.quarantined += 1
        else:
            c.duplicate += 1
    return counts


def total(counts: dict[str, Counts]) -> Counts:
    """The whole batch: the sum over its files."""
    result = Counts()
    for c in counts.values():
        result.add(c)
    return result


# ------------------------------------------------------------------ timing

TIMING_STEPS = ("write", "recount", "metrics_commit")


class StepTimer:
    """Milliseconds spent in named steps, one after the other.

    lap(step) adds the time since the previous lap (or since the timer was
    made) to that step, so a step can be lapped more than once and its times
    add up. clock is time.perf_counter by default (monotonic, so a change of
    the wall clock can't make a step negative); tests pass a fake one.
    """

    def __init__(self, clock=time.perf_counter):
        self.clock = clock
        self.ms: dict[str, float] = {}
        self._last = clock()

    def lap(self, step: str) -> None:
        now = self.clock()
        self.ms[step] = self.ms.get(step, 0.0) + (now - self._last) * 1000.0
        self._last = now


def format_time_split(driver_ms: float, timings_ms: dict[str, float]) -> str:
    """The time split for the job's per-batch log line, whole milliseconds:
    'split ms: driver 812, write 95, recount 14, metrics+commit 6'.
    driver = Spark read + collect() + assemble_batch + first_copies; the rest
    come from write_batch's timings_ms (a missing step shows as 0)."""
    return ("split ms: driver {:.0f}, write {:.0f}, recount {:.0f}, "
            "metrics+commit {:.0f}").format(
                driver_ms, timings_ms.get("write", 0.0),
                timings_ms.get("recount", 0.0),
                timings_ms.get("metrics_commit", 0.0))


# ------------------------------------------------------------------- write

def write_batch_rows(cur, stream_name: str, batch_id: int,
                     batch_started_at: dt.datetime, files: dict[str, dt.datetime],
                     kept: list[dict], in_batch_duplicates: Counter,
                     timer: StepTimer | None = None) -> dict:
    """Steps 1-6 on an open cursor whose connection is ALREADY inside a
    transaction. The caller commits (write_batch) or, in tests, rolls back.

    files maps each file in the batch to its landing time (file modification
    time). Returns the batch's counts, how many scoreboard minutes were
    recounted, its committed_at stamp and timings_ms (see the module
    docstring; timer is write_batch's, so it can add the COMMIT).
    """
    if timer is None:
        timer = StepTimer()

    # 1. stage
    cur.execute(CREATE_STAGE)
    with cur.copy(COPY_STAGE) as copy:
        for row_no, row in enumerate(kept, start=1):
            copy.write_row([row_no] + [row[c] for c in STAGE_COLUMNS[1:]])

    # 2. raw_events
    cur.execute(INSERT_RAW_EVENTS, {"batch_id": batch_id})
    returned = cur.fetchall()
    inserted = {("id", event_id) for event_id, _, _ in returned}
    # the times are kept for step 4 (too-late rows and touched minutes)
    too_late = {("id", event_id) for event_id, event_time, file_landed_at in returned
                if is_too_late(event_time, file_landed_at, LATE_THRESHOLD)}
    times = [(event_time, file_landed_at) for _, event_time, file_landed_at in returned]

    # 3. quarantine
    cur.execute(INSERT_QUARANTINE, {"batch_id": batch_id})
    quarantined = {row_key({"event_id": event_id, "raw_line": raw_line})
                   for event_id, raw_line in cur.fetchall()}
    timer.lap("write")

    # 4. count, then recount the touched scoreboard minutes (ADR-002/003)
    per_file = count_outcomes(list(files), kept, in_batch_duplicates, inserted,
                              quarantined, too_late)
    batch = total(per_file)
    if not all(c.adds_up() for c in per_file.values()):
        # can't happen by construction; the CHECKs would refuse it anyway
        raise RuntimeError(f"batch {batch_id}: counts don't add up: {per_file}")
    if not all(c.too_late_fits() for c in per_file.values()):
        # can't happen by construction; the CHECKs would refuse it anyway
        raise RuntimeError(f"batch {batch_id}: too_late outside 0..inserted: {per_file}")
    minutes = touched_minutes(times, LATE_THRESHOLD)
    if minutes:   # nothing new inserted on time: no cell can have changed
        cur.execute(RECOUNT_MINUTES, {"minutes": minutes, "late": LATE_THRESHOLD})
    timer.lap("recount")

    # 5. metrics
    landed = list(files.values())
    cur.execute(INSERT_METRICS, {
        "stream_name": stream_name, "batch_id": batch_id,
        "batch_started_at": batch_started_at, "files": len(files),
        "rows_read": batch.read, "rows_inserted": batch.inserted,
        "rows_duplicate": batch.duplicate, "rows_quarantined": batch.quarantined,
        "rows_too_late": batch.too_late,
        "oldest": min(landed) if landed else None,
        "newest": max(landed) if landed else None,
    })
    (metric_id,) = cur.fetchone()
    cur.executemany(INSERT_FILE_METRICS, [
        {"metric_id": metric_id, "source_file": f, "file_landed_at": files[f],
         "rows_read": c.read, "rows_inserted": c.inserted,
         "rows_duplicate": c.duplicate, "rows_quarantined": c.quarantined,
         "rows_too_late": c.too_late}
        for f, c in per_file.items()
    ])

    # 6. stamp committed_at last
    cur.execute(STAMP_COMMITTED_AT, {"metric_id": metric_id})
    (committed_at,) = cur.fetchone()
    timer.lap("metrics_commit")
    return {"metric_id": metric_id, "batch": batch, "per_file": per_file,
            "scoreboard_minutes": len(minutes), "committed_at": committed_at,
            "timings_ms": timer.ms}


def write_batch(conn, stream_name: str, batch_id: int,
                batch_started_at: dt.datetime, files: dict[str, dt.datetime],
                kept: list[dict], in_batch_duplicates: Counter,
                clock=time.perf_counter) -> dict:
    """Write one batch in ONE transaction and commit it (ADR-001).

    conn must be a psycopg connection in autocommit mode; conn.transaction()
    then opens the transaction and commits it on success, or rolls it back if
    anything raises (and the error is re-raised, so the job stops: decision
    2.1). The COMMIT's time is added to timings_ms["metrics_commit"] after
    the transaction has closed. clock is for tests.
    """
    timer = StepTimer(clock)
    with conn.transaction():
        with conn.cursor() as cur:
            result = write_batch_rows(cur, stream_name, batch_id, batch_started_at,
                                      files, kept, in_batch_duplicates, timer)
    timer.lap("metrics_commit")   # the COMMIT, done as the with-block closed
    return result
