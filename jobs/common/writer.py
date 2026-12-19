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
     (decision 2.3). count_outcomes() is plain Python, unit-tested.
     (Phase 4 adds the scoreboard here, from step 2's RETURNING rows only.)
  5. Write pipeline_metrics and pipeline_file_metrics. Their CHECKs refuse
     counts that don't add up.
  6. Stamp committed_at with PostgreSQL's clock as the very last statement,
     then COMMIT (decision 3.7).
If any step fails, nothing from the batch is saved and the error is raised, so
the job stops loudly (decision 2.1); Spark re-runs the batch after a fix.

Counts come from what each INSERT reported back, in separate statements:
never by checking a write inside the statement that does it (decision 2.16).
"""

from __future__ import annotations

import datetime as dt
from collections import Counter
from dataclasses import dataclass

from common.batch import row_key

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
RETURNING event_id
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

# committed_at is first set to the current clock and stamped again as the
# very last statement (STAMP_COMMITTED_AT), because the row must exist before
# the per-file rows that point to it.
INSERT_METRICS = """
INSERT INTO pipeline_metrics (
    stream_name, batch_id, batch_started_at, committed_at, files,
    rows_read, rows_inserted, rows_duplicate, rows_quarantined,
    oldest_file_landed_at, newest_file_landed_at)
VALUES (%(stream_name)s, %(batch_id)s, %(batch_started_at)s, clock_timestamp(),
        %(files)s, %(rows_read)s, %(rows_inserted)s, %(rows_duplicate)s,
        %(rows_quarantined)s, %(oldest)s, %(newest)s)
RETURNING metric_id
"""

INSERT_FILE_METRICS = """
INSERT INTO pipeline_file_metrics (
    metric_id, source_file, file_landed_at,
    rows_read, rows_inserted, rows_duplicate, rows_quarantined)
VALUES (%(metric_id)s, %(source_file)s, %(file_landed_at)s,
        %(rows_read)s, %(rows_inserted)s, %(rows_duplicate)s,
        %(rows_quarantined)s)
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


# ---------------------------------------------------------------- counting

@dataclass
class Counts:
    """What happened to the rows of one file, or of a whole batch.
    read = inserted + duplicate + quarantined, always (decision 2.3)."""
    read: int = 0
    inserted: int = 0
    duplicate: int = 0
    quarantined: int = 0

    def add(self, other: "Counts") -> None:
        self.read += other.read
        self.inserted += other.inserted
        self.duplicate += other.duplicate
        self.quarantined += other.quarantined

    def adds_up(self) -> bool:
        return self.read == self.inserted + self.duplicate + self.quarantined


def count_outcomes(files: list[str], kept: list[dict], in_batch_duplicates: Counter,
                   inserted: set[tuple[str, str]],
                   quarantined: set[tuple[str, str]]) -> dict[str, Counts]:
    """Per file: how many rows were read, inserted, duplicates, quarantined.

    files               - every file in the batch, including any with no rows
                          (only a header, or empty), so each gets its metrics row
    kept                - the rows sent to PostgreSQL (after first_copies)
    in_batch_duplicates - rows first_copies dropped, per file
    inserted            - row_key of each row raw_events reported back
    quarantined         - row_key of each row quarantine reported back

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


# ------------------------------------------------------------------- write

def write_batch_rows(cur, stream_name: str, batch_id: int,
                     batch_started_at: dt.datetime, files: dict[str, dt.datetime],
                     kept: list[dict], in_batch_duplicates: Counter) -> dict:
    """Steps 1-6 on an open cursor whose connection is ALREADY inside a
    transaction. The caller commits (write_batch) or, in tests, rolls back.

    files maps each file in the batch to its landing time (file modification
    time). Returns the batch's counts and its committed_at stamp.
    """
    # 1. stage
    cur.execute(CREATE_STAGE)
    with cur.copy(COPY_STAGE) as copy:
        for row_no, row in enumerate(kept, start=1):
            copy.write_row([row_no] + [row[c] for c in STAGE_COLUMNS[1:]])

    # 2. raw_events
    cur.execute(INSERT_RAW_EVENTS, {"batch_id": batch_id})
    inserted = {("id", event_id) for (event_id,) in cur.fetchall()}

    # 3. quarantine
    cur.execute(INSERT_QUARANTINE, {"batch_id": batch_id})
    quarantined = {row_key({"event_id": event_id, "raw_line": raw_line})
                   for event_id, raw_line in cur.fetchall()}

    # 4. count (Phase 4: scoreboard from `inserted` goes here)
    per_file = count_outcomes(list(files), kept, in_batch_duplicates, inserted, quarantined)
    batch = total(per_file)
    if not all(c.adds_up() for c in per_file.values()):
        # can't happen by construction; the CHECKs would refuse it anyway
        raise RuntimeError(f"batch {batch_id}: counts don't add up: {per_file}")

    # 5. metrics
    landed = list(files.values())
    cur.execute(INSERT_METRICS, {
        "stream_name": stream_name, "batch_id": batch_id,
        "batch_started_at": batch_started_at, "files": len(files),
        "rows_read": batch.read, "rows_inserted": batch.inserted,
        "rows_duplicate": batch.duplicate, "rows_quarantined": batch.quarantined,
        "oldest": min(landed) if landed else None,
        "newest": max(landed) if landed else None,
    })
    (metric_id,) = cur.fetchone()
    cur.executemany(INSERT_FILE_METRICS, [
        {"metric_id": metric_id, "source_file": f, "file_landed_at": files[f],
         "rows_read": c.read, "rows_inserted": c.inserted,
         "rows_duplicate": c.duplicate, "rows_quarantined": c.quarantined}
        for f, c in per_file.items()
    ])

    # 6. stamp committed_at last
    cur.execute(STAMP_COMMITTED_AT, {"metric_id": metric_id})
    (committed_at,) = cur.fetchone()
    return {"metric_id": metric_id, "batch": batch, "per_file": per_file,
            "committed_at": committed_at}


def write_batch(conn, stream_name: str, batch_id: int,
                batch_started_at: dt.datetime, files: dict[str, dt.datetime],
                kept: list[dict], in_batch_duplicates: Counter) -> dict:
    """Write one batch in ONE transaction and commit it (ADR-001).

    conn must be a psycopg connection in autocommit mode; conn.transaction()
    then opens the transaction and commits it on success, or rolls it back if
    anything raises (and the error is re-raised, so the job stops: decision
    2.1).
    """
    with conn.transaction():
        with conn.cursor() as cur:
            return write_batch_rows(cur, stream_name, batch_id, batch_started_at,
                                    files, kept, in_batch_duplicates)
