#!/usr/bin/env python3
r"""
rebuild_scoreboard.py - rebuild the whole scoreboard from raw_events.

The scoreboard is derived data: every cell is the count (and value) of the
on-time raw_events rows of one minute, category and event type. This script
recounts every minute that has on-time events and overwrites its cells. Use
it after a change to how the scoreboard is aggregated (for example the
value_ghs column added by sql/035_scoreboard_value.sql, whose existing cells
start at 0), or to repair the scoreboard after any doubt.

It runs the SAME query the live job runs after each batch, RECOUNT_MINUTES in
jobs/common/writer.py, given every minute instead of only the touched ones.
So the rebuild and the live update can't disagree. Cells are overwritten,
never added to, so running it twice gives the same result.

Steps, all in ONE transaction (nothing changes unless it all succeeds):
  1. Work in UTC (minutes are cut in UTC, as the job cuts them) and allow
     each statement up to 300 s.
  2. Lock the scoreboard (EXCLUSIVE mode) before anything else. Run the
     rebuild with no job running. The lock is a safety belt in case a job
     runs anyway: a batch that already holds its scoreboard write finishes
     first (the lock waits for it, and the rebuild's later statements then
     see its committed rows), or a batch that comes later waits for the
     rebuild and then recounts its own minutes after it. Either way the newer
     number wins, so two recounts can't leave a stale cell.
  3. Read the scoreboard's totals before.
  4. List every minute that has on-time raw_events rows (the late limit is
     LATE_THRESHOLD in jobs/common/config.py, the same rule as the job).
  5. Recount those minutes with RECOUNT_MINUTES.
  6. Count stale cells: cells with no on-time raw_events rows of their
     minute, category and event type, which the recount therefore could not
     overwrite. They should not exist (rows are never deleted from
     raw_events). They are reported, never deleted.
  7. Read the totals after, then COMMIT.

Runs inside the Spark container (Python, psycopg and the PG* variables):

    docker compose exec spark python3 /opt/kloudkart/jobs/tools/rebuild_scoreboard.py

Option: -v (more logging). The report goes to standard output, log lines to
standard error.

Exit codes:
    0  done: every cell recounted, no stale cells
    1  done (the recount is committed), but stale cells were found
    2  could not run: database unreachable, the value_ghs column missing
       (apply sql/035_scoreboard_value.sql first), or an unexpected error;
       nothing was changed
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

# Make jobs/ importable, so "common.*" resolves when the file is run directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import LATE_THRESHOLD  # noqa: E402
from common.writer import RECOUNT_MINUTES  # noqa: E402

log = logging.getLogger("rebuild_scoreboard")

EXIT_DONE = 0
EXIT_STALE = 1
EXIT_CANNOT_RUN = 2

CONNECT_TIMEOUT_S = 10
MAX_STALE_EXAMPLES = 20

# Step 1. SET LOCAL lasts until the end of this transaction only.
SETUP = ("SET LOCAL TIME ZONE 'UTC'", "SET LOCAL statement_timeout = '300s'")

# Step 2: see the module docstring for why the lock comes first.
LOCK = "LOCK TABLE scoreboard IN EXCLUSIVE MODE"

# Steps 3 and 7.
TOTALS = """
SELECT count(*), coalesce(sum(event_count), 0), coalesce(sum(value_ghs), 0)
FROM scoreboard
"""

# Step 4: every minute with at least one on-time event, by the same rule as
# RECOUNT_MINUTES (file_landed_at - event_time <= limit).
ON_TIME_MINUTES = """
SELECT DISTINCT date_trunc('minute', event_time)
FROM raw_events
WHERE file_landed_at - event_time <= %(late)s
ORDER BY 1
"""

# Step 6: cells the recount could not have written, because no on-time
# raw_events row has their minute, category and event type.
STALE_CELLS = """
SELECT s.window_start, s.category, s.event_type, s.event_count, s.value_ghs
FROM scoreboard s
WHERE NOT EXISTS (
    SELECT 1 FROM raw_events r
    WHERE r.event_time >= s.window_start
      AND r.event_time <  s.window_start + interval '1 minute'
      AND r.category = s.category
      AND r.event_type = s.event_type
      AND r.file_landed_at - r.event_time <= %(late)s)
ORDER BY 1, 2, 3
"""


def rebuild(cur) -> dict:
    """Steps 1-7 (all but the COMMIT) on a cursor whose connection is inside
    a transaction. The caller commits (main) or, in tests, rolls back."""
    late = {"late": LATE_THRESHOLD}
    for statement in SETUP:
        cur.execute(statement)
    start = time.monotonic()
    cur.execute(LOCK)
    log.debug("scoreboard locked in %.2f s", time.monotonic() - start)

    cur.execute(TOTALS)
    before = cur.fetchone()

    cur.execute(ON_TIME_MINUTES, late)
    minutes = [row[0] for row in cur.fetchall()]
    cells_written = 0
    if minutes:
        start = time.monotonic()
        cur.execute(RECOUNT_MINUTES, {"minutes": minutes, "late": LATE_THRESHOLD})
        cells_written = cur.rowcount
        log.debug("recounted %d minutes in %.2f s", len(minutes), time.monotonic() - start)

    cur.execute(STALE_CELLS, late)
    stale = cur.fetchall()

    cur.execute(TOTALS)
    after = cur.fetchone()
    return {"minutes": len(minutes), "cells_written": cells_written,
            "before": before, "after": after, "stale": stale}


def format_report(result: dict, seconds: float) -> str:
    """The report as text."""
    def totals(t):
        cells, count, value = t
        return f"{cells:,} cells, {count:,} events counted, value {value:,.2f} GHS"

    out = ["Scoreboard rebuild from raw_events", "",
           f"  late limit:          {LATE_THRESHOLD}",
           f"  minutes recounted:   {result['minutes']:,}",
           f"  cells written:       {result['cells_written']:,}",
           f"  before:              {totals(result['before'])}",
           f"  after:               {totals(result['after'])}",
           f"  stale cells:         {len(result['stale']):,}",
           f"  time taken:          {seconds:.1f} s"]
    if result["stale"]:
        out += ["", "Stale cells (no on-time events of their minute, category and type; "
                    "not deleted):"]
        for start, category, event_type, count, value in result["stale"][:MAX_STALE_EXAMPLES]:
            out.append(f"  {start.isoformat()} {category} {event_type}: count {count}, "
                       f"value {value}")
        if len(result["stale"]) > MAX_STALE_EXAMPLES:
            out.append(f"  ... and {len(result['stale']) - MAX_STALE_EXAMPLES:,} more")
    out += ["", "RESULT: DONE" if not result["stale"]
            else f"RESULT: DONE, BUT {len(result['stale'])} STALE CELLS"]
    return "\n".join(out)


class CannotRun(Exception):
    """An expected reason the script can't run: exit 2, no traceback."""


def run() -> tuple[str, int]:
    """Connect, rebuild in one transaction, commit; (report, exit code)."""
    import psycopg

    try:
        conn = psycopg.connect(connect_timeout=CONNECT_TIMEOUT_S)   # PG* env vars
    except psycopg.OperationalError as exc:
        raise CannotRun(f"cannot connect to the database: {exc}".strip()) from None
    start = time.monotonic()
    try:
        with conn.cursor() as cur:
            result = rebuild(cur)
        conn.commit()
    except psycopg.errors.UndefinedColumn as exc:
        conn.rollback()
        raise CannotRun(f"{str(exc).strip()}: apply sql/035_scoreboard_value.sql "
                        "first") from None
    except psycopg.Error as exc:
        conn.rollback()
        raise CannotRun(f"database error, nothing changed: {exc}".strip()) from None
    finally:
        conn.close()
    seconds = time.monotonic() - start
    return format_report(result, seconds), EXIT_STALE if result["stale"] else EXIT_DONE


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Rebuild the whole scoreboard from raw_events "
                                             "(run with no job running).")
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
    log.info("scoreboard rebuild started")
    try:
        report, code = run()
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
