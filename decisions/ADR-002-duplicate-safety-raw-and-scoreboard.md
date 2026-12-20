# ADR-002: Keep the scoreboard duplicate-safe by recounting the touched minutes from raw_events

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Abraham

## Context

Nana needs a per-category scoreboard of views, cart adds and purchases for every minute, and she fears double counting more than slowness. The brief requires the load to be provably duplicate-safe for raw events and for the scoreboard.

`raw_events` is already duplicate-safe (ADR-001):

- `event_id` is the primary key and rows are inserted with `ON CONFLICT DO NOTHING`.
- An ID already in `quarantine` is skipped (`INSERT_RAW_EVENTS` in `jobs/common/writer.py`).
- Duplicates inside one batch are removed first, keeping the first copy by file and then by line (`first_copies` in `jobs/common/batch.py`).
- The Phase 3 evidence run showed it: 30 replayed files, 2,291 rows, 0 inserted.

The scoreboard is a second, derived table, and it is where duplicates would show up most. From the Phase 1 profile (`data_findings.md`, finding 2), counting duplicates would add 445 purchases and 49% to purchase revenue.

The scoreboard can be wrong in three ways even when `raw_events` is right:

1. **A re-upload** (200 of 600 files in Phase 1, under new names).
2. **A Drill 1 crash** after the database commit but before Spark's checkpoint, so the same batch runs again.
3. **A Drill 2 checkpoint change**, after which the scoreboard has to be rebuilt from `raw_events`.

The `scoreboard` table has one row per (minute, category, event type), with that as its primary key (`sql/030_scoreboard.sql`). Each cell also holds `value_ghs`, the sum of quantity times unit price of the events it counts (`sql/035_scoreboard_value.sql`), recounted by the same query, so it is duplicate-safe in the same way. The view `scoreboard_by_minute` shows it wide. ADR-001 left step 4 of the batch transaction for the scoreboard update. In that step, step 2's `RETURNING` already lists exactly the rows `raw_events` accepted. After a re-upload or a re-run that list is empty.

## Decision

In step 4 of the batch transaction:

1. **Find the minutes that changed.** Step 2's `RETURNING` rows (event ID, event time and file landing time) give the minutes, cut in UTC, of the new events that are on time (ADR-003).
2. **Recount and overwrite.** Each of those minutes is recounted from `raw_events`: on-time events only, grouped by category and event type. The cells are **overwritten** (`ON CONFLICT ... DO UPDATE SET event_count = EXCLUDED.event_count`), never added to.
3. **No new rows, no work.** If no new on-time rows were inserted, no minute is touched and the recount does not run.

How the recount is written:

- It is a separate statement after the insert, in the same transaction, so it sees the new rows. A single statement cannot see its own writes, so a check or a count must always come in a later statement than the write it depends on.
- It is one query, `RECOUNT_MINUTES` in `jobs/common/writer.py`.
- It selects each minute as a range on `event_time`, so PostgreSQL can use the existing `event_time` index.
- Given every minute of a day, the same query can rebuild the whole scoreboard (the Drill 2 rebuild). The reconcile check (`jobs/tools/reconcile.py`, check 5a) deliberately has its own read-only recount with the same rule and the same `LATE_THRESHOLD`, so a bug in this query can't hide from the check.

Example: the cell (12:03, Phones and Accessories, view) holds 40.

- A batch inserts 2 new Phones views at 12:03. The recount finds 42 and sets the cell to 42.
- A re-upload or a re-run of that batch inserts nothing, so the cell stays at 42.
- If the recount ever ran twice, it would still set 42. Adding would give 44.

## Alternatives considered

### Alternative A: add the new rows' counts

- **How it would work:** group step 2's `RETURNING` rows by minute, category and event type, and upsert with `event_count = event_count + new`.
- **Why it is attractive:**
  - It is the simplest option and does the least work: it never reads `raw_events` again.
  - It is what the scoreboard table was first designed around.
- **Why rejected:**
  - It is only correct if the add runs exactly once per new row, for ever. A cell that is ever wrong, from a bug, a manual fix or a botched drill, stays wrong, because adding never corrects.
  - Drill 2 needs a recount from `raw_events` anyway. That would leave two queries, the add and the recount, that must always agree.

### Alternative B: let Spark count (windowed aggregation with a watermark)

- **How it would work:** Spark groups the cleaned rows into one-minute windows, keeps running counts in its state store, and writes them with output mode `update`.
- **Why it is attractive:**
  - This is what Spark Structured Streaming is built for.
  - The watermark also handles late data.
- **Why rejected:**
  - Spark knows what it read, not what PostgreSQL accepted. Duplicates across batches and the "ID already used in quarantine" rule (finding 4) are decided in the database. Spark would count every re-uploaded row unless it kept a second duplicate check of its own.
  - Spark's counts live in the checkpoint, so Drill 2's new checkpoint starts them from zero.
  - It would be a second write outside the batch's transaction, so after a crash the scoreboard and `raw_events` could disagree.

## Consequences

- **What this buys:**
  - **No double counting, by construction.** The update sets a value instead of adding one, so running it twice cannot inflate a number.
  - **It repairs itself.** The next batch that touches a wrong minute corrects it. A database test sets a cell to 99 by hand and shows the next batch putting it back to the true count.
  - **One query for the live update and the rebuild.** The live update and the Drill 2 rebuild can use the same query, so they can't disagree. The reconcile check recounts independently with the same rule and constant, and on the Phase 4 data found 0 differing cells (`evidence/phase5/reconcile_phase4_data.txt`).
  - **Proven on a real run** (`evidence/phase4/`, 2026-12-20). 60 files, then the generator's replay of 30 of them (2,291 rows) under new names.
    - Every replay batch inserted 0 and recounted 0 minutes.
    - The scoreboard's fingerprint (an md5 of every cell, count and last-update time) was identical before and after the replay, so the replay did not touch a single cell.
    - The scoreboard matched a fresh recount of on-time `raw_events` with 0 differences.
- **What this costs:**
  - **More reading.** Each batch re-reads the events of the minutes it touched. In the proof run, the 37 batches that inserted rows recounted between 1 and 11 minutes each, typically 5 (`evidence/phase4/stream_job_log.txt`). It is more than the current minute because events 30 seconds to 30 minutes late touch older minutes too. At today's rate a minute holds about 1,560 events (31,324 distinct events in 20 minutes in Phase 1, about 26 a second), so a typical batch re-reads about 8,000 rows through the index.
  - In the proof run, landing-to-queryable stayed at p50 4.8 s and p95 7.3 s, against p50 5.1 s and p95 7.3 s in Phase 3 without the scoreboard. So the recount added no visible latency at this volume.
  - Phase 7 measured x3 plus a flash sale: steady p95 7.64 s, recount median 164 ms (`load_test_report.md`, results and time-split tables).
- **What it costs the client if I am wrong:**
  - If the recount became slow under load, batches would take longer and the scoreboard would go stale. The freshness alert (Phase 6) would show it.
  - The fallback is Alternative A, on the same table and key, with the Drill 2 rebuild kept as a separate recount.
- **What would make me revisit this:**
  - The load test shows the recount taking a large share of batch time.
  - Rows ever need to be deleted from `raw_events`, for example for retention. A minute that loses all its rows would keep its old cells, because the recount only writes cells that still have rows. It would then also need to delete cells.

## What this survives

- **A re-upload under new names:** no rows are inserted, so no minute is touched (proof run: fingerprint identical).
- **A Drill 1 re-run of a committed batch:** it inserts nothing, so the scoreboard is unchanged. Shown in the database tests (`jobs/tests/test_writer_db.py`); to be shown on a real kill-and-restart in Phase 5.
- **The recount running twice:** the same answer, because it sets rather than adds.
- **A cell made wrong by hand or by a bug:** corrected the next time its minute is touched (database test).
- **A Drill 2 checkpoint change:** the day can be rebuilt from `raw_events` with the same query. To be rehearsed in Phase 5.
- **Not survived: two streams writing at the same time.** Two recounts of the same minute running at once can each miss the other's uncommitted rows, leaving a stale cell until that minute is next touched. So the old stream must be stopped before a new one is started (Drill 2). This rule is documented in `runbook.md`, "Drill 2: a change the checkpoint can't absorb".
