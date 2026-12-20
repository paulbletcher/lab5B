# ADR-001: Write each micro-batch to PostgreSQL in one transaction

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Abraham

## Context

The brief sets three non-negotiables for getting data into PostgreSQL:

- The load must be provably duplicate-safe, for raw events and for the scoreboard, even against a whole afternoon re-uploaded and against late files.
- A file's rows must be queryable within 30 seconds of the file landing.
- No password may be written anywhere.

The feed makes duplicates the normal case, not the exception. From the Phase 1 profile (`data_findings.md`):

- 47,675 rows, of which 16,209 (34%) are duplicates.
- 200 of 600 files are re-uploads under new names, so file names cannot be used to spot them.
- 102 rows reuse an old `event_id`. In 1 of these, the ID's first owner was quarantined.

Spark adds duplicates of its own. Its file source with a checkpoint delivers each micro-batch to `foreachBatch` at least once. If the job crashes after the database commit but before Spark writes its checkpoint, the same `batch_id` runs again (Drill 1).

The tables in `sql/` are already built for this:

- `raw_events`, with `event_id` as the primary key.
- `quarantine`, for rejected rows.
- `scoreboard`, with the primary key (`window_start`, `category`, `event_type`).
- `pipeline_metrics`, one row per batch attempt, whose counts must add up.
- `pipeline_file_metrics`, the per-file breakdown.

Their CHECKs and foreign keys are strict, so a bad value fails the whole batch on purpose.

The Spark image includes the PostgreSQL JDBC driver and psycopg 3. The normal feed is 40-120 rows per file, with a file about every 3 seconds (`event_generator.py` header).

## Decision

In `foreachBatch`, I collect the micro-batch's cleaned rows to the driver and write them with psycopg in one transaction per batch:

1. COPY the rows into a temporary staging table, dropped at commit.
2. INSERT into `raw_events ... ON CONFLICT (event_id) DO NOTHING`, skipping IDs already in `quarantine`.
3. INSERT bad rows into `quarantine ... ON CONFLICT DO NOTHING`, skipping IDs already in `raw_events`.
4. Update the scoreboard from only the rows actually inserted (how: ADR-002).
5. Write `pipeline_metrics` and `pipeline_file_metrics`.
6. COMMIT.

Rows duplicated within one batch are removed first, keeping the first by file and line order.

Connection details come from the libpq `PG*` environment variables, which docker-compose sets from `.env`. No password appears in code.

## Alternatives considered

### Alternative A: Spark's built-in JDBC writer

- **How it would work:** `df.write.jdbc` in append mode, straight into the tables.
- **Why it is attractive:** one line, built in, and it writes in parallel.
- **Why rejected:**
  - It cannot express `ON CONFLICT`. The first replayed event violates the primary key and fails the batch. Dropping the key would let duplicates in.
  - Each partition commits separately, so a crash can leave part of a batch visible.
  - Metrics cannot commit together with the data.

### Alternative B: JDBC writer into a permanent staging table, then a psycopg merge

- **How it would work:** Spark bulk-writes the batch into a permanent staging table. A psycopg step then merges it into the real tables with `ON CONFLICT`.
- **Why it is attractive:** Spark's parallel bulk write, plus `ON CONFLICT` in SQL.
- **Why rejected:**
  - Two separate commits. A crash between them leaves staging rows that need cleaning up.
  - More moving parts, for no gain at this volume.

### Alternative C: foreachPartition

- **How it would work:** each executor writes its own partition with psycopg.
- **Why it is attractive:** parallel writes.
- **Why rejected:**
  - Several transactions per batch, so a batch is not all-or-nothing.
  - Per-batch metrics cannot commit with the data.

## Consequences

- **What this buys:**
  - An exactly-once effect in the tables, although Spark delivers at least once. A re-run batch inserts 0 rows and adds 0 to the scoreboard. It is logged as a second attempt with `rows_inserted` 0.
  - Half a batch is never visible.
  - Metrics can never disagree with the data.
  - A bad value stops the batch loudly instead of being saved.
- **What this costs:**
  - The whole batch passes through the driver (2 GB driver memory) and one database connection, so the write is single-threaded.
  - Measured in Phases 3 and 7: at x100, median write 688 ms and driver work 1,311.5 ms per batch; the first freshness break was bracketed between 2,640 and 3,734 events/s (`load_test_report.md`, "The breaking point").
- **What it costs the client if I am wrong:**
  - At high volume the single write becomes the bottleneck. Landed-to-queryable time passes 30 seconds and the scoreboard goes stale. The freshness alert would show it.
  - Mitigations: cap the number of files per batch, or move to Alternative B.
- **What would make me revisit this:**
  - The load test shows the database write dominates batch time.
  - Freshness breaks below the volume Kloud Kart expects (today's volume x3 plus a flash sale).
  - The driver runs short of memory.

## What this survives

- **A whole afternoon re-uploaded:** `ON CONFLICT` on `event_id` inserts nothing that is already there, whatever the file is called.
- **A crash before the commit:** nothing is visible, because nothing was committed. Spark re-runs the batch.
- **A crash after the commit but before Spark's checkpoint:** the re-run batch inserts 0 rows and adds 0 to the scoreboard.
- **A reused `event_id` whose first owner was quarantined:** the insert into `raw_events` skips IDs already in `quarantine`.
- **A pipeline bug that produces an invalid value:** a constraint stops the batch and nothing is saved. The bug is fixed and the batch re-runs from the checkpoint.
- **The database restarting mid-batch:** the open transaction is rolled back, so no partial batch is left behind.
