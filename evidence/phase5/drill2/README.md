# Drill 2 rehearsal: switch-over to a new checkpoint

Date: 2026-12-20. All times UTC. Every number below names the file it comes
from (all files are in this folder).

## The change

The scoreboard gets a value column: `scoreboard.value_ghs` (sum of
quantity * unit_price_ghs of the events a cell counts) and two view columns,
`revenue_ghs` and `cart_value_ghs` (commit eebf050, branch scoreboard-value).
Stream raw_events_v1 ran main's old code; stream raw_events_v2 ran the new
code with a fresh checkpoint.

## Switch-over order (timeline.txt)

- 18:39:34 v1 started (old code); 18:39:50 generator started (cohort_1, 12 min)
- 18:43:51 reconcile with v1 running: exit 3, all checks PASS (reconcile_1_v1_running.txt)
- 18:43:59 v1 stopped gracefully: "stream raw_events_v1 stopped (exit code 0)", last batch 49 committed 18:43:55 (job_log.txt; timeline.txt)
- 18:44:17 scoreboard-value merged into main (fast-forward to eebf050)
- 18:44:27 init_db.ps1 run 1, exit 0 (init_db_run1.txt)
- 18:44:30 init_db.ps1 run 2, exit 0: re-runs still safe (init_db_run2.txt)
- 18:44:37 schema checked: value_ghs numeric NOT NULL DEFAULT 0 CHECK (value_ghs >= 0); view has 9 columns ending revenue_ghs, cart_value_ghs (schema_after.txt)
- 18:44:48 database tests passed with no job running (db_tests.txt)
- 18:45:01 reconcile before the rebuild: exit 1 (reconcile_2_before_rebuild.txt)
- 18:45:09 scoreboard rebuilt, nothing writing: exit 0 (rebuild.txt)
- 18:45:16 reconcile after the rebuild: exit 3, all checks PASS (reconcile_3_after_rebuild.txt)
- 18:45:24 old checkpoint renamed to raw_events_v1.retired-20261220T1845Z
- 18:45:32 v2 started with checkpoint raw_events_v2; 18:45:39 stream started (job_log.txt)
- 18:45:50 first v2 batch committed (v2_first_batch.txt)
- 18:51:50 generator finished: exit 0 (generator.txt)
- 18:52:00 final reconcile: exit 0, RESULT: PASS (reconcile_final.txt)
- 18:52:35 v2 stopped gracefully: "stream raw_events_v2 stopped (exit code 0)" (job_log.txt)

## Reconcile before and after the rebuild

- Before (reconcile_2_before_rebuild.txt): RESULT: FAIL (checks: 5). Checks 1
  to 4 PASS. 5a: 163 cells wrong, 0 missing; every listed cell has the right
  count and value 0 where the recount has a value (for example 18:16
  Fashion view: scoreboard count 1 value 0, recount count 1 value 299.11).
  5b and 5c passed.
- After (reconcile_3_after_rebuild.txt): RESULT: PASS SO FAR (28 files
  pending), 5a 0 cells wrong, 0 missing.

## Rebuild (rebuild.txt)

29 minutes recounted, 163 cells written. Before: 163 cells, 6,419 events,
value 0.00 GHS. After: 163 cells, 6,419 events, value 10,283,533.67 GHS.
0 stale cells. Finished in 0.2 s, exit 0.

## First v2 batch (v2_first_batch.txt)

Batch 0 (metric_id 81): 118 files, 9,372 rows read = 2,655 inserted +
6,666 duplicate + 51 quarantined; 8 too late. The batch took 5.5 s
(started 18:45:44.72, committed 18:45:50.23).

| files                | files | read  | inserted | duplicate | quarantined |
|----------------------|-------|-------|----------|-----------|-------------|
| finished by v1       | 83    | 6,634 | 0        | 6,634     | 0           |
| not finished by v1   | 35    | 2,738 | 2,655    | 32        | 51          |

All 83 files v1 finished were in this batch, and every row of them came back
as a duplicate. Inserts came only from the 35 files v1 had not finished.

## Outage (timeline.txt)

From v1 stopped (18:43:59) to the first v2 commit (18:45:50): 111 s
(1 min 51 s).

| step                                         | took |
|----------------------------------------------|------|
| v1 stop checks and merge                     | 18 s |
| init_db twice                                | 13 s |
| schema check                                 | 7 s  |
| database tests and count check               | 23 s |
| reconcile before the rebuild                 | 2 s  |
| rebuild (the rebuild itself 0.2 s)           | 7 s  |
| reconcile after the rebuild                  | 8 s  |
| checkpoint rename                            | 7 s  |
| v2 start until stream started                | 15 s |
| first v2 batch (the batch itself 5.5 s)      | 11 s |

The database tests took the most time, then v1 stop checks and merge, then
starting Spark for v2.

## Final reconcile (reconcile_final.txt)

Summary block as printed:

```
Summary
  feed files:                                 240 (finished 240, pending 0)
  data lines in finished files:               18,767
  header lines in finished files:             233
  distinct events in finished files:          18,553
  duplicates in the feed:                     214
  lost data lines (see check 1):              0
  data lines = distinct + duplicates + lost:  18,767 = 18,553 + 214 + 0
  raw_events rows:                            18,229
  quarantine rows:                            324
  raw_events + quarantine = distinct events:  18,553 = 18,553: yes
  scoreboard:                                 295 cells, total 18,161
  scoreboard value (GHS):                     view 22,805,961.80; add_to_cart 4,863,508.96; purchase 1,113,355.50
  too late (left off the scoreboard):         68
  committed batch attempts, raw_events_v1:    50 (83 file metric rows)
  committed batch attempts, raw_events_v2:    73 (240 file metric rows)
  files with re-run attempts:                 83
```

All five checks PASS; RESULT: PASS, exit code 0. The 83 files with two
attempts are exactly the 83 files v1 finished (events_000002 to
events_000084); the other 157 files have one attempt.

## Generator cross-check

The generator wrote 240 files, 18,767 rows (generator.txt); reconcile
counted 18,767 data lines in finished files (reconcile_final.txt).

## Revenue check (revenue_check.txt)

Scoreboard purchase revenue 1,113,355.50 + too-late purchases 2,458.68 =
1,115,814.18 = all purchases in raw_events 1,115,814.18.

## Old checkpoint

Left in place in the Spark container as
`/opt/kloudkart/checkpoints/raw_events_v1.retired-20261220T1845Z`.

## Anything unexpected

- The first v2 batch logged a warning: "oldest file waited 366.3s, over the
  30s bar" (job_log.txt). The oldest file was one v1 had already finished
  (366.3 s before 18:45:50, so it landed at about 18:39:44); v2 re-read it
  from the start.
- rebuild.txt shows "time taken: 0.0 s" for the recount and "finished in
  0.2 s" for the whole run.
- One timeline line (stamped 18:45:43, the v2 start) was written after the
  job had already logged its start at 18:45:32; the line says so.
