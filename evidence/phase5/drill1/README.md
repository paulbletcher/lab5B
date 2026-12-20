# Drill 1 rehearsal: the job dies mid-batch (2026-12-20)

Facts from the files in this folder only. Times are UTC.

## What was rehearsed

Each batch is written to PostgreSQL in one transaction, then Spark records it as done in the checkpoint's commit log (`commits/N`). The job was stopped three times, once in each place a kill can land:

- **Window 1, before the PostgreSQL COMMIT.** A second database session held `LOCK TABLE scoreboard IN EXCLUSIVE MODE` for 40 s (`w1_lock_holder.txt`). The job's next batch inserted its rows, then waited for the lock at the scoreboard recount inside its open transaction (`w1_blocked.txt`). The job was killed there with SIGKILL.
- **Window 2, after the PostgreSQL COMMIT, before `commits/N`.** The checkpoint's `commits/` folder was made read-only (755 to 555, `timeline.txt`). The next batch committed in PostgreSQL, then Spark could not write `commits/N` and the job stopped with exit code 1. The job failed rather than being killed, which leaves the same state a kill at that moment would leave.
- **A plain kill.** SIGKILL about 30 s after a restart, not timed to any batch.

The feed was a fresh 12-minute run of the generator (cohort_1) on empty tables and an empty checkpoint. It ran from 17:42:57 to 17:54:57 and was still running after each stop (`generator.txt`, `w1_after_kill.txt`, `timeline.txt`).

## Window 1: killed before the COMMIT

- **Kill:** 17:44:18 (`timeline.txt`). The job's session (pid 18104) had been waiting on the lock since its transaction started at 17:44:00.31 (`w1_blocked.txt`).
- **In flight:** batch 14 (`offsets/14` present, `commits/14` absent), one file: `events_000025_20261220T174355.csv` (`w1_in_flight.txt`).
- **What PostgreSQL held:** another session saw 0 `raw_events` rows, 0 `quarantine` rows and 0 `pipeline_metrics` rows for batch 14. Its inserts were uncommitted (`w1_in_flight.txt`).
- **After the kill:**
  - The job's session stayed listed in `pg_stat_activity`, still waiting on the lock, until the lock holder ended. By 17:44:44 it was gone (`w1_after_kill.txt`).
  - Batch 14's rows were still 0 and its metrics row 0. `offsets/14` was present and `commits/14` absent (`w1_after_kill.txt`).
  - No job or PySpark process was left (`w1_after_kill.txt`).
- **On restart:** Spark redid batch 14 once. Metrics row 15: 1 file, 60 rows read = 55 inserted + 3 duplicate + 2 quarantined, 0 too late, committed 17:45:04.43. `commits/14` then existed (`w1_recovered.txt`).
- **Reconcile:** exit 3, PASS so far: 2 files pending, all five checks PASS, 0 lost, 0 files with re-runs (`reconcile_1_after_w1.txt`).

## Window 2: failed after the COMMIT, before the commit log

- **Failure:** the job logged at 17:45:31: `commits/..20.<id>.tmp.crc (Permission denied)`. It stopped with exit code 1 at 17:45:32 (`w2_failure_log.txt`).
- **In flight:** batch 20 (`offsets/20` present, `commits/20` absent), one file: `events_000055_20261220T174525.csv` (`w2_in_flight.txt`).
- **What PostgreSQL held:** the whole batch, committed:
  - metrics row 21: 50 rows read = 49 inserted + 0 duplicate + 1 quarantined, committed 17:45:30.73;
  - 49 `raw_events` rows and 1 `quarantine` row from that file (`w2_in_flight.txt`).
- **After the failure:** `commits/` was restored to 755 (`timeline.txt`), and no job or PySpark process was left.
- **On restart:** Spark redid batch 20 (`w2_recovered.txt`):
  - Metrics row 22: 50 rows read = 0 inserted + 50 duplicate + 0 quarantined, 0 too late, committed 17:46:21.05. The job logged "0 scoreboard minute(s) recounted".
  - The scoreboard's `max(updated_at)` stayed 17:45:30.724752, and 0 cells were updated during the second attempt.
  - `commits/20` then existed.
- **Reconcile:** exit 3, PASS so far: 1 file pending, all five checks PASS, 0 lost. One file with re-run attempts: `events_000055_20261220T174525.csv`, 2 attempts (`reconcile_2_after_w2.txt`).

## The plain kill

- **Kill:** 17:46:49 (`timeline.txt`).
- **In flight:** nothing, so this was the "between batches" case. The latest `offsets/N` and `commits/N` were both 26. Batch 26 (metrics row 28, 112 read, 109 inserted) had committed at 17:46:45.28, and no job session was open in PostgreSQL (`plain_kill.txt`).
- **On restart:** the first batch was 27. Metrics row 29: 10 files, 806 rows read = 785 inserted + 11 duplicate + 10 quarantined, committed 17:47:21.18. These were the files that landed while the job was down (`timeline.txt`, `job_log.txt`).
- **Reconcile:** exit 3, PASS so far: 2 files pending, all five checks PASS, 0 lost, still only the window 2 file re-run (`reconcile_3_after_plain_kill.txt`).

## Final reconcile, with the feed finished (`reconcile_final.txt`)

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
  scoreboard:                                 296 cells, total 18,161
  too late (left off the scoreboard):         68
  committed batch attempts, raw_events_v1:    120 (241 file metric rows)
  files with re-run attempts:                 1
```

- All five checks PASS.
- `RESULT: PASS` with exit code 0.
- Files read by more than one committed attempt: `events_000055_20261220T174525.csv`, 2 attempts.
- The generator wrote 240 files and 18,767 rows (`generator.txt`). Reconcile found 240 feed files and 18,767 data lines, so the two counts are equal.

## How long each outage lasted

From the stop to the restarted job's first committed batch (`timeline.txt`). These times include the manual checks made between the stop and the restart.

| Stop | Stopped at | First committed batch after restart | Outage |
|---|---|---|---|
| Window 1 (SIGKILL) | 17:44:18 | 17:45:04 (batch 14) | 46 s |
| Window 2 (commit log failure) | 17:45:31 | 17:46:21 (batch 20, redone) | 50 s |
| Plain SIGKILL | 17:46:49 | 17:47:21 (batch 27) | 32 s |

## Left over, and anything unexpected

- **No leftover processes.** No `stream_job`, PySpark or `SparkSubmit` process was left after any of the three stops (`w1_after_kill.txt`; the 17:46:02 and 17:46:58 lines of `timeline.txt`), so `pkill -KILL -f pyspark` was never needed.
- **The window 1 kill reported exit code 137.** `pkill` was run through `sh -c`, whose own command line contains `stream_job.py`, so `pkill` also killed that shell. The job was killed as intended. The later kills ran `pkill` directly and returned 0.
- **The first reset attempt didn't run.** `init_db.ps1 -Reset` did not accept `RESET` piped into it, so the tables were reset by hand at the interactive prompt (`timeline.txt`).
- **Some timeline lines were stamped late.** A few lines in `timeline.txt` were recorded when the next command ran, not at the event itself. Those lines say so, and the job log times next to them are the real start times.
- **Five batches waited longer than 30 s.** The first two batches after each restart logged a warning that their oldest file waited over the 30 s bar (`job_log.txt`):
  - batches 14 and 15, after window 1: 69.2 s and 68.1 s;
  - batches 20 and 21, after window 2: 55.7 s and 55.1 s;
  - batch 27, after the plain kill: 37.7 s.

  The files waited during the outage; the batches themselves were not slow.
