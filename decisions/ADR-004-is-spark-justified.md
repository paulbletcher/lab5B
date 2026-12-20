# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Abraham

## Context

Kloud Kart's feed is small. Phase 6 measured today's rate: 31,657 rows in 1,200 s = **26.38 events per second**, one file every 3 s (`latency_report.md`). The brief's planning case is that rate tripled plus a flash sale. The pipeline is a Spark Structured Streaming job in local mode, on one machine, in a container with 2 CPUs and 4 GiB (`evidence/phase7/machine.txt`). PostgreSQL is not changing: no cloud budget.

The Phase 7 load test (`load_test_report.md`, evidence in `evidence/phase7/`) measured the job as it is, from today's rate up:

| Step | Events/s | Steady p95 | Verdict |
|---|---|---|---|
| x1 | 26 | 7.21 s | OK |
| x3 | 79 | 7.40 s | OK |
| x3 + flash sale | 158 | 7.64 s | OK |
| x100 | 2,640 | 12.00 s | OK |
| midpoint | 3,734 | 154.65 s | BROKEN |
| x200 | 5,280 | 298.75 s | BROKEN |

(`evidence/phase7/steps/summary_table.txt`.) Every row reached the tables: reconcile passed on 3,416,596 lines (`evidence/phase7/reconcile.txt`).

**What Spark does here, honestly.**

- It finds new files in `landing/ready/` and records in its checkpoint which ones are done.
- It groups them into one micro-batch every 5 s.
- It re-runs a batch after a crash. Drill 1: after a failure between the database COMMIT and the checkpoint, Spark re-ran batch 20, which inserted 0 rows and recounted 0 scoreboard minutes (`evidence/phase5/drill1/timeline.txt`).
- It runs the cleaning UDF on its 2 local cores.

It does not do the cleaning or the write. The cleaning is Python (`clean_line` in `jobs/common/cleaning.py`). The write is Python too: `collect()` brings the whole batch to the one driver, and `write_batch` writes it through one database connection in one transaction (ADR-001). The settler that stops Spark seeing half-written files is our own thread, not Spark (`jobs/common/settler.py`). Nothing here runs on a cluster, and scaling to one was not measured.

**What Spark costs here, measured.**

- **Memory.** The spark container held 778.0 MiB at the median while idling at today's rate in Phase 6 (max 795.8 MiB; `latency_report.md`). In Phase 7 it reached 876.6 MiB at x1, 1,284.1 MiB at x3 + flash and 2,734.1 MiB at x100 (`summary_table.txt`). For comparison, the database used at most 112.4 MiB at x3 + flash.
- **Start-up.** From the job's `starting` line to its first commit: 9, 11 and 15 s in Drill 1 (17:44:55 to 17:45:04, 17:46:10 to 17:46:21, 17:47:06 to 17:47:21; `evidence/phase5/drill1/timeline.txt`). In the Phase 7 catch-up it was 20:52:11 to 20:52:28.693 = 17.7 s, with 138 waiting files (`evidence/phase7/steps/x3_results.txt`, `timeline.txt`).
- **CPU.** Low at today's rate. At x100 the container used a median of 152.94 % of its 200 %, and at the midpoint 190.76 % (`summary_table.txt`). Below x50 the 5 s samples are not reliable: they can lock onto the 5 s trigger (`load_test_report.md`, Caveats).
- **Per row.** At x100 the driver part of a batch (Spark reading the files, the UDF, `collect()`, assembling) took 1,311.5 ms for 13,125 rows = 0.0999 ms per row. The same cleaning in one plain Python process took 0.0215 ms per line: about 4.7 times less (`evidence/phase7/simple_design_estimate.txt`, an estimate across two different measurements).
- **Complexity.** A JVM and Py4J under Python. Our own signal handler, because PySpark's own handler crashed a clean stop with a "reentrant call" (`jobs/stream_job.py`, `main`). Ctrl-C also reaches Spark's Java launcher, which exits with code 130, so the runbook stops the job with `pkill -INT` (README, "Stop the job"; `runbook.md`, "Stop"). `status.py` has to tell the job's own PySpark workers from leftovers. The cleaning code is zipped and shipped to the workers with `addPyFile`.

## Decision

1. **The volume does not justify Spark.** At today's rate and at tripling with a flash sale, the job uses a small fraction of what it holds, and a single Python process would do the same work in an estimated 1 to 4 % of elapsed time busy, including database waiting (below).
2. **I keep Spark anyway, and do not add to it.** It is built, unit-tested, drilled (Drill 1, Drill 2) and runbooked, and it held 100 times today's rate within the 30 s target. Replacing it would spend effort and put the drilled crash recovery at risk, for no change the client would see at this volume.
3. **No additional Spark workers and no cluster.** The job broke on the single driver's CPU, with every row then passing through one connection, and the scoreboard recount runs in PostgreSQL. More Spark workers would not fix that without changing ADR-001's design (collect to one driver, one transaction per batch).
4. **What to do if the volume grows** is in "What would make me revisit this" below. The trigger is a sustained rate near 1,000 events per second, well before the measured break.

**The volume at which the answer flips, from the numbers.**

- A single process spends 0.0215 ms per line on cleaning on one CPU (46,592 lines per second, `evidence/phase7/bench_clean.txt`). Cleaning alone fills one core at 46,592 events per second, 46,592 / 26.38 = 1,766 times today.
- Adding the database time per row from the job's own time split, the estimate is that one process would be busy 100 % of the time at 1,000 / (0.0215 + 0.1189) = about 7,100 events per second. The 0.1189 ms is x100's median (688 + 852 + 20) ms / 13,125 rows. The recount's cost per row rises with the events per minute, so the real figure is lower. This is an estimate (`simple_design_estimate.txt`).
- **This Spark job broke between 2,640 and 3,734 events per second.** What gave out first was the driver side on the container's 2 CPUs. From x100's median to the first batch over the 5 s trigger (batch 571), the driver part grew by 2,076.5 ms, the write by 488 ms and the recount by 546 ms (`load_test_report.md`, "The breaking point"). At the midpoint break (3,734 events per second), the evidence supports CPU pressure as a contributor: scaling x100's whole-container CPU median (152.94 %, rounded to 153 %) by 3,734 / 2,640 projects 216.4 %, above its 200 % limit; the measured midpoint median was 190.76 %. This projection is consistent with CPU pressure, but does not isolate the driver from the JVM and workers (`x100_results.txt`, `mid_results.txt`).
- So within everything measured, there is no rate at which this Spark job does better than the estimate for one process. Spark would only start to pay at a volume past one machine, with a different write design (ADR-001 changed). That was not measured.

## Alternatives considered

### Alternative A: one Python process instead of Spark

- **How it would work:** one long-running Python process polls `landing/` every 0.5 s and applies the same settle rule (a file unchanged for 2 s). It takes the settled files as a batch, runs `split_file_lines`, `clean_line` and `first_copies` on them, and writes the batch with the same `write_batch` in one transaction. It records each processed file in a table, which `pipeline_file_metrics` already does in the same transaction, so "which files are done" commits with the data instead of in a separate checkpoint.
- **Why it is attractive:** its needs, as an estimate from the benchmark plus the measured database time per row (`evidence/phase7/simple_design_estimate.txt`):

  | Rate | Cleaning (CPU) | Database (waiting) | Busy, seconds per second |
  |---|---|---|---|
  | Today, 26.38/s | 26.38 x 0.0215 ms = 0.57 ms/s (0.00057 CPU-s/s) | 26.38 x 0.3305 ms = 8.72 ms/s | 9.29 ms/s = 0.0093 (0.93 %) |
  | x3, 79/s | 79 x 0.0215 ms = 1.70 ms/s (0.00170 CPU-s/s) | 79 x 0.2107 ms = 16.64 ms/s | 18.34 ms/s = 0.0183 (1.83 %) |
  | x3 + flash, 158/s | 158 x 0.0215 ms = 3.39 ms/s (0.00339 CPU-s/s) | 158 x 0.2516 ms = 39.75 ms/s | 43.14 ms/s = 0.0431 (4.31 %) |
  | x100, 2,640/s | 2,640 / 46,592 x 1,000 = 56.66 ms/s (0.05666 CPU-s/s) | 2,640 x 0.1189 ms = 313.78 ms/s | 370.44 ms/s = 0.3704 (37.04 %) |

  The database column is time the process waits while PostgreSQL works, not the process's own CPU. Table totals use the unrounded benchmark rate and time-split ratios; displayed per-row coefficients are rounded. The per-row database figure for each step is that step's medians (write + recount + metrics+commit) / median rows per batch (today uses x1's). No JVM, no Py4J, no signal-handling workarounds, no 0.8 to 2.7 GiB container. Commit-then-record in one transaction is simpler than Spark's commit-then-checkpoint, which is the gap Drill 1 rehearsed.
- **Why rejected (for now):**
  - Spark's file tracking, batching and crash re-run are built and proven here (Drill 1, Drill 2, reconcile PASS in every phase). The replacement's equivalents would have to be written, tested and drilled again. That is a project with no visible gain at 26.38 events per second.
  - The estimate is not a measurement. It reuses the Spark job's database time per row and leaves out reading the files and the settler's scan.
  - At the volumes where the difference would matter, both designs hit the same PostgreSQL costs (the write and the recount), and the job already meets the target at 100 times today.

### Alternative B: scale Spark out (more cores, workers, a cluster)

- **How it would work:** give the job more CPUs or a standalone cluster, so the file reading and the UDF run on more executors.
- **Why it is attractive:** it is what Spark is for, and the driver side did give out first, on 2 CPUs.
- **Why rejected:**
  - The work that does not spread out stays where it is: `collect()` to one driver, `assemble_batch` and `first_copies` in that one Python process, and the whole batch through one connection and one transaction (ADR-001). Above 2,640 events per second the write part also grew (688 ms median at x100, 1,176 ms in batch 571).
  - The recount's cost follows the events per minute: 24 to 27 minutes are recounted per batch, up to 299,798 rows in one minute at x200 (`evidence/phase7/recount_minutes.txt`). It runs in PostgreSQL, which more Spark workers do not touch.
  - Nana's constraint is ordinary hardware and no cloud budget.
  - Scaling out was not measured. Doing it properly means changing ADR-001's write design (for example a parallel bulk load into staging), not just adding workers.

## Consequences

- **What this buys:**
  - No rewrite, and no new risk, in a pipeline that is tested, drilled and meets the target with large headroom. Today, tripling and tripling with a flash sale all had a steady p95 under 8 s (7.21, 7.40 and 7.64 s), against a 30 s target.
  - A known ceiling: OK at 2,640 events per second, broken at 3,734, with the part that breaks first identified.
- **What this costs:**
  - About 0.8 to 1.3 GiB of memory and a JVM at today's rate, for work one process could do in an estimated 1 % of elapsed time busy (including database waiting).
  - Start-ups of 9 to 17.7 s.
  - The on-call complexity listed under Context (signals, the Java launcher, PySpark workers).
  - At this data volume, `reconcile.py` no longer fits next to the job in the 4 GiB container. With the job running it was killed by the memory limit; with the job stopped it passed at 4,095 MiB of 4,096 (`evidence/phase7/reconcile_memory.txt`). The runbook says so.
- **What it costs the client if I am wrong:**
  - If keeping Spark is the wrong call, the cost is hardware and attention: a 4 GiB container and an on-call engineer who must know the Spark-specific stops. It is not data: every step lost nothing (reconcile PASS).
  - If the volume grows past about 2,500 events per second (the highest rate sustained, 2,498.52 rows/s at x100), the job falls behind in a runaway. At x200 batches grew from 249 to 5,803 files, the oldest file waited 309.2 s, and the freshness alert fired. Neither keeping Spark nor adding workers fixes that; the write design has to change.
- **What would make me revisit this:**
  - A sustained feed near 1,000 events per second (x50 = 1,320 per second already had a steady p95 of 9.37 s and batches of 1.92 s at p95), or batch p95 above half the 5 s trigger. Then: cap the batch size first (`maxFilesPerTrigger`; see `load_test_report.md`), then decide between Alternative A and a new write design.
  - Repeated on-call trouble from the JVM, Py4J or the stop procedure, or a Spark upgrade that breaks the job. Each tilts towards Alternative A.
  - The spark container's memory near its 4 GiB limit in normal running (2,734.1 MiB at x100).
  - Kloud Kart moving the feed to a real queue, or the pipeline to more than one machine.

## What this survives

- **Today's feed, tripling, and tripling with a flash sale:** measured, steady p95 7.21, 7.40 and 7.64 s, 0 files at 30 s or more, 0 emails outside the planned stop (`evidence/phase7/steps/x1_results.txt`, `x3_results.txt`, `x3flash_results.txt`).
- **100 times today's rate (2,640 events per second):** measured, steady p95 12.00 s, backlog cleared 7 s after the feed stopped (`x100_results.txt`).
- **An outage at three times today's rate:** a 2-minute stop at x3. The first batch after the restart took 138 files and 10,562 rows in 5.33 s, a full minute of files was fresh (p95 under 10 s) by 70 s after the restart, and exactly one FIRE and one RESOLVED email were sent (`x3_results.txt`, `evidence/phase7/alert_emails.txt`).
- **A crash between the database COMMIT and Spark's checkpoint:** Spark re-runs the batch, which inserts 0 rows (Drill 1, `evidence/phase5/drill1/timeline.txt`). Keeping Spark keeps this proven path.
- **A feed faster than the job (5,280 events per second):** the job falls behind but does not fail or lose data. 0 ERROR lines, the backlog cleared 220 s after the feed stopped, one FIRE and one RESOLVED, and reconcile PASS on all 3,416,596 lines (`x200_results.txt`, `evidence/phase7/job_log.txt`, `evidence/phase7/reconcile.txt`).
- **Not covered:**
  - A sustained feed above about 2,500 events per second: the job breaks the 30 s target (midpoint: steady p95 154.65 s).
  - Reconcile run inside the job's container at 3.4 million rows: killed by the 4 GiB limit (`reconcile_memory.txt`). Run it with the job stopped.
  - Scaling out was not measured, so nothing here says what a cluster would do.
