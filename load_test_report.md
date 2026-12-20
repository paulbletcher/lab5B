# Load test report

## Target

Find how far this pipeline goes on this machine before a file that lands is no longer queryable in PostgreSQL within 30 seconds (the brief's freshness target, `FRESHNESS_BAR_S = 30` in `jobs/stream_job.py`), and which part of a batch gives out first. Today's volume is 26.38 events per second (Phase 6, `latency_report.md`). The brief's planning case is today x3 plus a flash sale.

## Method

**Machine and limits** (`evidence/phase7/machine.txt`). Every figure below was measured with these limits:

| Item | Value |
|---|---|
| Host CPU | 11th Gen Intel Core i7-1165G7 @ 2.80GHz, 4 cores, 8 logical processors |
| Host RAM | 16,893,386,752 bytes (15.73 GiB) |
| Docker | Docker Engine server 29.9.3 on WSL2 (measured in `evidence/phase7/machine.txt`), 8 CPUs, 8,186,920,960 bytes (7.62 GiB) for all containers |
| Spark container (the job) | 2 CPUs, 4 GiB (NanoCpus 2000000000, Memory 4294967296), `SPARK_DRIVER_MEMORY=2g`; Spark 4.1.3 in local mode |
| Generator and alert containers | See table detail 1 below. |
| Database | PostgreSQL 16, `shared_buffers=256MB`, no CPU or memory limit (NanoCpus 0, Memory 0) |
| Feed and checkpoints | Docker volumes, not the OneDrive folder; 913G free on the WSL2 disk and 282.22 GiB free on host C: before the test (`preflight_disk.txt`) |

Table details (moved out of long cells; no observations omitted):

- **Table detail 1, Generator and alert containers / Value:** Started with `docker compose run ... spark`, so each gets the spark service's own limits (2 CPUs, 4 GiB) in a cgroup of its own: they do not share the job's 2 CPUs, but all containers share the host's 8 logical processors


**Nothing about the job was tuned.** The job ran as it is: `--trigger-seconds` 5 (the default), no `maxFilesPerTrigger`, the same indexes and container limits. The only code change is timing: the job's per-batch log line now ends with a time split, `split ms: driver N, write N, recount N, metrics+commit N` (`jobs/stream_job.py`, `jobs/common/writer.py`):

- **driver**: Spark reading the files and running the cleaning UDF (inside `collect()`), then `assemble_batch` and `first_copies`, on the driver.
- **write**: the staging table, COPY, and the inserts into `raw_events` and `quarantine`.
- **recount**: counting the outcomes (plain Python) and the scoreboard recount.
- **metrics+commit**: `pipeline_metrics`, `pipeline_file_metrics`, the `committed_at` stamp and the COMMIT.

The split is returned by `write_batch` and logged after the COMMIT, never from inside the transaction. Every test suite passed before the test started: 255 tests in 10 suites, the writer suite going from 21 to 27 tests (`evidence/phase7/tests/`).

**The ladder.** One job, stream `raw_events_v1`, started once at 20:41:20Z (`job_console_1.txt`) and restarted once on purpose in x3. Each step ran the generator in a container of its own, `kloudkart_gen`, writing into the landing volume with a cohort of its own (`load_x1`, `load_x3`, ..., `load_mid`), not `cohort_1`: same generator, same defects, a different random feed. `--rate R` paces on rows written; `--flash-sale` makes each file about 2.1 times bigger but, with `--rate`, keeps the same events per second, so x3flash asks for 2 x 79 = 158. Each step lasted 4 minutes (x1: 3, x3: 8). Between steps: wait until `status.py` shows nothing waiting (`scripts/wait_drained.sh`, at most 300 s), then 30 s idle. Steps were run by `scripts/run_load_step.sh`, except x3 (by hand, for the catch-up test). Every start and end is in `evidence/phase7/steps/timeline.txt` (host clock, UTC, whole seconds).

**Figures** (`sql/checks/phase7_load.sql`, read-only, one snapshot; per step in `steps/<label>_sql.txt`, summarised with the arithmetic in `steps/<label>_results.txt` by `scripts/phase7_step_summary.py`; all steps in `steps/summary_table.txt`):

- Per file: landed (file modification time) to the first commit of a batch that read it (`file_latency`), as in Phase 6.
- **Steady window**: files that landed from the step's start + 30 s to its end. **Last minute**: files that landed in the step's last 60 s; a backlog that grows shows here first. A window's end is the end of its whole second (a file at 21:04:03.6 belongs to a window ending 21:04:03).
- **Pipeline rows/s**: rows read by batches committed in the step's window / the window's seconds.
- **Batch duration**: `committed_at - batch_started_at`, over every batch that read a file of the step.
- **Resources**: `docker stats --no-stream` every 5 s (`scripts/stats_sampler.sh`, `docker_stats.csv`), one line per container. CPU 100 % = one CPU, so the job's limit is 200 %.

**Verdict rules.** BROKEN if the steady p95 is 30 s or more, or the last-minute p95 is 30 s or more, or the backlog did not clear within 5 minutes after the step, or the job exited or a batch failed. GENERATOR LIMIT if the generator achieved less than 90 % of the asked rate while the pipeline was OK. The ladder stops at the first BROKEN step, then one midpoint step (the geometric mean of the last OK rate and the broken rate) narrows the breaking point.

## Results

**Per step** (`evidence/phase7/steps/summary_table.txt`; each row from `steps/<label>_results.txt`). Achieved = the generator's own `achieved N events/s` line. Files and rows per batch are median / max. Latency in seconds, per file.

| Step | Asked /s | Achieved /s | Achieved % | Pipeline rows/s | Files/batch | Rows/batch | p50 | p95 | Max | Last-min p95 | Batch p95 | Spark CPU % med / p95 / max | Spark mem max MiB | DB CPU % med / max | DB mem max MiB | Verdict |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 6 baseline | (default) | 26.38 | | | | | 5.07 | 7.33 | 9.85 | | 0.33 (in-batch p95) | | 795.8 | | 71.2 | target met |
| x1 | 26 | 26 | 100.0 | 25.56 | 2 / 3 | 118 / 219 | 4.97 | 7.21 | 7.90 | 6.95 | 0.53 | 47.78 / 91.85 / 119.89 | 876.6 | 0.03 / 10.47 | 81.5 | OK |
| x3 (with the catch-up test) | 79 | 79 | 100.0 | 77.84 | 5 / 138 | 394 / 10,562 | 5.08 | 7.40 | 7.65 | 7.43 | 0.58 | 1.99 / 66.19 / 207.85 | 1,242.1 | 0.16 / 12.40 | 95.3 | OK |
| x3flash | 158, flash | 158 | 100.0 | 154.96 | 5 / 6 | 799 / 998 | 5.39 | 7.64 | 7.89 | 7.72 | 0.57 | 2.61 / 3.93 / 37.29 | 1,284.1 | 0.14 / 17.16 | 112.4 | OK |
| x10 | 264 | 264 | 100.0 | 256.11 | 16 / 20 | 1,352 / 1,430 | 5.63 | 7.87 | 8.68 | 7.82 | 0.95 | 3.22 / 54.23 / 100.27 | 1,297.4 | 4.22 / 61.71 | 139.6 | OK |
| x20 | 528 | 528 | 100.0 | 506.93 | 33 / 36 | 2,698 / 2,838 | 5.55 | 7.79 | 8.48 | 7.79 | 0.96 | 4.47 / 7.24 / 24.09 | 1,318.9 | 0.17 / 53.81 | 193.1 | OK |
| x50 | 1,320 | 1,320 | 100.0 | 1,282.21 | 81 / 93 | 6,594 / 7,169 | 7.00 | 9.37 | 10.56 | 9.19 | 1.92 | 11.43 / 125.34 / 164.15 | 1,379.3 | 0.16 / 74.03 | 386.5 | OK |
| x100 | 2,640 | 2,640 | 100.0 | 2,498.52 | 163 / 183 | 13,125 / 14,603 | 9.45 | 12.00 | 13.57 | 12.45 | 3.67 | 152.94 / 195.78 / 198.19 | 2,734.1 | 0.73 / 94.27 | 880.0 | OK |
| x200 | 5,280 | 5,280 | 100.0 | 1,882.54 | 1,521 / 5,803 | 124,951 / 467,875 | 177.99 | 298.75 | 309.20 | 276.28 | 99.66 | 195.25 / 205.34 / 208.02 | 2,526.2 | 0.07 / 97.53 | 1,037.3 | BROKEN |
| midpoint | 3,734 | 3,734 | 100.0 | 2,489.24 | 715 / 2,874 | 57,350 / 231,450 | 84.35 | 154.65 | 165.46 | 143.80 | 54.50 | 190.76 / 200.74 / 204.26 | 2,626.6 | 0.21 / 123.56 | 1,701.9 | BROKEN |

- **Baseline.** Phase 6 at its default rate: 31,657 rows / 1,200 s = 26.38 events per second, steady p50 5.07 s, p95 7.33 s, worst 9.85 s (`latency_report.md`; its "in-batch p95" is the same measure as this table's batch p95, and its memory figures are the spark container's and the database's steady-state maximums, sampled every 33 to 34 s). This test's x1, with the same method as every other step: 4,754 rows / 182.8 s = 26.01 events per second, p95 7.21 s, worst 7.90 s (`x1_results.txt`). Same picture.
- **Every row reached the tables, at every step.** In every step the files and rows that landed in the window equal what the generator wrote (for example x200: 15,677 files, 1,267,299 rows, both sides), and reconcile passed at the end (below).
- **The generator was never the limit.** It achieved 100.0 % of the asked rate at every step, up to 3,734 and 5,280 events per second, against a ceiling of 70,002 (below). Its container's CPU median was at most 17.12 % of one CPU (x200).
- **Up to x100 the pipeline kept up.** Pipeline rows/s stayed within a few percent of the asked rate (x100: 2,498.52 of 2,640; the difference is the files still in flight at the window's end, which the next batches committed: the backlog cleared 7 s after the generator ended, `x100_results.txt`). The steady p95 rose only from 7.21 s (x1) to 9.37 s (x50) and 12.00 s (x100): the batch itself got longer (batch p95 0.53 s to 3.67 s), the 2 s settle and 5 s trigger stayed the same.
- **Emails.** None in any step that stayed OK, except the planned stop in x3. One FIRE and one RESOLVED for each breach episode: x3's planned stop, x200, the midpoint (6 in all, `alert_emails.txt`; Mailpit held 0 before the test, `mailpit_before.json`).

### The breaking point, and what gave out first

**The job broke between 2,640 events per second (x100: OK, steady p95 12.00 s) and 3,734 (midpoint: BROKEN, steady p95 154.65 s).** In tripling terms: 2,640 / 26.38 = 100 times today's rate held; 3,734 / 26.38 = 141.5 times did not. The highest sustained throughput measured is 2,498.52 rows/s (x100); the midpoint's 2,489.24 and x200's 1,882.54 rows/s were not sustained, because the backlog kept growing during those steps.

**How it broke: a runaway, not a crash.** At x200 the first batch of the step, batch 571, already took 6.0 s, longer than the 5 s trigger. So the next batch found more files waiting, took longer, and so on (`x200_results.txt`, from the job log):

| Batch | Files | Rows | Took | driver ms | write ms | recount ms | metrics+commit ms |
|---|---|---|---|---|---|---|---|
| 570 (last of x100) | 167 | 14,013 | 3.3 s | 1,647 | 635 | 1,016 | 21 |
| 571 | 249 | 20,223 | 6.0 s | 3,388 | 1,176 | 1,398 | 26 |
| 572 | 503 | 40,880 | 9.6 s | 5,690 | 2,253 | 1,486 | 110 |
| 573 | 903 | 72,807 | 15.8 s | 8,854 | 5,092 | 1,790 | 68 |
| 574 | 1,521 | 124,951 | 24.6 s | 13,295 | 9,295 | 1,880 | 137 |
| 575 | 2,473 | 198,597 | 39.1 s | 24,766 | 10,851 | 3,251 | 204 |
| 576 | 4,225 | 341,966 | 87.0 s | 53,920 | 26,110 | 5,791 | 1,182 |
| 577 | 5,803 | 467,875 | 105.4 s | 60,536 | 36,722 | 7,063 | 1,040 |

The job never failed: 0 ERROR lines in its log during the test (`job_log.txt`), and every backlog cleared within the 5 minutes (x200: 220 s after the generator ended; midpoint: 123 s, `x200_results.txt`, `mid_results.txt`).

**What grew first: the driver side, on a container that was already out of CPU.** The time split per step (medians, ms; `steps/summary_table.txt`):

| Step | Rows/batch (median) | driver | write | recount | metrics+commit |
|---|---|---|---|---|---|
| x1 | 118 | 215.0 | 10.0 | 23.0 | 6.0 |
| x3 | 394 | 227.0 | 20.0 | 56.0 | 7.0 |
| x3flash | 799 | 195.0 | 31.0 | 164.0 | 6.0 |
| x10 | 1,352 | 257.0 | 54.0 | 344.0 | 6.0 |
| x20 | 2,698 | 254.0 | 96.0 | 137.0 | 7.0 |
| x50 | 6,594 | 673.0 | 305.0 | 336.0 | 11.0 |
| x100 | 13,125 | 1,311.5 | 688.0 | 852.0 | 20.0 |

- The **driver** part is largest at x1, x3, x3flash, x50 and x100; recount is largest at x10 and x20. From x100's median to batch 571, the first batch over the trigger, it grew by 3,388 - 1,311.5 = 2,076.5 ms, against 1,176 - 688 = 488 ms for the write and 1,398 - 852 = 546 ms for the recount. Per row it went from 1,311.5 / 13,125 = 0.100 ms (x100) to 3,388 / 20,223 = 0.168 ms (batch 571).
- At x100 the spark container already used a median of 152.94 % of its 200 % (max 198.19 %); at x200 195.25 % (`x100_results.txt`, `x200_results.txt`). `top` inside the container every 30 s during x200 shows Spark's JVM at up to 171.7 % and the job's Python driver at 22.9 to 71.7 %, with the PySpark workers running the UDF at up to 69.0 % each; during the midpoint the JVM reached 161.6 % and the driver 102.0 % (`steps/x200_top.txt`, `steps/mid_top.txt`; PID 24286 is the JVM, 24338 the driver, `top_idle_after_x100.txt` lists them). So the part of the batch that runs on the job's 2 CPUs (reading files, the UDF, `collect()`, `assemble_batch`, `first_copies`) ran out of CPU first.
- The database did not: its CPU maximum was 97.53 % at x200 and 123.56 % at the midpoint, of the host's 8 CPUs, with no limit set.
- **The recount grows with the rate, not with the batch.** Every batch recounted 24 to 27 scoreboard minutes, because about 3 % of events arrive 2 to 24 minutes late, and a recount counts every `raw_events` row of each minute it touches. At x200 a minute held up to 299,798 rows (`recount_minutes.txt`). That is why the midpoint's first batch, 43 files and 3,426 rows, spent 3,253 ms in the recount: its late events fell into x200's minutes. The recount was 23 ms at x1 and 852 ms at x100 (median). It was not what broke first, but it is a cost that rises with the volume per minute, whatever the batch size (ADR-002's recount, not an increment).
- **Between batches the driver is not idle at this folder size.** With 15,257 files in `landing/` and no feed at all, the job's Python driver used 15.0 to 18.3 % of a CPU (`top_idle_after_x100.txt`). Between batches it only runs the settler, which looks at every file in `landing/` every 0.5 s, and a once-a-second check of the query, so the settler's scan is the likely cause. That is an inference: it was not profiled.

### Catch-up after an outage at x3 (`x3_results.txt`, `timeline.txt`, `alert_emails.txt`)

Generator at 79 events per second for 8 minutes from 20:46:05Z. Graceful stop at 4:00 (20:50:05Z: `pkill` exit code 0; the job logged `stopped (exit code 0)` at 20:50:07Z). Restart at 6:03 (20:52:08Z; 3 s late against 6:00, launch delay), same command and stream; the job logged `starting` at 20:52:11Z and `stream raw_events_v1 started` at 20:52:17Z.

| Measure | Value |
|---|---|
| First batch after the restart | batch 304: 138 files, 10,562 rows |
| Its duration (`committed_at - batch_started_at`) | 5.33 s (20:52:23.360Z to 20:52:28.693Z) |
| Its time split | driver 4,556 ms, write 475 ms, recount 281 ms, metrics+commit 16 ms |
| Its oldest file waited | 145.8 s (the job's WARNING "over the 30s bar", expected after an outage) |
| Restart requested to its commit | 20.69 s |
| Spark container memory around it | 605.1 MiB at 20:52:23Z, 837.8 MiB at 20:52:29Z (JVM just started); 1,242.1 MiB is the step's maximum |
| Fresh again | See table detail 2 below. |
| Last minute of the step | p95 7.44 s |
| Emails | exactly 1 FIRE (20:50:44.713Z, oldest file waiting 42 s) and 1 RESOLVED (20:52:44.704Z, breach 120 s) |

Table details (moved out of long cells; no observations omitted):

- **Table detail 2, Fresh again / Value:** the first full minute of files (by landing time, in 5 s steps from the restart) with p95 under 10 s runs from 10.0 s to 70.0 s after the restart (p95 8.01 s). By 70 s after restart, one complete minute of files was fresh.


The steady part (0:30 to 4:00) had p95 7.40 s. Files committed after the stop are outage-affected and are not in it, as in Phase 6.

### The generator's ceiling (`generator_ceiling.txt`)

In a throwaway container writing to that container's own `/tmp` (its own disk layer, not the landing volume), asked for 1,000,000 events per second for 0.5 minutes: `achieved 70,002 events/s ... over 30.0s`, 2,100,157 rows in 25,966 files. That is 70,002 / 26.38 = 2,654 times today. Every step asked for far less, so x500 (13,200) would also have been below it; it was not run because the ladder stopped at x200.

### The simpler design's cleaning cost (`bench_clean.txt`)

`jobs/tools/bench_clean.py` times, in ONE Python process pinned to ONE CPU, the same per-line work the job does: `split_file_lines`, `clean_line`, dropping header lines, building the rows, then `first_copies` over the batch. The input was the 400 `cohort_1` files from Phase 6 (`--last-seq 401`), read into memory before the clock started, one batch, 3 repeats:

| Repeat | Data lines | Seconds | Lines per second |
|---|---|---|---|
| 1 | 31,657 | 0.695 | 45,535 |
| 2 | 31,657 | 0.679 | 46,592 |
| 3 | 31,657 | 0.643 | 49,201 |
| Median | | 0.679 | **46,592** (21.5 microseconds per line) |

This is the per-line Python cost a single-process design would pay (no database). ADR-004 combines it with the database time per row from the time split above.

### What `maxFilesPerTrigger` would buy (a recommendation, not tested)

The job sets no `maxFilesPerTrigger`, so after a backlog a batch takes every waiting file. The largest batch measured was batch 577: 5,803 files, 467,875 rows, 105.4 s (driver 60,536 ms, write 36,722 ms), with the spark container at up to 2,526.2 MiB during x200 (`x200_results.txt`). The largest batches that kept within the trigger were x100's: up to 183 files and 14,603 rows, at most 4.21 s (`x100_results.txt`).

- **What it would buy:** bounded batches. A cap of about 160 to 180 files (x100's batch size) would keep each batch near the 2.85 s median and 4.21 s worst measured at x100, and bound the driver's memory per batch. A catch-up after an outage would come as a series of short batches, each committing and becoming queryable, instead of one long one. In x3 the catch-up batch (138 files) was already within such a cap.
- **What it would not buy:** throughput. The job sustained about 2,500 rows/s (2,498.52 at x100); a cap does not make the driver faster. Above that rate a capped job falls behind just the same, only in smaller steps: by estimate, 170 files x 81 rows per file (x100's 633,676 rows / 7,826 files) = 13,770 rows per batch, so with one batch at a time the cap allows roughly 13,770 / 5 s = 2,754 rows/s, about the same ceiling. Estimate only.

### Proof that nothing was lost (`reconcile.txt`)

After the last step, with nothing waiting: `RESULT: PASS`, exit code 0, pending 0. 42,072 files, 3,416,596 data lines: 0 lost, 0 twice, 0 invented, every file read whole, and the scoreboard equal to a fresh recount (3,312,744 + 13,397 too late = 3,326,141 `raw_events` rows). 3,416,596 is the 31,657 rows already there from Phase 6 plus the 3,384,939 rows written by the nine steps (4,754 + 37,936 + 37,997 + 63,457 + 126,800 + 316,846 + 633,676 + 1,267,299 + 896,174).

The first reconcile attempt, with the job still running, was killed by the spark container's memory limit (exit code 137; `reconcile_attempt1_job_running.txt`). The container hit 4,096 MiB of its 4,096 MiB; the kernel killed reconcile, and the job kept running (`reconcile_memory.txt`). After a graceful stop of the job (exit code 0), the second attempt passed, but it too took the container to 4,095 MiB. At this volume (3.4 million rows) `reconcile.py` needs the job stopped, or a container of its own.

## Before / after

Before: Phase 6, at today's rate only (`latency_report.md`). After: this report. At x1 the latency matches Phase 6 (p95 7.21 s against 7.33 s). The answer to the brief's planning case: x3 (p95 7.40 s) and x3 plus a flash sale (p95 7.64 s) both meet the 30 s target with no change; the headroom to the breaking point is between 100 and 141.5 times today's rate.

## Caveats

- **One run per step.** Variance is unknown; the breaking point is bracketed (2,640 OK, 3,734 broken), not measured exactly.
- **The data grew during the test, and later steps ran on a bigger table and folder.** At the start: 400 files in `landing/`, `raw_events` 30,788, `quarantine` 536, `scoreboard` 403, `pipeline_metrics` 219, `pipeline_file_metrics` 400, database 22 MB (`preflight_db.txt`, `preflight_disk.txt`). At the end: 42,072 files, `raw_events` 3,326,141, `quarantine` 55,728, `scoreboard` 1,250, `pipeline_metrics` 588, `pipeline_file_metrics` 42,072, database 1396 MB (`final_db.txt`, `final_disk.txt`). The settler and Spark's file listing scan the whole folder, so x200 and the midpoint ran on a folder 30 to 100 times bigger than x1's.
- **Order effects.** The midpoint ran right after x200, so its recount covered x200's heavy minutes (see above). A midpoint run on its own, on a fresh table, might hold a little longer. The breaking point is stated for this sequence.
- **The CPU medians below x50 are not reliable.** The sampler's period (about 5.0 to 5.3 s, `docker stats` itself takes a second or two) is close to the 5 s trigger, so samples can lock onto the batches or between them. x1's Spark median of 47.78 % against x3flash's 2.61 % is that effect: at x1 nearly every sample from 20:42:53Z to 20:45:08Z caught a batch, and after x3's restart they did not (`docker_stats.csv`). From x100 up the container is busy all the time and the medians mean what they say. The maximums are spot values, not true peaks.
- `committed_at` is stamped by the last statement before COMMIT, so the COMMIT itself (a few milliseconds; the metrics+commit part was 6 to 20 ms at the median up to x100) is not in landed to queryable.
- All containers run on one Docker host, so file times and the database clock are the same clock; in production, clock skew between storage and the database would go into the figures.
- The load cohorts (`load_x1` ... `load_mid`) are not `cohort_1`: the same generator with a different seed, so the same mix of defects (rows per file 80.5 to 83.4, flash 165.9), not the same events.
- The generator ceiling was measured writing to the container's own `/tmp`, not the landing volume, and with no job running. It is the generator's limit, not the volume's.
- The settler's cost and the recount's dependence on events per minute are inferences from the log, `top` and the per-minute counts; neither was profiled.
- Spark ran in local mode on 2 CPUs. Nothing here measures a cluster.

Runtime versions are pinned in `spark/Dockerfile` (Spark, Scala, Java and psycopg) and `docker-compose.yml` (PostgreSQL, Mailpit and the optional broker). Host Engine/kernel versions above are measured environment facts, not portable pins. This run used simulated events; all sales values are illustrative.
