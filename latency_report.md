# Landed-to-queryable latency report

## Target

Every file that lands in the feed is queryable in PostgreSQL within 30 seconds of landing (the brief's freshness target; `FRESHNESS_BAR_S = 30` in `jobs/stream_job.py` and `jobs/tools/status.py`). The scoreboard is updated in the same transaction as `raw_events`, so "queryable" covers both.

## Method

**Hardware and containers** (`evidence/phase6/environment.txt`):

| Item | Value |
|---|---|
| Host CPU | 11th Gen Intel Core i7-1165G7 @ 2.80GHz, 4 cores, 8 logical processors |
| Host RAM | 16,893,386,752 bytes (15.73 GiB) |
| Docker | Docker Engine server 29.9.3 on WSL2 (`evidence/phase6/environment.txt`; kernel 6.18.58.1-microsoft-standard-WSL2), 8 CPUs, 8,186,920,960 bytes (7.62 GiB) for all containers |
| Spark container | `cpus: 2` and `mem_limit: 4g` (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g` in `.env`; Docker applied NanoCpus 2000000000 and Memory 4294967296), `SPARK_DRIVER_MEMORY=2g`; Spark 4.1.3 in local mode |
| Database | PostgreSQL 16 (`postgres:16`), `shared_buffers=256MB`, no CPU or memory limit |
| Feed and checkpoints | Docker volumes `lab5b_spark_landing` and `lab5b_spark_checkpoints` (`LANDING_DIR=spark_landing`, `CHECKPOINT_DIR=spark_checkpoints`), not the OneDrive folder |

**What was timed.** For each file: from `file_landed_at` (the file's modification time, which Spark reads as `_metadata.file_modification_time`; the generator writes `.<name>.partial` and renames it, so this is when the file was complete) to `committed_at` of the batch that loaded it (PostgreSQL's `clock_timestamp()`, stamped as the last statement before the batch's COMMIT). This is the `file_latency` view (`sql/040_pipeline_metrics.sql`), column `landed_to_queryable_s`. For each batch, `pipeline_metrics` also gives `batch_started_at` (the driver's clock when Spark hands the batch to `foreachBatch`) and `oldest_file_landed_at`, which split the time into waiting for the batch and time in the batch.

**The run.** One run of 20 minutes on 2026-12-20, from a clean start (no files, no checkpoint, empty tables: `evidence/phase6/fresh_start.txt`). The job started cold (new JVM, empty checkpoint, default stream `raw_events_v1`) at 19:55:31Z, 41 s before the generator, and no batch was dropped from the figures as warm-up. The generator ran with its defaults (`--cohort cohort_1`, a file every 3 s, 20 minutes) from T0 = 19:56:12Z to 20:16:15Z: 400 files, 31,657 rows (`evidence/phase6/generator_run.txt`). At about T0 + 12 min (20:08:16Z) the job was stopped gracefully on purpose, while the generator kept running, to rehearse the freshness alert. It was restarted at 20:09:58Z with the same command and stream (`evidence/phase6/timeline.txt`). The files are split into three groups:

- **Steady state:** files committed before the stop (the first run's batches).
- **Outage-affected:** files committed after the stop that landed before the restart's first commit (20:10:13.653Z). That is 1 file that landed just before the stop and was not committed yet, plus 39 that landed during the outage (`latency_queries.txt`, Q3). This is the forced breach, not normal operation.
- **After restart:** files that landed at or after the restart's first commit.

**Figures reported:** median (p50), p95 (`percentile_cont`) and worst (max) per file, from one run each.

**How to reproduce** (from the repo root; the commands that produced `evidence/phase6/`):

```powershell
docker compose --profile alerts up -d mailpit
docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py                       # terminal 1: the job
docker compose run -d --rm --name kloudkart_alert spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py
docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing   # terminal 2: 20 min
docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'                              # at about T0 + 12 min: forced breach
docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py                       # about 90 s later: restart
docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py                       # after the generator ends: exit 0
```

Then, from Git Bash, the latency queries (read-only; edit `stop_at` at the top of the file to the "stop requested" time in your job log):

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c 'psql -X -a -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB 2>&1' < sql/checks/phase6_latency.sql > evidence/phase6/latency_queries.txt
```

## Results

Per file, landed to queryable (`evidence/phase6/latency_queries.txt`, Q2):

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Steady state (240 files) | 1 | 5.07 s | 7.33 s | 9.85 s | Yes: 0 of 240 files at 30 s or more |
| Outage-affected: the forced breach, job stopped on purpose (40 files) | 1 | 60.60 s | 113.36 s | 119.22 s | No, as expected: 30 of 40 files at 30 s or more, all of them waiting while no job ran |
| After restart (120 files) | 1 | 5.25 s | 7.37 s | 7.66 s | Yes: 0 of 120 files at 30 s or more |
| Overall (400 files) | 1 | 5.32 s | 59.25 s | 119.22 s | No, only because of the forced breach: the 30 files at 30 s or more are all outage-affected |

The run in numbers (Q6, Q7): 219 batches (0 empty), 400 files, 31,657 rows read = 30,788 inserted + 333 duplicate + 536 quarantined; 128 of the inserted rows too late for the scoreboard. Reconcile passed with nothing pending (`evidence/phase6/reconcile.txt`: `RESULT: PASS`, exit code 0).

**The batch budget, steady state** (144 batches with files; Q4). The design budget is 2 s settle + up to 5 s trigger + the batch's own time:

| Part | p50 | p95 | Worst |
|---|---|---|---|
| Waiting for the batch (`batch_started_at - oldest_file_landed_at`) | 5.88 s | 7.21 s | 8.10 s |
| In the batch (`committed_at - batch_started_at`) | 0.19 s | 0.33 s | 1.76 s |
| The batch's oldest file, landed to committed (`committed_at - oldest_file_landed_at`) | 6.10 s | 7.50 s | 9.85 s |

Waiting for the batch is the settle (2 s, checked every 0.5 s, so 2.0 to 2.5 s) plus the wait for the next 5 s trigger plus Spark's planning before it calls `foreachBatch`: at most about 2.5 + 5 = 7.5 s before planning. The time in the batch (read, clean, one transaction) was 0.19 s at the median. All three worst values come from one batch, batch 0, the job's first batch after a cold start (Q4b): it waited 8.10 s and took 1.76 s, 8.10 + 1.76 = 9.86 s, which is its oldest file's 9.85 s with rounding. The next worst batch, batch 3, waited 7.22 s and took 0.50 s, for 7.73 s. The headroom to 30 s is 30 - 9.85 = 20.15 s. For comparison, the restart's catch-up batch 144 (38 files, 3,115 rows) waited 117.03 s and took 2.19 s in the batch (Q5).

**Phase 7 baseline: the normal rate.** The generator's run time from `generator_run.txt`: `duration : 20 min`, first file `events_000002_20261220T195612.csv`, last file `events_000401_20261220T201612.csv`, so 19:56:12 to 20:16:12 = 1,200 s.

- Rows written: 31,657 / 1,200 s = **26.38 events per second** (one file every 3 s; 400 files / 1,200 s = 0.33 files per second).
- Events inserted over the same time: 30,788 (Q6) / 1,200 s = **25.66 events per second**. The difference is the 333 duplicates and 536 quarantined lines in the feed: 30,788 + 333 + 536 = 31,657.

**Resources** (`evidence/phase6/resources_summary.txt`, from `docker_stats.txt`, one `docker stats --no-stream` sample every 33 to 34 s). CPU 100 % = one CPU; the Spark container's limit is 2 CPUs = 200 %. The Spark container also runs the generator.

| Window | Container | Samples | CPU median | CPU max | Memory median | Memory max |
|---|---|---|---|---|---|---|
| Steady state (19:56:12 to 20:08:16) | spark | 21 | 1.01 % | 93.45 % | 778.0 MiB | 795.8 MiB |
| Steady state | db | 21 | 0.64 % | 9.02 % | 70.7 MiB | 71.2 MiB |
| Catch-up (restart 20:10:02 + 60 s) | spark | 2 | 95.80 % | 190.51 % | 520.3 MiB | 725.3 MiB |
| Catch-up | db | 2 | 0.01 % | 0.02 % | 71.9 MiB | 72.6 MiB |
| After restart (20:11:02 to 20:16:15) | spark | 9 | 1.74 % | 79.57 % | 773.6 MiB | 789.7 MiB |
| After restart | db | 9 | 0.04 % | 4.65 % | 74.7 MiB | 84.1 MiB |

The catch-up maximum of 190.51 % (20:10:04) is the JVM starting, not the catch-up batch. That batch ran from about 20:10:11 to 20:10:13 and no sample fell inside it. The Spark container used under 0.8 GiB of its 4 GiB, and the median CPU was about 1 % of one CPU: at this rate the job is idle most of the time.

**The freshness alert** (`evidence/phase6/alert_log.txt`, `mailpit_messages.json`, `email_firing.txt`, `email_resolved.txt`). Settings: threshold 30 s, a check every 15 s, RESOLVED after 2 healthy checks.

| Event (UTC) | Time | Source |
|---|---|---|
| First file left waiting lands (`events_000242_20261220T200814.csv`) | 20:08:14.432 | Q1 |
| Last commit before the stop | 20:08:15.228 | Q1 |
| Graceful stop requested | 20:08:16 | `job_log.txt` |
| Job stopped, exit code 0 | 20:08:17 | `job_log.txt`, `job_console_1.txt` |
| FIRE accepted by Mailpit (12 files waiting, oldest 33 s) | 20:08:47.591 | `mailpit_messages.json` |
| Restart requested | 20:09:58 | `timeline.txt` |
| Job logs "starting raw_events_v1" | 20:10:02 | `job_log.txt` |
| First commit after the restart (catch-up batch 144) | 20:10:13.653 | Q1 |
| RESOLVED accepted by Mailpit | 20:10:32.583 | `mailpit_messages.json` |

- Detection delay: stop to FIRE 47.591 - 16 = 31.6 s; first waiting file landed to FIRE 47.591 - 14.432 = 33.2 s. The most it can be is threshold + check interval = 30 + 15 = 45 s.
- Restart to RESOLVED: 20:09:58 to 20:10:32.583 = 34.6 s (30.6 s from "starting", 18.9 s from the first commit: 32.583 - 13.653 = 18.93 s).
- The breach as the alert saw it: FIRE to RESOLVED = 105 s (20:08:47 to 20:10:32). No commit for 20:10:13.653 - 20:08:15.228 = 118.4 s.
- Emails: exactly 2, 1 FIRING and 1 RESOLVED. None in steady state: Mailpit held 0 messages each time it was checked before the stop, and the FIRING email (20:08:47) is the earlier of the only 2 messages in `mailpit_messages.json`.

## Before / after

Not applicable: first measurement; Phase 7 load test compares against this run.

## Caveats

- `committed_at` is stamped by the last statement before COMMIT, so the COMMIT itself (a few milliseconds) is not counted in landed to queryable.
- `file_landed_at` comes from the file's modification time and `committed_at` from PostgreSQL's clock. Here both run on the same Docker host (one WSL2 kernel), so they share a clock. In production the feed's storage and the database may be on different machines, and clock skew between them would go straight into the figures.
- Landing and checkpoints are Docker volumes, not the OneDrive folder. Docker Desktop's shared Windows folders are slower, and these figures do not apply to them.
- One run only, so the p95 and worst figures come from 240 steady-state files and 144 batches; a second run could differ.
- The generator's default rate only (about 26 events per second). Phase 7 covers load.
- The steady-state group includes the job's first batches after a cold start; nothing was removed as warm-up. The cold first batch (batch 0) is the steady-state worst, 9.85 s (Q4b).
- The outage-affected group is the forced breach (a deliberate stop of about 2 minutes). Its figures measure how long the outage lasted, not how fast the pipeline is.
- The resources are single `docker stats` samples every 33 to 34 s. They catch the job mostly between its short batches, so the medians are low and the maximums are spot values, not true peaks. The Spark container's figures include the generator.

Runtime versions are pinned in `spark/Dockerfile` (Spark, Scala, Java and psycopg) and `docker-compose.yml` (PostgreSQL, Mailpit and the optional broker). Host Engine/kernel versions above are measured environment facts, not portable pins. This run used simulated events; all sales values are illustrative.
