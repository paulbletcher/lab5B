# Kloud Kart: Module 5B (Spark Structured Streaming into PostgreSQL)

On call, or operating the pipeline: start with [runbook.md](runbook.md) (start, stop, health, recovery).

## Reading order

1. [memo_to_nana.md](memo_to_nana.md): the one-page memo the client reads.
2. [data_findings.md](data_findings.md): every problem in the feed, reconciled row by row.
3. [decisions/](decisions/): the ADRs (writing to PostgreSQL, duplicate safety, late data, "Is Spark justified at this volume?").
4. [latency_report.md](latency_report.md) and [load_test_report.md](load_test_report.md): the measurements.
5. [improvement.md](improvement.md): the "carts filling, purchases not" alert.
6. [runbook.md](runbook.md) and [postmortem.md](postmortem.md): operations and the whole-container kill rehearsal report.
7. [docs/decision_log.md](docs/decision_log.md): every design decision by number; code comments and ADRs cite these numbers (for example `decision 3.8`).

The instructor runs both drills without warning; neither had happened by the submission deadline. Both were rehearsed in Phase 5 with reconcile proof: [Drill 1](evidence/phase5/drill1/), [Drill 2](evidence/phase5/drill2/), and a [whole-container kill recovered by a fresh session using only the runbook](evidence/phase5/runbook_cold_test/attempt_2/). The [post-mortem](postmortem.md) covers that rehearsal.

The clean rebuild from nothing (`docker compose down -v`) was not done before submission. See [Start again from nothing](#start-again-from-nothing) for the reset steps, then follow the run order above that section.

## Setup

1. Copy `.env.example` to `.env` (if `.env` does not exist) and fill in the password fields yourself. `.env` is gitignored. Never commit credentials.
2. To reproduce the measured volume setup, set `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints` in `.env` before starting the services.
3. Code reads credentials only from environment variables: `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.

## Start / stop

```powershell
docker compose up -d --build   # start
docker compose down            # stop
```

Create the database tables, then run the database tests, from the repo root in Windows PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1   # create tables (safe to re-run)
powershell -ExecutionPolicy Bypass -File .\scripts\test_db.ps1   # run sql\tests\*.sql (leaves no trace)
```

`init_db.ps1 -Reset` drops and recreates every pipeline table, which deletes all loaded data. Clear the Spark checkpoint too before restarting the job, or Spark will skip files it has already processed.

## Run the Python tests

Run all suites from the repo root once the tables exist, with no job running. The database tests roll back their table changes. Start Mailpit first because the cart-alert database test sends two test emails:

```powershell
docker compose --profile alerts up -d mailpit
```

```powershell
docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark sh -c 'for t in /opt/kloudkart/jobs/tests/test_*.py; do python3 $t || exit 1; done'
```

The suites in `jobs/tests/`: `test_cleaning.py`, `test_batch.py`, `test_config.py`, `test_settler.py`, `test_writer.py`, `test_reconcile.py`, `test_status.py`, `test_freshness_alert.py` and `test_cart_alert.py` need no database. `test_writer_db.py`, `test_rebuild_scoreboard.py` and `test_cart_alert_db.py` use the database (rolled back); run them only with no job running. The cart-alert database test also needs Mailpit (`docker compose --profile alerts up -d mailpit`).

## Run the pipeline

For the measured setup, set `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints` in `.env` before building. The checked-in `.env.example` defaults to host folders instead. The commands below use the measured setup: the generator writes to the landing volume from inside the Spark container.

1. Complete "Setup", build/start the services, initialize the tables and run the database and Python tests above, with no job running. Start Mailpit before the cart-alert database test.
2. Start the job (terminal 1). It keeps running until you stop it (see "Stop the job" below):
   ```powershell
   docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py
   ```
   Options: `--trigger-seconds N` (default 5), `--stream-name NAME` (default `raw_events_v1`; also names the checkpoint folder; after a switch-over to a new checkpoint the current name is the one `jobs/tools/status.py` prints, see [runbook.md](runbook.md)) and `--log-file PATH` (where the job also appends its log lines; default `/opt/kloudkart/checkpoints/logs/stream_job.log`, the fixed log that `status.py` and the runbook read, so normally leave it out; copy the log out with `docker compose cp`).
3. Start the freshness alert and its mail catcher (Mailpit, inbox at http://localhost:8025). The alert runs in a container of its own; see [runbook.md](runbook.md), "Freshness alert":
   ```powershell
   docker compose --profile alerts up -d mailpit
   docker compose run -d --rm --name kloudkart_alert spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py
   ```
   Check it: `docker ps --filter name=kloudkart_alert`, or one check by hand with `docker compose exec spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py --once` (exit 0 healthy, 1 breached, 2 could not check). Stop it: `docker stop kloudkart_alert`.
4. Start the feed (terminal 2), for example 3 minutes:
   ```powershell
   docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 3
   ```
5. Re-upload test (the outage replay): `docker compose exec spark python3 /opt/kloudkart/event_generator.py --replay /opt/kloudkart/landing --out /opt/kloudkart/landing`

6. Check the numbers with reconcile (below); for the final check, stop the feed and let the job catch up. Then stop the job gracefully as in "Stop the job".

How files flow: the generator writes into `landing/`. The job's settler thread hard-links each file into `landing/ready/` once it has not changed for 2 seconds (so Spark never reads a half-written file), and Spark reads only `landing/ready/`. The originals stay in `landing/`, so `--replay` works as documented. Each batch is logged with its counts.

### Check the numbers (reconcile)

`jobs/tools/reconcile.py` opens the feed files itself and checks them against `raw_events`, `quarantine`, the per-file metrics and the scoreboard: nothing lost, nothing counted twice, nothing invented, every line of every file read, and the scoreboard equal to a fresh recount of the on-time events in `raw_events` (with scoreboard + too late = `raw_events`). It runs in the Spark container because the feed is in a Docker volume:

```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py
```

It is read-only (it only SELECTs, in one snapshot) and safe to run while the job and the generator are running. Once the tables hold millions of rows, stop the job first: it shares the Spark container's 4 GiB, and after the Phase 7 load test reconcile ran out of memory next to a running job ([runbook.md](runbook.md), "reconcile.py"). Files the snapshot shows as processed are checked; files the job has not processed yet are listed as pending with their age. Options: `--landing PATH` and `-v`. The report goes to standard output, log lines to standard error.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | PASS: every check passed and no file is pending |
| 1 | FAIL: at least one check failed (even if files are also pending) |
| 2 | Could not run: database unreachable, landing folder missing, or an unexpected error |
| 3 | PASS so far: every check passed, but some files are still pending |

Take final evidence with nothing pending (exit code 0): stop the generator, let the job catch up, then run it.

To save a run as evidence, from Git Bash at the repo root (put any options inside the quotes, after `reconcile.py`):

```bash
MSYS_NO_PATHCONV=1 docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/reconcile.py 2>&1' > evidence/phase5/reconcile_phase4_data.txt; echo "exit code: $?"
```

Docker carries standard output and standard error separately, so joining them outside the container can put log lines out of order; `2>&1` inside the container joins them there, and the report comes before the final log line.

### Rebuild the scoreboard

`jobs/tools/rebuild_scoreboard.py` recounts every minute of the scoreboard from `raw_events`, count and value (`value_ghs`), with the same query the job uses after each batch, and overwrites the cells, in one transaction:

```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/tools/rebuild_scoreboard.py
```

Run it with no job running. It locks the scoreboard first, so a job that is running anyway can't leave a stale cell, but the lock is a safety belt, not a licence. It needs `sql/035_scoreboard_value.sql` applied. Option: `-v`.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | Done: every cell recounted, no stale cells |
| 1 | Done (the recount is committed), but stale cells were found: cells with no on-time events behind them, listed and not deleted |
| 2 | Could not run: database unreachable, `value_ghs` missing (apply `sql/035_scoreboard_value.sql` first), or an unexpected error; nothing changed |

### Stop the job

Graceful stop, from another terminal (exit code 0; the log ends with `stopped (exit code 0)`):

```powershell
docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'
```

This sends the stop signal only to the job's Python process, which then stops the stream and Spark itself. Ctrl-C in the job's own terminal is just as safe for the data (an unfinished batch rolls back; a finished one is never loaded twice), but it also reaches Spark's Java launcher, which then exits with code 130 ("ended by Ctrl-C") before the job can log its last line.

### Start again from nothing

Stop the job (see above) and the freshness alert (`docker stop kloudkart_alert`) first, then:

```powershell
docker compose exec spark sh -c 'rm -f /opt/kloudkart/landing/*.csv /opt/kloudkart/landing/.*.partial /opt/kloudkart/landing/ready/*.csv'
docker compose exec spark rm -rf /opt/kloudkart/checkpoints/<every stream folder status.py lists>
docker compose exec spark rm -f /opt/kloudkart/checkpoints/alerts/freshness_state.json
powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1 -Reset
```

The stream folders are `raw_events_v1` and any other name `status.py` lists under "Checkpoints", retired ones included. Leave `logs/` alone. Start the alert again afterwards.

Always clear all three together: files, checkpoint and tables. A checkpoint without its tables, or tables without their checkpoint, no longer describe the same data.

## Load test

How the Phase 7 load test was run; the results are in [load_test_report.md](load_test_report.md) and [decisions/ADR-004-is-spark-justified.md](decisions/ADR-004-is-spark-justified.md), the evidence in `evidence/phase7/`. Run everything from Git Bash at the repo root, in this order. It changes no job setting. It fills the landing volume and the tables with load data (about 42,000 files and 3.3 million rows in Phase 7), so run it only where that is acceptable.

1. With the job stopped, the generator's ceiling, in a throwaway container writing to that container's own `/tmp` (not the landing volume):
   ```bash
   MSYS_NO_PATHCONV=1 docker compose run --rm -T spark sh -c 'python3 /opt/kloudkart/event_generator.py --cohort load_ceiling --out /tmp/gen_ceiling --rate 1000000 --minutes 0.5 2>&1' > evidence/phase7/generator_ceiling.txt
   ```
2. The single-process cleaning benchmark (read-only, no database; `--last-seq 401` keeps it on Phase 6's `cohort_1` files):
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/bench_clean.py --last-seq 401 2>&1; echo "exit code: $?"' > evidence/phase7/bench_clean.txt
   ```
3. Start the job (terminal of its own) and the freshness alert as in "Run the pipeline", and check that `status.py` says HEALTHY with nothing waiting.
4. Start the `docker stats` sampler (every 5 s, one CSV line per container; leave it running until the end):
   ```bash
   bash scripts/stats_sampler.sh evidence/phase7/docker_stats.csv 5
   ```
5. Each step of the ladder: free-disk check (stops under 3 GB), the generator in its own container `kloudkart_gen` with cohort `load_<label>`, start and end in `evidence/phase7/steps/timeline.txt`, then wait until nothing is waiting (at most 300 s) and 30 s idle:
   ```bash
   bash scripts/run_load_step.sh x1 26 3
   bash scripts/run_load_step.sh x3flash 158 4 --flash-sale
   bash scripts/run_load_step.sh x10 264 4     # then x20 528, x50 1320, x100 2640, x200 5280; mid = the midpoint
   ```
   The x3 step (79 per second, 8 minutes) was run by hand for the catch-up test: the same generator command as in `scripts/run_load_step.sh`, a graceful stop of the job at 4:00 (`pkill -INT`, see "Stop the job") and a restart at 6:00 with the same command and stream.
6. After each step, the step's figures (read-only; the times from `timeline.txt`; `restart_at` only for x3, where `steady_end` is the stop time), then the summary with the verdict:
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c "psql -X -a -v ON_ERROR_STOP=1 -v t_start=<START> -v t_end=<END> -v steady_end=<END> -U \$POSTGRES_USER -d \$POSTGRES_DB 2>&1" < sql/checks/phase7_load.sql > evidence/phase7/steps/<label>_sql.txt
   MSYS_NO_PATHCONV=1 docker compose exec -T spark cat /opt/kloudkart/checkpoints/logs/stream_job.log > <a local copy of the job log>
   python scripts/phase7_step_summary.py --label <label> --asked <rate> [--flash] --t-start <START> --t-end <END> --steady-end <END> --cleared-at <the DRAINED time in steps/<label>_drain.txt> --job-ok yes --log <the local copy> --log-since <the job's start time>
   ```
7. At the end, every step in one table:
   ```bash
   python scripts/phase7_table.py x1 x3 x3flash x10 x20 x50 x100 x200 mid > evidence/phase7/steps/summary_table.txt
   ```
8. Reconcile with nothing waiting. **Stop the job first** at this volume: with the job running, reconcile was killed by the spark container's 4 GiB memory limit (see [runbook.md](runbook.md), "reconcile.py"). Then stop the sampler (Ctrl-C), the alert and Mailpit.

The job's log line for every batch ends with its time split, `split ms: driver N, write N, recount N, metrics+commit N` (what each part covers: [load_test_report.md](load_test_report.md), "Method").

## Folder map

| Path | Purpose |
|---|---|
| [spark/](spark/) | Dockerfile for the Spark image |
| [jobs/](jobs/) | Mounted into Spark at `/opt/kloudkart/jobs`. Everything Spark runs lives here |
| [sql/](sql/) | Database DDL, run in numeric order |
| [scripts/](scripts/) | Host-side scripts (not run in Spark) |
| [landing/](landing/) | Generator output (gitignored). Unused while `.env` sets `LANDING_DIR=spark_landing` (a Docker volume); the job reads `landing/ready/` inside the volume |
| [checkpoints/](checkpoints/) | Spark checkpoints (gitignored). Unused while `.env` sets `CHECKPOINT_DIR=spark_checkpoints` (a Docker volume) |
| [evidence/](evidence/) | Proof from real runs, one folder per phase (`phase1/` to `phase9/`; the load test is `phase7/`). |
| [decisions/](decisions/) | Architecture decision records |
| [docs/](docs/) | `decision_log.md`: every design decision by number |
| [event_generator.py](event_generator.py) | Feed generator |
| [jobs/tools/freshness_alert.py](jobs/tools/freshness_alert.py) | The freshness alert (runs in its own container; see [runbook.md](runbook.md)) |
| [memo_to_nana.md](memo_to_nana.md) | Lab deliverable |
| [data_findings.md](data_findings.md) | Lab deliverable |
| [latency_report.md](latency_report.md) | Lab deliverable |
| [load_test_report.md](load_test_report.md) | Lab deliverable |
| [improvement.md](improvement.md) | Lab deliverable |
| [runbook.md](runbook.md) | Lab deliverable |
| [postmortem.md](postmortem.md) | Lab deliverable |

Empty tracked files are intentional: `landing/.gitkeep` and `checkpoints/.gitkeep` retain the local mount folders; `jobs/common/__init__.py` marks the shared Python package. The two empty cold-test captures are explained in that evidence folder.
