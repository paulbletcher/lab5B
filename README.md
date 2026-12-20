# Kloud Kart: Module 5B (Spark Structured Streaming into PostgreSQL)

On call, or operating the pipeline: start with [runbook.md](runbook.md) (start, stop, health, recovery).

## Setup

1. Copy `.env.example` to `.env` (if `.env` does not exist) and fill in the password fields yourself. `.env` is gitignored. Never commit credentials.
2. Code reads credentials only from environment variables: `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.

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

All pure-Python tests, plus the writer's SQL against the database (rolled back, leaves no trace). Run from the repo root once the tables exist:

```powershell
docker compose exec -e PYTHONDONTWRITEBYTECODE=1 spark sh -c 'for t in /opt/kloudkart/jobs/tests/test_*.py; do python3 $t || exit 1; done'
```

The suites in `jobs/tests/`: `test_cleaning.py`, `test_batch.py`, `test_config.py`, `test_settler.py`, `test_writer.py`, `test_reconcile.py`, `test_status.py` and `test_freshness_alert.py` need no database. `test_writer_db.py` and `test_rebuild_scoreboard.py` use the database (rolled back); run them only with no job running.

## Run the pipeline

In this setup `.env` sets `LANDING_DIR=spark_landing` and `CHECKPOINT_DIR=spark_checkpoints`, so both are Docker volumes, not folders in the repo. The generator therefore runs inside the Spark container.

1. Create the tables (once): `powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1`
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

How files flow: the generator writes into `landing/`. The job's settler thread hard-links each file into `landing/ready/` once it has not changed for 2 seconds (so Spark never reads a half-written file), and Spark reads only `landing/ready/`. The originals stay in `landing/`, so `--replay` works as documented. Each batch is logged with its counts.

### Check the numbers (reconcile)

`jobs/tools/reconcile.py` opens the feed files itself and checks them against `raw_events`, `quarantine`, the per-file metrics and the scoreboard: nothing lost, nothing counted twice, nothing invented, every line of every file read, and the scoreboard equal to a fresh recount of the on-time events in `raw_events` (with scoreboard + too late = `raw_events`). It runs in the Spark container because the feed is in a Docker volume:

```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py
```

It is read-only (it only SELECTs, in one snapshot) and safe to run while the job and the generator are running. Files the snapshot shows as processed are checked; files the job has not processed yet are listed as pending with their age. Options: `--landing PATH` and `-v`. The report goes to standard output, log lines to standard error.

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

## Folder map

| Path | Purpose |
|---|---|
| `spark/` | Dockerfile for the Spark image |
| `jobs/` | Mounted into Spark at `/opt/kloudkart/jobs`. Everything Spark runs lives here |
| `sql/` | Database DDL, run in numeric order |
| `scripts/` | Host-side scripts (not run in Spark) |
| `landing/` | Generator output (gitignored). Unused while `.env` sets `LANDING_DIR=spark_landing` (a Docker volume); the job reads `landing/ready/` inside the volume |
| `checkpoints/` | Spark checkpoints (gitignored). Unused while `.env` sets `CHECKPOINT_DIR=spark_checkpoints` (a Docker volume) |
| `evidence/` | Proof from real runs: load_test, latency, alerts, drills, screenshots |
| `decisions/` | Architecture decision records |
| `event_generator.py` | Feed generator |
| `jobs/tools/freshness_alert.py` | The freshness alert (runs in its own container; see [runbook.md](runbook.md)) |
| `data_findings.md`, `latency_report.md`, `runbook.md`, `postmortem.md`, `memo_to_nana.md` | Lab deliverables |
