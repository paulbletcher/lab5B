# Phase 6 evidence: latency run and freshness alert

One 20-minute run on 2026-12-20 (UTC), from a clean start, with a forced graceful stop of the job at about T0 + 12 min to rehearse the freshness alert. Written up in `latency_report.md` (repo root) and `runbook.md`, "Freshness alert".

## Files

| File | What it is |
|---|---|
| `timeline.txt` | Every start and stop in the run, UTC, in time order |
| `fresh_start.txt` | Listing of `landing/`, `landing/ready/` and the checkpoint folder after clearing them (only `logs/` left) |
| `unit_tests.txt` | The non-database unit test suites, verbose, with exit codes and a per-suite count |
| `alert_once_idle.txt` | `freshness_alert.py --once` against the empty feed: `healthy: no files waiting`, exit code 0 |
| `environment.txt` | Host CPU and RAM, `docker info`, the Spark container's limits, `.env` folder settings (no secrets), the Docker volumes |
| `generator_run.txt` | The generator's output: 400 files, 31,657 rows, `duration : 20 min` |
| `generator_exit.txt` | The generator's exit code (0) |
| `job_console_1.txt`, `job_console_2.txt` | The job's console for run 1 (until the forced stop) and run 2 (after the restart), each ending with exit code 0 |
| `job_log.txt` | The job's fixed log (`/opt/kloudkart/checkpoints/logs/stream_job.log`) from run 1's start line to run 2's stop line: 0 ERROR lines, 1 WARNING (batch 144, the catch-up batch, "over the 30s bar") |
| `alert_log.txt` | The alert's log (`/opt/kloudkart/checkpoints/logs/freshness_alert.log`), start to `stopped (exit code 0)` |
| `alert_docker_logs.txt` | `docker logs kloudkart_alert`, taken just before `docker stop` |
| `docker_stats.txt` | `docker stats --no-stream` every 33 to 34 s, from 19:56:01Z to 20:16:49Z |
| `resources_summary.py`, `resources_summary.txt` | The script that summarises `docker_stats.txt` per window, and its output |
| `reconcile.txt` | `reconcile.py` after the generator ended and the job caught up: `RESULT: PASS`, pending 0, exit code 0 |
| `latency_queries.txt` | `sql/checks/phase6_latency.sql` (read-only) and its output: per-file latency by scenario, the outage-affected files, the per-batch budget, totals |
| `mailpit_messages.json` | `GET localhost:8025/api/v1/messages` at the end: total 2 |
| `email_firing.txt`, `email_resolved.txt` | The text of the two emails (`GET localhost:8025/api/v1/message/<ID>`) |

## Timeline summary (UTC, 2026-12-20)

| Time | Event |
|---|---|
| 19:50:51 | Feed and every checkpoint stream folder cleared; tables already empty (0 rows; `product_catalog` 26) |
| 19:55:31 | Job run 1 starts, default stream `raw_events_v1`, empty checkpoint |
| 19:55:47 | Freshness alert starts in container `kloudkart_alert` |
| 19:56:12 | T0: generator starts (`--cohort cohort_1`, default rate, 20 minutes) |
| 20:08:16 | Forced breach: graceful stop of the job requested; job stops with exit code 0 at 20:08:17 |
| 20:08:47 | Alert: healthy -> BREACHED, FIRE sent (oldest file waiting 33 s, 12 files waiting) |
| 20:09:58 | Job restart requested (same command, same stream); job logs "starting" at 20:10:02 |
| 20:10:13 | Catch-up batch 144 committed: 38 files, oldest file waited 119.2 s |
| 20:10:32 | Alert: breached -> RESOLVED after 2 healthy checks, RESOLVED sent; breach lasted 105 s |
| 20:16:15 | Generator finished (exit code 0) |
| 20:16:42 | Reconcile: PASS, nothing pending, exit code 0 |
| 20:16:50 | Job run 2 stopped gracefully, exit code 0 |
| 20:17:01 | Alert stopped by `docker stop` (SIGTERM): `stopped (exit code 0)`, container exit code 0 |

Mailpit held 2 messages at the end: 1 FIRING (20:08:47.591Z) and 1 RESOLVED (20:10:32.583Z).
