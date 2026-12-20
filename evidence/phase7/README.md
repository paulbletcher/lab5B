# Phase 7 evidence: load test

One load test on 2026-12-20 (UTC), on the tables and feed Phase 6 left (not reset). Written up in `load_test_report.md` and `decisions/ADR-004-is-spark-justified.md` (repo root). How to repeat it: README, "Load test".

## Files

| File | What it is |
|---|---|
| `machine.txt` | Host CPU and RAM, `docker info`, the spark and db containers' limits, `.env` settings (no secrets) |
| `preflight_status.txt` | `docker compose ps` and `status.py` before the test: job stopped, stream `raw_events_v1`, nothing waiting |
| `preflight_db.txt`, `final_db.txt` | Row counts, `\d raw_events` (start only) and database size, at the start and the end (read-only) |
| `preflight_disk.txt`, `final_disk.txt` | Free disk, file counts in `landing/` and `ready/`, `docker system df` (start) |
| `mailpit_before.json` | Mailpit's message list before the test: 0 messages |
| `tests/` | Every Python test suite after the time-split change: 10 suites, 255 tests, all OK |
| `generator_ceiling.txt` | The generator alone, `--rate 1000000` for 0.5 min, writing to its container's `/tmp`: achieved 70,002 events/s |
| `bench_clean.txt` | `jobs/tools/bench_clean.py`: the cleaning in one process on one CPU, 3 repeats, median 46,592 lines/s |
| `job_console_1.txt`, `job_console_2.txt` | The job's console: run 1 (start to the planned stop in x3) and run 2 (restart to the end), each ending with exit code 0 |
| `job_log.txt` | The job's fixed log from run 1's start line (20:41:20Z) to run 2's stop line; every batch line has the time split |
| `alert_log.txt` | The freshness alert's log from its start (20:33:44Z) to `stopped (exit code 0)` |
| `docker_stats.csv` | `scripts/stats_sampler.sh`: `docker stats --no-stream` every 5 s, one line per container, 20:41:31Z to 21:40:10Z |
| `steps/timeline.txt` | Every start, stop, step and email, UTC, host clock |
| `steps/<label>_generator.txt` | Each step's generator output (rows, files, `achieved`) |
| `steps/<label>_drain.txt` | `scripts/wait_drained.sh` after each step: when nothing was waiting any more |
| `steps/<label>_sql.txt` | `sql/checks/phase7_load.sql` for the step's window (read-only) |
| `steps/<label>_results.txt` | `scripts/phase7_step_summary.py`: the step's figures with their arithmetic, the time split, resources, emails and verdict |
| `steps/summary_table.txt` | `scripts/phase7_table.py`: every step in one table, and the time split per step |
| `steps/x200_top.txt`, `steps/mid_top.txt`, `top_idle_after_x100.txt` | `top` inside the spark container every 30 s during x200 and the midpoint, and once idle after x100, with the process list |
| `recount_minutes.txt` | Minutes recounted per batch (job log) and `raw_events` rows per minute: why the recount grows with the rate |
| `simple_design_estimate.txt` | ADR-004's estimate for a single-process design, with its arithmetic |
| `reconcile_attempt1_job_running.txt` | Reconcile with the job running: killed by the container's memory limit, exit code 137 |
| `reconcile.txt` | Reconcile with the job stopped and nothing waiting: `RESULT: PASS`, exit code 0 |
| `reconcile_memory.txt` | The spark container's memory during both reconcile attempts |
| `final_status.txt` | `status.py` at the end: job stopped cleanly, nothing waiting |
| `alert_emails.txt` | Mailpit at the end: 6 messages, one FIRE and one RESOLVED for each of 3 breach episodes |

Steps (cohort `load_<label>`): x1 26/s 3 min; x3 79/s 8 min with the catch-up test; x3flash 158/s with `--flash-sale`; x10 264; x20 528; x50 1320; x100 2640; x200 5280 (BROKEN); mid 3734 (the midpoint, BROKEN). Steps after x3 ran 4 minutes each.

`simple_design_estimate.txt` reports process busy time (including database waiting), not CPU utilization; its rounded coefficients do not reproduce every printed total exactly. ADR-004 gives the benchmark divisor and rounded capacity calculation. Raw output is retained unchanged.
