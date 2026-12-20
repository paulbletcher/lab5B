# Phase 8: the drill-ready system

Left running on 2026-12-20 for the instructor's drills on the live feed. Facts only; how it was done is in `runbook.md`, "Making the system drill-ready".

## What is running

| Piece | Container | Started (UTC) | Details |
|---|---|---|---|
| Database | `kloudkart_analytics` | (already up) | PostgreSQL 16; tables reset by Abraham before Phase 8 |
| Stream job | inside `lab5b-spark-1` | 2026-12-20T22:13:57Z (log: started 22:14:05Z) | stream `raw_events_v1`, fresh checkpoint `/opt/kloudkart/checkpoints/raw_events_v1`, started with `docker compose exec -d` (no terminal) |
| Job log | | | `/opt/kloudkart/checkpoints/logs/stream_job.log` (new file; the old one is `stream_job.log.before-phase8-20261220T221319Z`) |
| Freshness alert | `kloudkart_alert` | 2026-12-20T22:14:22Z | log `/opt/kloudkart/checkpoints/logs/freshness_alert.log`, state `/opt/kloudkart/checkpoints/alerts/freshness_state.json` |
| Cart alert | `kloudkart_cart_alert` | 2026-12-20T22:14:23Z | log `/opt/kloudkart/checkpoints/logs/cart_alert.log`, state `/opt/kloudkart/checkpoints/alerts/cart_alert_state.json` |
| Generator (the feed) | `kloudkart_gen` | 2026-12-20T22:14:27Z | `--cohort cohort_1 --out /opt/kloudkart/landing --minutes 240`, normal rate; ends about **2026-12-21T02:14:27Z**; its own container, so a kill of `spark` does not stop it |
| Mailpit | `lab5b-mailpit-1` | (up since the tests) | http://localhost:8025; holds 6 `[TEST 1999 ...]` emails from the cart alert DB test, no real alert email |

First commit: batch 0 at 2026-12-20T22:14:38Z. First `HEALTHY`: 22:15:01Z.

## State after about 10 minutes (22:24:55Z)

- `status.py`: `HEALTHY`, exit 0 (`03_status_10min.txt`).
- `reconcile.py`: `PASS SO FAR`, 209 feed files (207 finished, 2 pending), exit 3 (`04_reconcile_10min.txt`).
- Mailpit: no freshness or cart alert email (`05_mailpit_10min.json`).
- Cart alert `--once`: `WARMING_UP`, exit 3, 0.160 to 0.197 s per check (`06_cart_alert_once_10min.txt`).
- Per minute, 22:15 to 22:23 (9 complete minutes): revenue / cart value min 0.1785, median 0.2536, max 0.4305 (the FIRE line is 0.5 x the baseline's, about 0.13); revenue GHS 98,104.90 per minute, GHS 5,886,293.93 per hour (`07_per_minute.txt`, query in `07_per_minute.sql`).
- The scoreboard also has 24 sparse minutes before the feed started (21:50 to 22:13): events the generator back-dated by 2 to 24 minutes, still on time. The cart alert counts them as baseline minutes with data, so it leaves `WARMING_UP` at about 22:36Z, after about 22 minutes of real feed rather than 30.

## How to stop each piece

| Piece | Command |
|---|---|
| Generator | `docker stop kloudkart_gen`, then `docker rm kloudkart_gen` |
| Stream job | `docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'` |
| Freshness alert | `docker stop kloudkart_alert` |
| Cart alert | `docker stop kloudkart_cart_alert` |
| Mailpit | `docker compose --profile alerts stop mailpit` |

## Files

| File | What it is |
|---|---|
| `timeline.txt` | Every step, UTC |
| `00_preconditions.txt` | Step 0: containers, status, row counts before anything was changed |
| `01_clear.txt` | Step 1: file and checkpoint counts before and after, the commands, the rotated logs |
| `mailpit_before_start.json` | Mailpit before the start: 6 test emails |
| `02_status_first_healthy.txt` | `status.py`, first `HEALTHY` |
| `03_status_10min.txt`, `04_reconcile_10min.txt` | `status.py` and `reconcile.py` after about 10 minutes |
| `05_mailpit_10min.json` | Mailpit's message list after about 10 minutes |
| `06_cart_alert_once_10min.txt` | `cart_alert.py --once`, 3 runs, with timings |
| `07_per_minute.sql`, `07_per_minute.txt` | Per-minute scoreboard, ratio and revenue (read-only) |
| `08_running.txt` | `docker compose ps`, the `kloudkart_` containers, the generator's start, the job's processes |
