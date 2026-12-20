# Post-mortem: <fill: Drill 1 (the job died) / Drill 2 (a change the checkpoint can't absorb)>

- **Date (UTC):** <fill: YYYY-MM-DD>
- **Written by:** <fill: name>
- **Status:** <fill: draft / final>

This post-mortem is blameless. It describes what the system allowed and how it behaved, not who did what. Where a person's action is in the timeline, it is there because the system needed it, and the question is what the system could have done instead.

Recovery steps are in `runbook.md` ("Drill 1: the job died", "Drill 2: a change the checkpoint can't absorb"); this document records what happened, not how to recover.

## 1. Summary

<fill: two sentences. Which drill, when (UTC), and the outcome: how long the scoreboard was stale, whether any row was lost or doubled (reconcile's verdict), and how it was detected.>

## 2. Timeline

All times UTC, from the sources named. Fill every row; write "did not happen" where a row does not apply.

| Time (UTC) | Source | Event |
|---|---|---|
| <fill> | job log (`stream_job.log`) | Last good batch before the failure: batch <fill: N>, <fill: files> files |
| <fill> | <fill: instructor / job log / docker> | Failure: <fill: what happened, e.g. container killed, job killed, change deployed> |
| <fill> | Mailpit API (`Created`) | Freshness alert FIRE email: <fill: subject> |
| <fill> | on-call notes | On-call starts the runbook (first `status.py`) |
| <fill> | `status.py` output | status: <fill: how the job last ended, in flight, waiting files> |
| <fill> | on-call notes / job log | Restart / switch-over step: <fill> |
| <fill> | on-call notes / job log | Restart / switch-over step: <fill> |
| <fill> | job log | Job started (`stream <name> started`) |
| <fill> | job log | First commit after the restart: batch <fill: N>, <fill: files> files, oldest waited <fill> s |
| <fill> | Mailpit API (`Created`) | Freshness alert RESOLVED email |
| <fill> | `reconcile.py` output | Reconcile PASS (exit <fill: 0 or 3>) |
| <fill> | `reconcile.py` output | Reconcile PASS with pending 0 (exit 0), if taken |

## 3. Detection

- **How it was detected:** <fill: freshness alert email / `status.py` / the instructor told us / cart alert email>
- **Failure to FIRE email:** <fill: seconds> (expected at most 45 s: 30 s threshold + 15 s check interval, `runbook.md`, "Freshness alert")
- **FIRE email to first action (first `status.py`):** <fill: seconds>
- **Failure to first commit after the restart:** <fill: seconds>
- <fill: anything that delayed detection>

## 4. What was in flight, and what happened to it

From `status.py`'s "In flight" section and the job log. Mark one:

- [ ] **Between batches** (`nothing in flight`): nothing was half-done.
- [ ] **Window 1, before the database COMMIT** (`metrics row ... committed after offsets/N was written: no`): batch <fill: N> was not in the tables. On restart Spark redid it: <fill: rows inserted> inserted.
- [ ] **Window 2, after the database COMMIT, before the checkpoint** (`...: yes`): batch <fill: N> was already in the tables. On restart Spark redid it: <fill: 0> inserted, <fill: rows> duplicates.

Files in that batch: <fill: count, first and last file name>. What status said, copied: <fill>.

## 5. Impact on Nana's numbers, and for how long

| What | Value | Source |
|---|---|---|
| Freshness gap (largest gap between commits) | <fill> s | `drill_window.sql` Q2 |
| Files waiting at peak | <fill> | `drill_window.sql` Q4 / `status.py` |
| Oldest file wait at peak | <fill> s | `drill_window.sql` Q4 / alert email |
| Files that landed in the window waiting over 30 s | <fill> of <fill> | `drill_window.sql` Q3 |
| Rows lost | <fill: reconcile's "lost"> | `reconcile.py` |
| Rows counted twice | <fill: reconcile's check 2> | `reconcile.py` |
| Files read by more than one committed attempt | <fill> | `reconcile.py` / `drill_window.sql` Q5 |
| Scoreboard minutes affected (updated late) | <fill: from - to, count> | `drill_window.sql` Q6 |
| Cart alert during the incident | <fill: NO_DATA / no email / email> | `cart_alert.log` |

What Nana saw: <fill: e.g. the scoreboard stopped moving at HH:MM and caught up at HH:MM; no number was wrong once it caught up.>

## 6. Contributing factors

<fill: what in the system let this happen or made it worse, e.g. one job with no supervisor to restart it; the generator keeps writing while the job is down; the size of the first batch after the outage.>

- <fill>
- <fill>

## 7. What went well / what went less well

**Went well**

- <fill>
- <fill>

**Went less well**

- <fill>
- <fill>

## 8. Follow-up actions

| Action | Owner | Due date |
|---|---|---|
| <fill> | <fill> | <fill: YYYY-MM-DD> |
| <fill> | <fill> | <fill: YYYY-MM-DD> |

## 9. Evidence

All in `evidence/phase8/drill<fill: N>/`:

- `status_<fill: HHMM>.txt`: every `status.py` run during the incident
- `reconcile.txt`: the final reconcile
- `stream_job.log`: the job's log for the incident
- `freshness_alert.log`, `cart_alert.log`: the alerts' logs
- `mailpit_messages.json`, `email_<kind>.txt`: the alert emails
- `compose_ps.txt`: `docker compose ps` at the start and the end
- `drill_window.txt`: `sql/checks/drill_window.sql` for the incident window
- <fill: anything else>

## Drill-day evidence checklist

Run from the repo root in Windows PowerShell. Replace `<N>` with the drill number and the times with the incident window. First make the folder: `New-Item -ItemType Directory -Force evidence\phase8\drill<N>`.

1. **Containers**, at the start and at the end:
   ```powershell
   docker compose ps | Out-File -Encoding ascii -Append evidence\phase8\drill<N>\compose_ps.txt
   docker ps --filter name=kloudkart_ | Out-File -Encoding ascii -Append evidence\phase8\drill<N>\compose_ps.txt
   ```
2. **Status**, every time it is run (the form from `runbook.md`, "Keeping a copy of the output"):
   ```powershell
   docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/status.py 2>&1' | Out-File -Encoding ascii evidence\phase8\drill<N>\status_<HHMM>.txt; "exit code: $LASTEXITCODE"
   ```
3. **Reconcile** at the end (exit 3 while the feed runs is a PASS so far; see `runbook.md`, "reconcile.py", for its memory limit):
   ```powershell
   docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/reconcile.py 2>&1' | Out-File -Encoding ascii evidence\phase8\drill<N>\reconcile.txt; "exit code: $LASTEXITCODE"
   ```
4. **The job's log** (the whole file; the drill's part is at its end):
   ```powershell
   docker compose cp spark:/opt/kloudkart/checkpoints/logs/stream_job.log evidence\phase8\drill<N>\stream_job.log
   ```
5. **The alerts' logs:**
   ```powershell
   docker compose cp spark:/opt/kloudkart/checkpoints/logs/freshness_alert.log evidence\phase8\drill<N>\freshness_alert.log
   docker compose cp spark:/opt/kloudkart/checkpoints/logs/cart_alert.log evidence\phase8\drill<N>\cart_alert.log
   ```
6. **The emails and their times** (`Created` is when Mailpit received each one):
   ```powershell
   curl.exe -s http://localhost:8025/api/v1/messages | Out-File -Encoding ascii evidence\phase8\drill<N>\mailpit_messages.json
   curl.exe -s http://localhost:8025/api/v1/message/<ID> | Out-File -Encoding ascii evidence\phase8\drill<N>\email_<kind>.json
   ```
7. **Batches and file waits in the incident window** (read-only; start a little before the failure, end after the reconcile):
   ```powershell
   Get-Content -Raw sql\checks\drill_window.sql | docker compose exec -T db sh -c 'psql -X -a -v ON_ERROR_STOP=1 -v win_start=<YYYY-MM-DDTHH:MM:SSZ> -v win_end=<YYYY-MM-DDTHH:MM:SSZ> -U $POSTGRES_USER -d $POSTGRES_DB 2>&1' | Out-File -Encoding ascii evidence\phase8\drill<N>\drill_window.txt
   ```
8. **The cart alert's view** (it should say `NO_DATA` or `OK` during a pipeline outage, never fire):
   ```powershell
   docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/cart_alert.py --once 2>&1' | Out-File -Encoding ascii evidence\phase8\drill<N>\cart_alert_once.txt
   ```
