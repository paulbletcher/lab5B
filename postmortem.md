# Post-mortem: whole-container kill rehearsal

**This is a rehearsal. The instructor runs the two drills, and they have not happened yet.**

- **Date (UTC):** 2026-12-20 (rehearsal)
- **Written by:** not observed in the rehearsal evidence
- **Status:** final rehearsal report; examiner's drills not yet run

This post-mortem is blameless. It describes what the system allowed and how it behaved, not who did what.

Recovery steps are in `runbook.md`, "Drill 1: the job died". All incident evidence below is from `evidence/phase5/runbook_cold_test/attempt_2/`; filenames are relative to that folder. The separate alert measurement is identified explicitly.

## 1. Summary

On 2026-12-20 at 19:24:57Z, the whole Spark container was deliberately killed, stopping the job, settler and generator; a fresh session recovered it using only the runbook. Processing was stale between commits at 19:24:55.357Z and 19:26:37.162Z (101.805 s); reconcile passed with nothing lost or counted twice, while incident detection was not measured because the recovering session was told something had broken.

## 2. Timeline

All times UTC on 2026-12-20. Times are recorded precision, not inferred command completion times.

| Time (UTC) | Source | Event |
|---|---|---|
| 19:24:55.357 | `dm_after_kill.txt`, `dm_job_log_at_kill.txt` | Last committed batch: `raw_events_v2` batch 85, 2 files, 82 rows, all duplicates. |
| 19:24:57 | `drill_master_timeline.txt` | `docker compose kill spark` issued; host clock after return was 19:24:59Z. Last job log line settled `events_000265`. |
| 19:25:04 | `dm_after_kill.txt` | Spark container exited 137; database remained up and healthy. |
| not observed | No alert email or alert log in this folder | Freshness FIRE email; firing time not measured for this rehearsal. |
| 19:26:05 | `oncall_log.md`, step 0 | Recovering session began reading the runbook after being told the pipeline had been killed. |
| 19:26:10 | `oncall_log.md`, step 1 | First operational command: `docker compose ps` showed only the healthy database. |
| 19:26:11 | `oncall_log.md`, step 2 | Initial status could not run; Docker's error went to the terminal, leaving the saved file empty. |
| 19:26:14 | `oncall_log.md`, step 3 | `docker compose up -d` requested; response reported Spark started and both services up. Exact completion time: not observed. |
| 19:26:18 | `oncall_2_status_after_up.txt` | Container confirmed back up by successful status: job stopped, last batch 85, nothing in flight, two files waiting. |
| 19:26:28 | `oncall_log.md`, step 6 | Job restart logged `starting raw_events_v2`, using the existing stream name. |
| 19:26:33 | `oncall_log.md`, step 6 | `stream raw_events_v2 started`. |
| 19:26:37.162 | `oncall_3_status_after_start.txt` | First new commit: batch 86, 2 files, 175 rows = 0 inserted + 175 duplicate + 0 quarantined; oldest waited 102.2 s. |
| 19:26:50.040 | `oncall_3_status_after_start.txt` | Status HEALTHY, nothing in flight and no files waiting. |
| not observed | No alert email or alert log in this folder | Freshness RESOLVED email. |
| 19:26:55.815328 | `oncall_4_reconcile.txt` | Reconcile snapshot: 264 feed files, all finished, 0 pending. |
| 19:26:56 | `oncall_4_reconcile.txt` | `RESULT: PASS`; finished with exit code 0. |
| 19:27:37 | `oncall_log.md`, step 9 | HEALTHY before handover; job left running. |
| 19:30:30 | `final_status_after_stop.txt`, folder `README.md` | Rehearsal ended with a graceful stop, exit code 0. |

## 3. Detection

- **How it was detected:** not measured. The recovering session was told that the pipeline had been killed; this was an instructed recovery, not an alert-response measurement.
- **Failure to FIRE email / FIRE to first action:** not observed. No alert firing or resolution evidence was saved here.
- **Real incident detector:** the freshness alert would detect landed files waiting too long. The separate measurement in `latency_report.md` reports FIRE 31.6 s after a graceful stop (33.2 s after the first waiting file landed); those are not this rehearsal's detection times.
- **Kill to first new commit:** about 100.2 s, from the kill timestamp 19:24:57Z to 19:26:37.162Z. The commit-to-commit gap was 101.805 s.
- **First operational command to first new commit:** about 27.2 s, 19:26:10Z to 19:26:37.162Z. From initial runbook reading at 19:26:05Z it was about 32.2 s.
- **Detection delays:** not observed; time before the instructed recovery cannot be treated as measured detection latency.

## 4. What was in flight, and what happened to it

- [x] **Between batches:** status said `nothing in flight`; `raw_events_v2` had offsets/85 and commits/85. Nothing was half-done.
- [ ] **Window 1, before database COMMIT:** not observed in this rehearsal.
- [ ] **Window 2, after database COMMIT, before checkpoint:** not observed in this rehearsal.

Two files were waiting, not in a planned batch: `events_000265` (settled at 19:24:57Z) and `events_000266` (settled after restart), per `oncall_log.md`, section 2. At 19:26:18Z one file was in `landing/` not settled, oldest 81 s, and one in `ready/` not processed, oldest 84 s. Batch 86 processed both: 175 rows, all already present and rejected as duplicates, with no inserted or quarantined rows. Reconcile proved nothing was lost or counted twice. This rehearsal did not exercise a half-committed batch.

## 5. Impact on Nana's numbers, and for how long

Processing was stale from the last commit at **19:24:55.357Z to 19:26:37.162Z**, a **101.805 s** gap. The two delayed files contained only events already loaded, so catching up added no new sales or counts: no evidence shows incorrect displayed values. Reconcile proved the scoreboard matched accepted on-time events. The generator also stopped with the container; recovery proves completeness for files that arrived, not for events the stopped generator never produced.

| What | Value | Source |
|---|---|---|
| Commit gap spanning the kill | 101.805 s; largest gap over a wider window: not observed | `dm_after_kill.txt`, `oncall_3_status_after_start.txt` |
| Files waiting | 2 at 19:26:18Z; peak: not observed | `oncall_2_status_after_up.txt` |
| Oldest delayed file wait | 102.2 s at batch 86 commit; unsampled peak: not observed | `oncall_3_status_after_start.txt` |
| Files over 30 s after recovery | 2 in the status report's last-10-minute window; exact landing-window breakdown: not observed | `oncall_3_status_after_start.txt` |
| Rows lost | 0, across 20,646 data lines in finished files | `oncall_4_reconcile.txt`, check 1 |
| Rows counted twice | 0; check 2 PASS | `oncall_4_reconcile.txt` |
| Files read by more than one committed attempt | 83 from the earlier switch-over, not this incident | `oncall_4_reconcile.txt`, folder `README.md` |
| Scoreboard minutes updated late | not observed; batch 86 inserted no new events | `oncall_3_status_after_start.txt` |
| Scoreboard correctness after recovery | 0 wrong/extra cells, 0 missing cells; 18,161 counted + 68 too late = 18,229 accepted events | `oncall_4_reconcile.txt`, check 5 |
| Cart alert during the incident | not observed | No cart alert evidence in this folder |

## 6. Contributing factors

- The job, settler and generator shared one container, so one kill stopped both processing and the feed. Bringing the container up did not itself restart the streaming job; a separate job start was required.
- Existing tables and checkpoint survived; while processing was down, one settled file and one unsettled file waited beyond the freshness target.
- The repeated cohort supplied already-loaded events, making all-duplicate batches expected but making this a limited demonstration of new-sales recovery.
- Process reporting labelled the healthy job's own workers as "other Spark processes", while the runbook described that label as leftovers. The system allowed a misleading cleanup instruction during recovery.
- The runbook did not fully explain all-duplicate batches, a stopped feed, old unsettled files, saved errors or how a cold test should end.

## 7. What went well / what went less well

**Went well**

- A fresh session, with no earlier lab context, recovered using only the runbook and command output. It was an automated session, not a human teammate (`README.md`).
- Status preserved the current stream name and identified a kill between batches. Restart processed both waiting files without duplicate counts.
- All five reconcile checks passed, with 264 finished files and none pending. The recovery session did not kill the confusingly labelled workers.

**Went less well**

- The feed died with the container, limiting the recovery workload to two waiting files.
- The process label and runbook gaps caused uncertainty. The saved initial status file omitted Docker's terminal error.
- Detection, email times, cart alert behavior, peak backlog and affected scoreboard minutes were not observed.

## 8. Follow-up actions

Owners below are proposed accountable roles, not recorded personal assignments. Completed fixes are recorded in the folder README; completed rows use the rehearsal date. Future dates are proposed targets, not evidence of completion.

| Action | Owner | Due date | Evidence / status |
|---|---|---|---|
| Count the running job's child workers as job processes; advise leftover cleanup only when no job runs | Status tool maintainer | 2026-12-20 | Completed per README gap 1; parent-link process check recorded there |
| Explain all-duplicate batches and use reconcile as proof | Runbook maintainer | 2026-12-20 | Completed per README gap 2 |
| Clarify: leave running after a real incident, stop gracefully after a rehearsal, drill or test | Runbook maintainer | 2026-12-20 | Completed per README gap 3 |
| Explain a feed killed with its container: notify its operator, do not restart it, reconcile arrived files | Runbook maintainer | 2026-12-20 | Completed per README gap 4 |
| Check service state first with `docker compose ps` when status cannot run | Runbook maintainer | 2026-12-20 | Completed per README gap 5; this does not claim the save recipe captures Docker errors |
| Explain that files can grow old in `landing/` while the job/settler is down | Runbook maintainer | 2026-12-20 | Completed per README gap 6 |
| Mark the whole-container kill as rehearsed and link the evidence | Runbook maintainer | 2026-12-20 | Completed per README gap 7 |
| Prepare to save alert/email times, backlog and scoreboard-window evidence at the examiner's drills, and measure detection without a recovery hint | On-call data engineer | 2026-12-23 | Proposed; execution not observed |

## 9. Evidence

All incident evidence is in `evidence/phase5/runbook_cold_test/attempt_2/`:

- `README.md`: scope, setup, recovery, process check and seven gaps fixed.
- `drill_master_timeline.txt`, `dm_after_kill.txt`, `dm_job_log_at_kill.txt`, `dm_job_console.txt`: kill timing, container state, last committed batch and job log.
- `oncall_log.md`: runbook-only recovery, restart log excerpts and limitations.
- `oncall_2_status_after_up.txt`, `oncall_3_status_after_start.txt`, `oncall_5_status_handover.txt`: stopped state, first new commit and healthy handover.
- `oncall_4_reconcile.txt`: 264 files, none pending, all checks PASS, exit 0.
- `final_status_after_stop.txt`: graceful end of rehearsal.
- `reconcile_after_process_check.txt`: later process-check run, 284 files, none pending, unchanged event/quarantine counts; not the incident's recovery timing.
- `dm_generator.txt`, `oncall_1_status_initial.txt`: empty command-output files; they do not supply missing timing or alert evidence.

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

The completed rehearsal record above is separate from this checklist for collecting evidence during the instructor's live drills.
