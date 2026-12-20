# Runbook cold test, attempt 2: a whole-container kill

Two sessions. A drill master set up and killed the system. Then an on-call "teammate" recovered it using only `runbook.md`. The on-call teammate was a fresh Claude Code session with no earlier context of this lab, told to read only `runbook.md` (and the output of the commands it ran), to log every gap, and to stop before anything that could lose data. It was not a person.

## Setup (drill master)

All from `drill_master_timeline.txt` unless another file is named.

- 19:22:27Z: status before start: STOPPED, last committed batch `raw_events_v2` batch 72, nothing in flight (`dm_status_0_before.txt`).
- 19:22:34Z: job started with `--stream-name raw_events_v2`. The log says `stream raw_events_v2 started` at 19:22:42Z (`dm_job_console.txt`).
- 19:23:48Z: generator started, `cohort_1`, 10 minutes.
- 19:23:59Z: status `VERDICT: HEALTHY` (`dm_status_1_running.txt`). The same output shows `other Spark processes: 3` next to the healthy job; see "Gaps found" below.
- 19:24:57Z: `docker compose kill spark` (container clock just before the kill; the host clock read 19:24:59Z when the command returned). That is 58 s after the HEALTHY status.
- 19:25:04Z: `docker compose ps -a`: spark `Exited (137)`, db `Up (healthy)` (`dm_after_kill.txt`).
- The last committed batch before the kill: `raw_events_v2` batch 85, committed 19:24:55.357Z, 2 files, 82 rows read, 0 inserted, 82 duplicate (`dm_after_kill.txt`).
- The last job log line: 19:24:57Z, `settled: events_000265_20261220T192454.csv`, a file not yet in a committed batch (`dm_job_log_at_kill.txt`).

## Recovery (on-call session, runbook only)

All from `oncall_log.md` and the `oncall_*.txt` files it names.

- 19:26:10Z: `docker compose ps` showed only `db`. Status could not run (`service "spark" is not running`), so `oncall_1_status_initial.txt` is empty: Docker's message went to the terminal, not into the file.
- 19:26:14Z: `docker compose up -d`, as the runbook's Drill 1 step 1 said.
- 19:26:18Z: status said `killed (no stop line in the log): the last thing it logged was at 2026-12-20T19:24:57Z`, `nothing in flight`, last committed batch 85. One file was in `landing/` not settled (81 s), and one in `ready/` not processed (84 s) (`oncall_2_status_after_up.txt`).
- Restart with `--stream-name raw_events_v2`. The log says `stream raw_events_v2 started` at 19:26:33Z.
- 19:26:37Z: batch 86 took the two files that had arrived around the kill, 2 files, 175 rows read, 0 inserted, 175 duplicate, 0 quarantined. The oldest had waited 102.2 s, which logged the expected "over the 30s bar" warning (`oncall_3_status_after_start.txt`).
- Outage: from the last log line (19:24:57Z) to the first new batch (19:26:37Z), about 100 s, including bringing the container back (`oncall_log.md`, section 2).
- 19:26:55Z: reconcile exit 0, `RESULT: PASS`, 264 feed files, 0 pending. The 83 files with two attempts are the earlier switch-over's files (`events_000002` to `events_000084`), not this incident's (`oncall_4_reconcile.txt`).
- 19:27:37Z: status HEALTHY before hand-over (`oncall_5_status_handover.txt`). The on-call session left the job running, as the runbook said for an incident.

## Ending the rehearsal, and the process check

- 19:30:29Z: job stopped gracefully with `pkill -INT`. The log ends `stream raw_events_v2 stopped (exit code 0)` at 19:30:30Z. Status then said STOPPED, `stopped cleanly at 2026-12-20T19:30:30Z` (`final_status_after_stop.txt`).
- To see which processes make up the job, it was started once more and run against a 1-minute generator run (`cohort_1`). The process list was saved while it ran batches (`../../spark_processes_while_running.txt`). The job was then stopped gracefully, and the log ended `stopped (exit code 0)` at 19:34:59Z. Every batch of that run was all duplicates. Reconcile afterwards gave exit 0, 284 feed files, 0 pending, with raw_events (18,229) and quarantine (324) unchanged from the cold test's final reconcile (`reconcile_after_process_check.txt`).

## Gaps found, fixed in the same commit as this README

From `oncall_log.md`, section 4:

1. Wrong: status showed `other Spark processes: 3` next to a healthy job, and the runbook said that line means leftovers to kill. They were the job's own PySpark daemon and workers, which are children of the job's Java launcher. Now `status.py` follows parent links and counts them as the job (`job processes: 5 (driver, launcher, 3 PySpark workers)`). It never advises killing anything while a job runs. The runbook says to kill leftovers only when no job runs.
2. Batches of only duplicates were not explained. The runbook now explains them: the files hold events already loaded, and reconcile is the proof.
3. The runbook didn't say whether a rehearsal or test ends with the job running or stopped. Now: leave it running after a real incident, and stop it gracefully after a rehearsal or test.
4. The feed dies with the container. The runbook now says to tell whoever runs the feed and not to restart it, and to take the final reconcile on the files that did arrive.
5. A saved status is empty when the container is down. `docker compose ps` is now the first step of Drill 1.
6. Files pile up in `landing/` while the job is down. The runbook now says so.
7. The whole-container kill is now marked rehearsed, with a pointer to this folder.

## Oddities

`dm_generator.txt` and `oncall_1_status_initial.txt` are empty because the command wrote no output to the saved file.

- `dm_generator.txt` is empty (0 bytes), probably because the generator's output was still buffered when the container was killed.
- In `drill_master_timeline.txt`, two lines were added after the kill. They are the 19:24:55Z "last committed batch" line (from `pipeline_metrics`) and the 19:24:57Z "last job log line" line (from the copied log). They come after the 19:24:57Z kill line, out of time order, because they were looked up after the kill.
- Normalised for ASCII and LF when this folder was committed, with no change to the text: in `dm_after_kill.txt`, the two "..." in the `docker compose ps` COMMAND column were a single ellipsis character each. And `oncall_2` to `oncall_5` had CRLF line ends from PowerShell's `Out-File`.

The on-call log records the runbook as it was during the test; its "not yet rehearsed" wording and worker-label warnings are historical, superseded by the fixes above.

For timing, the kill is recorded at 19:24:57Z in `drill_master_timeline.txt`; the on-call log's roughly 100-second log-to-commit interval is a different measure from the 101.805-second commit gap in `postmortem.md`.
