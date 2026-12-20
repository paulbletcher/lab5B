# Runbook cold test, attempt 1 (invalid)

Attempt 1 is not a test of recovering from a kill. The on-call session ran before the
drill master had started or killed anything. It found the system stopped gracefully
at the end of the Drill 2 rehearsal: the last batch (`raw_events_v2` batch 72) was
committed at 18:51:45 UTC, and the job's own log shows a graceful stop at 18:52:35 UTC
(`stream raw_events_v2 stopped (exit code 0)`). The session restarted the job
(19:10:52 UTC), got reconcile PASS with exit 0 (240 files, 0 pending), and stopped
the job gracefully again (19:11:24 UTC).

No drill master files (`dm_*`) were produced; there are none in this folder.

The attempt is kept because it found these runbook gaps, which the next commit fixes
(details in `oncall_log.md`):

- The dead job's log can't be found: the runbook's log commands use `logs/run.log`,
  but each run logs wherever its `--log-file` points.
- No tool shows when or how the job ended (stopped cleanly, failed or killed), so
  what you're told can't be checked against the evidence.
- Drill 1 doesn't cover a restart with no feed running: no new batch comes, and the
  runbook doesn't say what proves the recovery.
- The runbook doesn't say what state to leave the system in at the end of an
  incident (job running, or stopped).
- `status.py` shows `other Spark processes: 1` while a job runs (the job's own Java
  launcher), and the runbook explains that line only as leftovers.
- Reconcile's files read twice after a checkpoint switch-over aren't explained (the
  runbook explains them only as a failure after the COMMIT).
- In Windows PowerShell, saving the output of status and reconcile wraps their log
  lines (standard error) in an error message.
