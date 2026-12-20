# On-call log: runbook cold test, session 2 (on-call teammate)

Date: 2026-12-20. All times UTC. Source used: `runbook.md` only, plus the output of
the commands it gives. Shell: Windows PowerShell, from the repo root.

Saved outputs in this folder:

- `oncall_1_status.txt`: status before the restart (captured raw, so the first stderr
  line is wrapped in PowerShell's NativeCommandError text; the content is unchanged)
- `oncall_2_status.txt`: status with the restarted job running
- `oncall_3_reconcile.txt`: reconcile, the final proof
- `oncall_4_status_after_stop.txt`: status after the graceful stop

## 1. Step log

| # | Time | Runbook section / step | Command | Runbook said I should see | What I saw | Result |
|---|---|---|---|---|---|---|
| 1 | 19:10:14 | (whole runbook) | read `runbook.md` | - | Picked "Drill 1: the job died" as the entry point, because the brief said the job was killed. | OK |
| 2 | 19:10:19 | Start 1 / Drill 1 step 1 fallback | `docker compose ps` | `db` and `spark` running | Both up 5 hours; `db` healthy. | OK |
| 3 | 19:10:20 | Drill 1 step 1 | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py` | a status report | See table detail 1 below. | OK |
| 4 | 19:10:20 | Drill 1 step 2 | (read "In flight") | one of the three cases | `nothing in flight`: the job died between batches. | OK |
| 5 | 19:10:20 | Drill 1 step 3 | (read "Job") | `stream job running: no`, no "other Spark processes" line | As expected. | OK |
| 6 | 19:10:30 | Quick reference, "End of the job log" (to find when and how it died) | `docker compose exec spark tail -n 30 /opt/kloudkart/checkpoints/logs/run.log` | end of the job log | `tail: cannot open '.../logs/run.log': No such file or directory`, exit 1. | RUNBOOK GAP: the runbook hard-codes `run.log`, but the job writes to whatever `--log-file` it was started with. It doesn't say how to find the dead job's log. |
| 7 | 19:10:34 | (not in runbook; read-only check) | `docker compose exec spark ls -la --time-style=+%Y-%m-%dT%H:%M:%S /opt/kloudkart/checkpoints/logs` | - | 5 logs; newest is `drill2.log`, modified 18:52:35. | RUNBOOK GAP (same as 6): I took the newest log as the dead job's log. This was safe and read-only. |
| 8 | 19:10:37 | Quick reference, tail and grep, with the file name changed | `docker compose exec spark tail -n 30 /opt/kloudkart/checkpoints/logs/drill2.log` and `... grep -e WARNING -e ERROR .../drill2.log` | end of the log | See table detail 2 below. | RUNBOOK GAP: the evidence I could find shows a graceful stop, not a kill. Nothing in the runbook's tools shows a kill, or when it happened (see section 2). |
| 9 | 19:10:50 | Drill 1 step 4 = Start step 3 (own terminal) | `docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py --stream-name raw_events_v2 --log-file /opt/kloudkart/checkpoints/logs/run.log` | keeps running | Kept running in its own terminal. | OK |
| 10 | 19:11:07 | Start step 4 | `docker compose exec spark tail -n 30 /opt/kloudkart/checkpoints/logs/run.log` | the 3 start lines within ~10 s | 19:10:52 `starting raw_events_v2: ... trigger 5s`; 19:10:55 `settler started`; 19:10:57 `stream raw_events_v2 started`. These exactly match the runbook. | OK |
| 11 | 19:11:07 | Drill 1 step 5 | (wait for first `batch N` line) | first `batch N` line; if a batch was in flight, that batch redone | No batch line, because there were no files: the feed is not running (0 waiting, 0 .partial). | See table detail 3 below. |
| 12 | 19:11:12 | Start step 5 | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py` | `HEALTHY` once caught up (or `BEHIND` for a while) | `stream job running: pid 20397, --stream-name raw_events_v2`; **`other Spark processes: 1 (pids 20345)`**; nothing in flight; 0 waiting; `VERDICT: HEALTHY`, exit 0; no WARNING. | See table detail 4 below. |
| 13 | 19:11:13 | Drill 1 step 6 | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py` | exit 3 or 0 while the feed runs; exit 0 once the feed has finished | `RESULT: PASS`, exit 0. 240 feed files (240 finished, 0 pending); all 5 checks PASS; 83 files with re-run attempts (`events_000002` to `events_000084`). | See table detail 5 below. |
| 14 | 19:11:23 | Stop step 1 (end-of-incident state, see gap) | `docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'` | no output, exit 0; job terminal ends with `stream <name> stopped (exit code 0)` | No output, exit 0. Job terminal: 19:11:24 `stream raw_events_v2 stopped (exit code 0)`, and the launcher also exited 0. | See table detail 6 below. |
| 15 | 19:11:33 | Stop step 2 | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py` | `stream job running: no`, no "other Spark processes" line, `VERDICT: STOPPED` | Exactly that. Still batch 72, `nothing in flight`, 0 waiting. Exit 1. | OK |

Table details (moved out of long cells; no observations omitted):

- **Table detail 1, 3 / What I saw:** `stream job running: no`; current stream `raw_events_v2`; last commit batch 72 at 18:51:45 (1116 s ago); offsets/72 = commits/72; `nothing in flight`; 0 waiting files, 0 .partial; 0 files in the last 10 min; `VERDICT: STOPPED`, exit 1.
- **Table detail 2, 8 / What I saw:** Batches 63-72 normal (one every 5 s, oldest wait 4.9-7.0 s). Then 18:52:34 `stop requested: stopping the stream`, 18:52:35 `stream raw_events_v2 stopped (exit code 0)`. The only WARNING is batch 0 at 18:45:50 (366.3 s), which the runbook explains as the Drill 2 first batch. No ERROR.
- **Table detail 3, 11 / Result:** RUNBOOK GAP: Drill 1 doesn't say what to do when no batch comes because there is no feed. It doesn't say whether on-call should start the generator (Start says "the person running the exercise starts it") or how to prove recovery without new files. I didn't start the generator: it's not my role, and the runbook only points to the README for it.
- **Table detail 4, 12 / Result:** RUNBOOK GAP: the runbook explains "other Spark processes" only for a stopped system (as leftovers to kill). It doesn't say whether one extra process is normal while a job runs. I took it as the job's own launcher: status gave HEALTHY with no two-streams warning, and the line went away after the stop (step 15).
- **Table detail 5, 13 / Result:** OK. Minor RUNBOOK GAP: the runbook explains re-run attempts only for a failure after the COMMIT (Drill 1). It doesn't explain that the Drill 2 switch-over leaves 83 permanently (the 83 files `raw_events_v1` had read, re-read by `raw_events_v2` batch 0). I worked this out from the "83 files" figure in Drill 2 step 9.
- **Table detail 6, 14 / Result:** RUNBOOK GAP: the runbook never says how to leave the system at the end of an incident (keep it running for the live feed, or stop it). As the brief instructs, I stopped it gracefully. The feed had finished, so this was safe.


## 2. What was in flight, and the outage

**In flight.** Status said `nothing in flight` (offsets/72 = commits/72). In the
runbook's words, the job died between batches and nothing was half-done. No batch was
redone on restart, because there was nothing to redo. Every file the feed delivered
before the stop (240 files) was already committed, and reconcile shows that no event
was lost or counted twice.

**How long it was down.** With the runbook's tools I can't tell properly:

- The only stop I can see is graceful: the newest log (`drill2.log`) shows
  `stop requested` at 18:52:34 and `stream raw_events_v2 stopped (exit code 0)` at
  18:52:35. Nothing shows the kill the brief describes. A job that was started without
  `--log-file`, or with nothing to process, would leave no trace that the runbook's
  tools can show.
- The last committed batch was batch 72 at 18:51:45.
- I restarted the job at 19:10:50 (`stream raw_events_v2 started` at 19:10:57).
- The runbook measures the outage "until the first batch after the restart". There
  was **no** first new committed batch, because the feed had finished and no new file
  arrived. So that number doesn't exist for this incident.
- Bounds I can give: no job ran from 18:52:35 (the last stop I can see) until
  19:10:57, about **18 min 22 s** without a job. No data was waiting during that time
  (the last feed file, `events_000241_...T185142`, was committed in batch 72 at
  18:51:45), so no file was late because of the outage. My own part, from reading the
  runbook to a running, reconciled job, took 19:10:14 to 19:11:13, which is 59 s.

## 3. Final proof (reconcile, the feed finished, the job caught up)

From `oncall_3_reconcile.txt`, run at 19:11:13 with the job running and the feed finished:

```
  feed files:                                 240 (finished 240, pending 0)
  data lines in finished files:               18,767
  lost data lines (see check 1):              0
  raw_events + quarantine = distinct events:  18,553 = 18,553: yes
  1. Nothing lost: PASS
  2. Nothing twice: PASS
  3. Nothing invented: PASS
  4. Every line read, per-file counts match the tables: PASS
  5. Scoreboard follows from raw_events: PASS
RESULT: PASS
exit code: 0
```

## 4. RUNBOOK GAP / RUNBOOK WRONG, most costly first

1. **GAP: there's no way to find the dead job's log.** Every log command hard-codes
   `logs/run.log`, but each run logs to whatever `--log-file` it was given
   (`drill1.log`, `drill2.log`, ...). `run.log` didn't exist. I had to list the
   folder, which the runbook doesn't mention, and guess that the newest file was the
   right one. This is also the only way to see how and when the job died.
2. **GAP: there's no way to tell when the job died, or that it was killed.** Drill 1
   asks for the outage ("the time until the first batch after the restart"), but no
   tool records when the job stopped or how. Status only shows the last commit time,
   and the log only helps if the job was started with `--log-file` and got to write
   a final line. Here the visible evidence (a graceful stop at 18:52:35) contradicts
   the incident report (a kill), and the runbook doesn't say what to believe.
3. **GAP: Drill 1 doesn't cover a restart with no feed.** Step 5 says to wait for the
   first `batch N` line, which never comes when the feed has finished or stopped. It
   doesn't say whether on-call should start the generator (Start says "the person
   running the exercise" does), or that reconcile exit 0 with 0 pending is enough
   proof on its own. The outage, as the runbook defines it, can't be measured in this
   case.
4. **GAP: the runbook doesn't say what state to leave the system in at the end of an
   incident.** Should the job keep running for the live feed, or be stopped? I
   stopped it gracefully, as the brief instructs. A real on-call teammate would
   probably leave it running.
5. **GAP: "other Spark processes: 1" while the job runs isn't explained.** The runbook
   mentions that line only for a stopped system, as leftovers. Seeing it next to a
   running job, a careful reader could think a second stream is running, which the
   runbook warns about ("Never run two streams at once").
6. **GAP (minor): permanent re-run attempts after Drill 2 aren't explained.**
   Reconcile lists 83 files with two attempts. The runbook explains re-runs only as
   the result of a failure after the COMMIT, not as the lasting trace of the Drill 2
   switch-over's first batch.
7. **GAP (minor): status and reconcile print INFO lines to stderr.** In Windows
   PowerShell 5.1, capturing them with `2>&1` wraps the first line in a
   NativeCommandError. This is cosmetic, but it looks like an error to someone saving
   output for an incident record.

No RUNBOOK WRONG: every command I ran from the runbook produced what the runbook said
it would.

## 5. Tempted to look outside the runbook

I was tempted to open the job code or the Drill 1/2 evidence, to find out whether the
"kill" had happened in a run without `--log-file`. I didn't. The only step I took
outside the runbook was a read-only `ls` of the logs folder.
