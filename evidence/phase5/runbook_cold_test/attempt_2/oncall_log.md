# On-call log: runbook cold test, attempt 2 (session 2, on-call teammate)

Source used: `runbook.md` only. I did not open any other repo file, including the session-1 files (`dm_*`, `drill_master_timeline.txt`) that were already in this folder; I only listed their names to avoid overwriting them.

Incident: "the pipeline was killed a few minutes ago and may still be down". Section followed: "Drill 1: the job died".

## 1. Step log

| # | UTC | Runbook section / step | Command | Runbook said I should see | What I saw | Result |
|---|---|---|---|---|---|---|
| 0 | 19:26:05 | (whole runbook) | read `runbook.md` | - | Picked "Drill 1: the job died" | OK |
| 1 | 19:26:10 | Start 1 / Quick reference "Containers" | `docker compose ps` | `db` and `spark` running | Only `db` (healthy). `spark` missing. | OK (runbook covers it) |
| 2 | 19:26:11 | Drill 1, 1 | `docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/status.py 2>&1' \| Out-File -Encoding ascii oncall_1_status_initial.txt` | status, or it can't run because spark is down | `service "spark" is not running`, exit 1. The saved file is empty: the message came from Docker on stderr, outside the `Out-File`. | OK (the "spark is down" case is described). Minor RUNBOOK GAP: Docker's own error is not captured by the save recipe. |
| 3 | 19:26:14 | Drill 1, 1 | `docker compose up -d`; `docker compose ps` | spark back | `lab5b-spark-1 Started`; ps shows both up | OK |
| 4 | 19:26:18 | Drill 1, 1-4 | status (saved: `oncall_2_status_after_up.txt`) | `how the job last ended`, "In flight", no leftovers, `start the job with` | See table detail 1 below. | See table detail 2 below. |
| 5 | 19:26:2x | Drill 1, 5 / Start 3 | `docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py --stream-name raw_events_v2` (own terminal, left running) | keeps running | running | OK |
| 6 | 19:26:42 | Start 4 / Drill 1, 6 | `docker compose exec spark tail -n 30 /opt/kloudkart/checkpoints/logs/stream_job.log` | `starting raw_events_v2 ...`, `settler started`, `stream raw_events_v2 started`, then `batch N` | See table detail 3 below. | See table detail 4 below. |
| 7 | 19:26:49 | Start 5 | status (saved: `oncall_3_status_after_start.txt`) | HEALTHY (or BEHIND for a while); `its Java launcher (part of the job): pid <n>` | See table detail 5 below. | See table detail 6 below. |
| 8 | 19:26:55 | Drill 1, 7 | `docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/reconcile.py 2>&1' \| Out-File -Encoding ascii oncall_4_reconcile.txt` | exit 3 or 0 while the feed runs; exit 0 with `pending 0` once it has finished | See table detail 7 below. | See table detail 8 below. |
| 9 | 19:27:37 | Drill 1, 9 | status (saved: `oncall_5_status_handover.txt`); `docker compose exec spark grep -e WARNING -e ERROR /opt/kloudkart/checkpoints/logs/stream_job.log` (last lines) | VERDICT HEALTHY before handover | HEALTHY, exit 0; last batch still 86 (no feed); the only new warning is batch 86's; the 3 "other Spark processes" are still there | OK (same RUNBOOK WRONG as step 7) |
| 10 | 19:27:40 | Drill 1, 9 "Leave the job running" | none: job left running | job running, HEALTHY | job left running in its own terminal | See table detail 9 below. |

Table details (moved out of long cells; no observations omitted):

- **Table detail 1, 4 / What I saw:** `stream job running: no`; `killed (no stop line in the log): ... 19:24:57Z`; last committed batch 85 at 19:24:55.357; `nothing in flight`; no Java launcher, no other Spark processes; `start the job with: --stream-name raw_events_v2`; waiting: 1 file in landing/ not settled (81 s), 1 in ready/ (84 s); VERDICT STOPPED, exit 1
- **Table detail 2, 4 / Result:** OK. This is the "kill of the whole Spark container" case the runbook lists as not yet rehearsed; status said `killed`, as the runbook predicted. RUNBOOK GAP (minor): "not settled yet" is said to hold only files a few seconds old; with the job (and so the settler) dead it held an 81 s file. Obvious once you think about it, but not said.
- **Table detail 3, 6 / What I saw:** 19:26:28 starting, 19:26:31 settler started (+ settled events_000266), 19:26:33 started, 19:26:37 `batch 86: 2 file(s), 175 rows read = 0 inserted + 175 duplicate + 0 quarantined ... oldest file waited 102.2s`, plus WARNING `over the 30s bar`
- **Table detail 4, 6 / Result:** OK for the start lines and the warning (expected after a restart; 102.2 s is above the rehearsal's 37.7-69.2 s only because this outage was longer). RUNBOOK GAP: every batch in the log, before the kill (77-85) and after (86), is 0 inserted / all duplicate. The runbook only explains all-duplicate batches as a redone batch or a new stream's first batch. Nothing explains new files whose rows are all duplicates in normal running. Reconcile (step 8) showed nothing was counted twice, so I carried on.
- **Table detail 5, 7 / What I saw:** `pid 66, --stream-name raw_events_v2`, Java launcher pid 15, last committed batch 86 at 19:26:37.162, nothing in flight, 0 waiting files, VERDICT HEALTHY exit 0. Also `other Spark processes: 3 (pids 165, 168, 169)`
- **Table detail 6, 7 / Result:** RUNBOOK WRONG: "Check health" says the "other Spark processes" line appears "only if something else is left over", and Drill 1 step 4 treats it as leftovers. But the container had just been restarted, so nothing could be left over, and status printed no stop command for them. They look like part of the running job. I did not stop them.
- **Table detail 7, 8 / What I saw:** exit 0, `RESULT: PASS`, `feed files: 264 (finished 264, pending 0)`, checks 1-5 PASS, 83 files with re-run attempts = exactly events_000002 to events_000084 (the Drill 2 switch-over files the runbook names)
- **Table detail 8, 8 / Result:** OK. RUNBOOK GAP: the generator died with the container. The feed has stopped, but it did not finish normally. The runbook says not to start it, but not whether to tell the person running the feed that it died.
- **Table detail 9, 10 / Result:** RUNBOOK GAP: step 9 says to leave the job running after an incident, but to stop it gracefully "at the end of a rehearsal". It does not say whether a cold test is a rehearsal. My brief said to leave the system as the runbook says for an incident, so I left it running.


## 2. What was in flight, and the outage

**In flight:** status said `nothing in flight` (offsets/85 = commits/85). In the runbook's words: **the job died between batches, and nothing was half-done.** Two files were waiting but no batch had picked them up yet. `events_000265` was settled into ready/ at 19:24:57, and `events_000266` was still in landing/, settled at the restart. Both were just late, and batch 86 committed them after the restart (175 rows read, 0 inserted, 175 duplicate, 0 quarantined). No event was lost or counted twice, and reconcile proves it (section 3).

**What killed it:** the whole Spark container was down (`docker compose ps` showed only `db`). Status said `killed (no stop line in the log)`, which matches what I was told. This is the case the runbook says is not yet rehearsed. Bringing the container back first and then following Drill 1 worked as described. The container being down also stopped the generator, so no new files arrived after the restart.

**Outage:** from the last log line, 19:24:57Z (the latest the job could have died; the last commit before it, batch 85, was at 19:24:55.357Z), to the first committed batch after the restart, batch 86 at 19:26:37.162Z: **about 100 s**. 100 s is the shortest it could have been, because the job may have died before its last log line. The runbook's tools give no exact time of death. The job was restarted (`stream raw_events_v2 started`) at 19:26:33Z, 96 s after the last log line. Most of the outage passed before I started: I began at 19:26:05. From my first command to the first new commit took 32 s.

## 3. Final proof (reconcile after the feed stopped; `oncall_4_reconcile.txt`)

```
Summary
  feed files:                                 264 (finished 264, pending 0)
  lost data lines (see check 1):              0
  raw_events + quarantine = distinct events:  18,553 = 18,553: yes
  files with re-run attempts:                 83
Checks
  1. Nothing lost: PASS
  2. Nothing twice: PASS
  3. Nothing invented: PASS
  4. Every line read, per-file counts match the tables: PASS
       finished files: 264; matching: 264; with more than one attempt (re-runs): 83
  5. Scoreboard follows from raw_events: PASS
RESULT: PASS
exit code: 0
```

The 83 files with re-run attempts are events_000002 to events_000084, the Drill 2 switch-over files the runbook says stay in the list for good. None of them is from this incident.

## 4. RUNBOOK GAPs and RUNBOOK WRONGs (most misleading / slowing first)

1. **RUNBOOK WRONG: "other Spark processes".** The runbook says this line appears "only if something else is left over", and Drill 1 step 4 treats it as something to stop. Status showed `other Spark processes: 3 (pids 165, 168, 169)` while the one restarted job ran healthy, straight after a container restart, so nothing could have been left over. Someone following step 4 literally might kill parts of a healthy job. The runbook should say what these processes are while a job runs, or status should label them as part of the job.
2. **RUNBOOK GAP: batches that are all duplicates in normal running.** Batches 77-86 each read new files and inserted 0 rows, all duplicates. The runbook only explains all-duplicate batches as a redone batch or a new stream's first batch. An on-call engineer could mistake this for double processing, or for files being replayed. Reconcile settled it, but the runbook should say when this is normal, for example a feed that resends events.
3. **RUNBOOK GAP: is a cold test a rehearsal?** Step 9 says to leave the job running after an incident and to stop it gracefully "at the end of a rehearsal". It doesn't say which one a cold test or drill is.
4. **RUNBOOK GAP: the feed died with the container.** The runbook says starting the feed is not on-call's job. It doesn't say to tell whoever runs the feed that it was cut off. So "once the feed has finished" really meant "once it had died".
5. **RUNBOOK GAP (minor): the save recipe misses Docker's own errors.** With the spark container down, `docker compose exec -T spark ... | Out-File` writes an empty file, and the `service "spark" is not running` message goes only to the terminal.
6. **RUNBOOK GAP (minor): "not settled yet" with the job dead.** "In landing/, not settled yet" is described as holding only files a few seconds old. With the job (and so the settler) dead it held an 81 s file. That is expected, but the runbook doesn't say so.
7. **Not yet rehearsed, now done:** the kill of the whole Spark container. The runbook's prediction was right: bring the container back with `docker compose up -d`, then status says `killed (no stop line in the log)` and Drill 1 recovers it.

## 5. Tempted to look outside the runbook

I was tempted to open the session-1 `dm_*` files in this folder, and to read `status.py`'s source, to find out what the 3 "other Spark processes" and the all-duplicate batches were. I didn't do either.
