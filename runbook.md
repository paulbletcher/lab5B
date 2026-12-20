# Runbook

For whoever is on call. You need Docker and basic SQL; you don't need to know the code.

Run every command in Windows PowerShell from the repo root. Copy them as they are. Where a command contains `<...>`, replace that part, including the angle brackets.

## What this is, in one minute

- **The feed.** Shoppers' events arrive as CSV files in the landing folder, `/opt/kloudkart/landing` inside the Spark container.
- **The settler.** A thread inside the job looks at `landing/` every half second. Once a file has not changed for 2 seconds, it links the file into `landing/ready/`. Spark reads only `ready/`, so it never sees a half-written file. The originals stay in `landing/`.
- **The job.** Spark Structured Streaming, started by hand in the Spark container. Every 5 seconds it picks up the new files in `ready/` as one batch. It writes the whole batch to PostgreSQL in ONE transaction: `raw_events` (clean events), `quarantine` (rejected lines, with the reason), `scoreboard` (counts and value per minute, category and event type), and `pipeline_metrics` / `pipeline_file_metrics` (what each batch did). Only after that COMMIT does Spark mark the batch done in its checkpoint (`commits/N`).
- **Where things live.** The Spark container has two Docker volumes: `spark_landing` (the feed, at `/opt/kloudkart/landing`) and `spark_checkpoints` (at `/opt/kloudkart/checkpoints`). The checkpoints volume holds one folder per stream, plus `logs/` for job logs. The tables are in the `db` container (PostgreSQL). The job's log goes to the terminal that started it, and to one fixed file: `/opt/kloudkart/checkpoints/logs/stream_job.log`. Every run appends to that same file, so the end of it is always the job that ran last. The other files in `logs/` (`drill1.log`, `drill2.log`, `run.log` and so on) are evidence from the rehearsals; ignore them.
- **Why a kill can't double count.** A kill before the COMMIT leaves nothing in the tables, and Spark redoes the batch on restart. A kill after the COMMIT makes Spark redo a batch that is already in the tables. Every event is stored once by its ID and the scoreboard is recounted, never added to, so every row of the redone batch comes back as a duplicate.

## Quick reference

| What | Command |
|---|---|
| Status (run this first) | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py` |
| Start the job | `docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py --stream-name <current stream>` |
| Stop the job | `docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'` |
| Check the numbers | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py` |
| Rebuild the scoreboard | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/rebuild_scoreboard.py` |
| End of the job log | `docker compose exec spark tail -n 30 /opt/kloudkart/checkpoints/logs/stream_job.log` |
| Warnings and errors in the log | `docker compose exec spark grep -e WARNING -e ERROR /opt/kloudkart/checkpoints/logs/stream_job.log` |
| Containers | `docker compose ps` |
| Freshness alert running? | `docker ps --filter name=kloudkart_alert` |
| Freshness alert, one check by hand | `docker compose exec spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py --once` |

## The current stream

Each stream has a name, and the name is also the name of its checkpoint folder. The job's default name is `raw_events_v1`. The Drill 2 rehearsal switched to `raw_events_v2`. The Phase 6 measurement run then started again from nothing (files, every checkpoint and the tables cleared: `evidence/phase6/fresh_start.txt`) with the default name, so the current stream is `raw_events_v1` again.

Always start the job with the name `status.py` prints under "start the job with". Leaving out `--stream-name` means `raw_events_v1`. That is right only while `raw_events_v1` is the current stream. After a switch-over to another name it would start a stream with no checkpoint (or an old one), and Spark would re-read every file. The data stays right (every row comes back as a duplicate), but it is slow and confusing.

## Start

1. Check that both containers are up:
   ```powershell
   docker compose ps
   ```
   You should see `db` and `spark` running. If either is missing, run `docker compose up -d` and check again.
2. Run status:
   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py
   ```
   You should see `stream job running: no`, a line `start the job with: --stream-name <name>`, and `VERDICT: STOPPED`.
   - If a job is already running, don't start another one. Never run two streams at once (see "Rules that keep the numbers right").
   - If it prints any WARNING, read it and don't start until you understand it.
3. In a terminal of its own, start the job with the name from step 2:
   ```powershell
   docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py --stream-name raw_events_v1
   ```
   It keeps running in that terminal; leave it open. Its log also goes to `/opt/kloudkart/checkpoints/logs/stream_job.log` (always that file; don't add `--log-file`), which is where status and the log commands in "Quick reference" read it.
4. Started looks like this in the log, within about 10 seconds:
   ```
   INFO kloudkart.stream: starting raw_events_v1: landing /opt/kloudkart/landing, reading /opt/kloudkart/landing/ready, checkpoint /opt/kloudkart/checkpoints/raw_events_v1, trigger 5s
   INFO kloudkart.settler: settler started: ...
   INFO kloudkart.stream: stream raw_events_v1 started
   ```
   Then one `batch N: ...` line for each batch that has files. If the job ends instead, see "When something else goes wrong".
5. Run status again. The verdict should be `HEALTHY` once the job has caught up, with or without files arriving. Right after a restart it can be `BEHIND` for a while (see "Check health"). Under "Job" you also see `its Java launcher (part of the job): pid <n>`: that is the Java process `spark-submit` starts for the job, not a second job. And `job processes: <n> (driver, launcher, ...)`: every process that belongs to the job, including the PySpark workers Spark starts once a batch runs (for example `5 (driver, launcher, 3 PySpark workers)`). They are the job, not leftovers; never kill them.
6. Check that the freshness alert is running: `docker ps --filter name=kloudkart_alert` shows it `Up`. If not, start it (see "Freshness alert", "Start it, check it, stop it").

**The feed.** In this lab the generator stands in for the real feed. It runs inside the Spark container, so a stopped or restarted container stops it too. The person running the exercise starts it by hand, with the command from the README ("Run the pipeline", step 3), for example:

```powershell
docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 3
```

Don't add the generator's `--emit-truth` option.

## Stop

1. From another terminal:
   ```powershell
   docker compose exec spark pkill -INT -f '^python3 .*stream_job.py'
   ```
   You should get no output and exit code 0. The job's terminal ends with `stream <name> stopped (exit code 0)`.
2. Run status. You should see `stream job running: no`, no "other Spark processes" line, and `VERDICT: STOPPED`.

Ctrl-C in the job's own terminal is just as safe for the data: an unfinished batch rolls back, and a finished one is never loaded twice. But Ctrl-C also reaches Spark's Java launcher, which exits with code 130 before the job can log its last line. Prefer `pkill`.

## Check health; healthy vs stuck

### status.py

`status.py` is read-only and safe at any time. Its verdict:

| Verdict | Means | What to do |
|---|---|---|
| `HEALTHY` (exit 0) | The job runs, and no file has waited 30 s or more without being committed. | Nothing. |
| `BEHIND` (exit 1) | The job runs, and the oldest waiting file is 30 to 120 s old. | Often normal right after a restart, or during a big first batch. Run status again in a minute. If the oldest age keeps growing, treat it as STUCK. |
| `STUCK` (exit 1) | The job runs, but a file has waited over 120 s. | Look at the end of the job log. A `batch N` line every few seconds means the job is working but not keeping up. No new batch lines at all means it is hung: stop it, check status, start it again, and watch the next batch. |
| `STOPPED` (exit 1) | No job process. | If it should be running, follow "Start" (or "Drill 1" if it died). |

Exit code 2 means status could not run: the database is unreachable, or a folder is missing. See "When something else goes wrong".

The other sections of the status output:

- **Waiting files.** "In landing/, not settled yet" should only hold files a few seconds old while the job runs: the settler waits until a file has not changed for 2 seconds. The settler runs inside the job, so while the job is down, new files pile up here and get older; they are picked up after the restart. "In ready/, not processed yet" is the files Spark has not committed yet. `.partial` files are the generator's half-written files; the job ignores them.
- **Job.** The job's Python process (the driver) and its stream name, the job's own Java launcher, and `job processes`: the driver, the launcher and everything they started, such as the PySpark workers, all part of the job. "Other Spark processes" appears only for PySpark processes that belong to no job. With no job running they are left over, and status prints the command that stops them. With a job running, status never advises killing anything: don't. Then the job's log, its last line and the time of that line, and `how the job last ended`:
  - `running`: a job is running now.
  - `stopped cleanly at <time>`: the last run ended with a graceful stop (`stream <name> stopped (exit code 0)`).
  - `failed at <time>: read the end of the log`: the last run ended with an `ERROR` or `exit code 1`. Read the end of the log (see "When something else goes wrong").
  - `killed (no stop line in the log): the last thing it logged was at <time>`: the last run never logged a stop line. It was killed, or its container stopped. That time is the latest the job could have died.
  - `no log file yet at ...`: no job has run with the fixed log yet. This is not an error.
- **In flight.** A batch Spark planned (`offsets/N`) but has not marked done (`commits/N`). While the job runs, that is just the batch in progress. With no job running, status says which side of the database COMMIT the batch stopped on (see "Drill 1").

### Batches of only duplicates

A batch line like `batch 85: 2 file(s), 82 rows read = 0 inserted + 82 duplicate + 0 quarantined` reads new files but inserts nothing. Those files hold events that are already loaded (each event is stored once by its ID), for example a file uploaded again. That is the pipeline protecting the numbers, not an error, and the batch is not slow or stuck. `reconcile.py` is the proof: check 2 ("Nothing twice") passes. In this lab, running the generator again with the same cohort repeats earlier events, so its files come in as all duplicates; that is why every batch of the whole-container kill rehearsal was 0 inserted.

### reconcile.py

`reconcile.py` checks the feed files against the tables: nothing lost, nothing counted twice, nothing invented, every line read, and the scoreboard equal to a fresh recount. It is read-only, and safe for the data while the job and the generator run.

**Memory, once the tables are big.** Reconcile loads the whole feed and the tables into memory, inside the same 4 GiB Spark container as the job. After the Phase 7 load test (42,072 files, 3.4 million rows), running it while the job ran pushed the container to its limit and the kernel killed reconcile (`Killed`, exit code 137). The job survived that time, but the kernel could have picked the job instead. With the job stopped, it passed at 4,095 MiB of 4,096 (`evidence/phase7/reconcile_memory.txt`). At that size, stop the job gracefully before running reconcile.

```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/tools/reconcile.py
```

| Exit code | Means |
|---|---|
| 0 | PASS: every check passed and no file is pending. |
| 1 | FAIL: at least one check failed. The report says which, with examples. |
| 2 | Could not run: database unreachable, landing folder missing, or an unexpected error. |
| 3 | PASS so far: every check passed, but some files are not processed yet. Normal while the feed runs. |

"Files read by more than one committed attempt" (the summary's "files with re-run attempts") counts two different things:

- **The same stream read a file twice.** That is a batch redone after a failure after the database COMMIT (see "Drill 1"). The second attempt found only duplicates.
- **A new stream re-read a file after a checkpoint switch-over** (see "Drill 2"). Each such file has one attempt per stream: the old stream's, and the new stream's first batch, which found only duplicates. These stay in the list for good (until the tables are reset). After the Drill 2 rehearsal, 83 files (`events_000002` to `events_000084`) were listed with 2 attempts for this reason. The tables have been reset since, and the Phase 6 run showed 0 files with re-run attempts.

Either way, check 4 must still PASS: the per-file counts match the tables.

### Keeping a copy of the output

To save the output of `status.py` or `reconcile.py` (for an incident record, say), join the two streams inside the container and write the file as ASCII:

```powershell
docker compose exec -T spark sh -c 'python3 /opt/kloudkart/jobs/tools/status.py 2>&1' | Out-File -Encoding ascii status.txt; "exit code: $LASTEXITCODE"
```

Both scripts write their log lines to standard error. Windows PowerShell wraps redirected standard error from a program (`2>&1` outside the container) in an error message. A plain `>` writes UTF-16 or a byte-order mark instead of plain text. `-T` stops Docker from adding terminal control characters. `$LASTEXITCODE` is still the script's exit code.

### The log's "over the 30s bar" warnings

The job logs a WARNING when the oldest file in a batch waited more than 30 s:

```
WARNING kloudkart.stream: batch 27: oldest file waited 37.7s, over the 30s bar
```

These are expected for the first one or two batches after any restart: those files waited during the outage, the batch itself was not slow. In the Drill 1 rehearsal they were between 37.7 and 69.2 s. A fresh checkpoint's first batch re-reads every file ever received, so it logs the age of the oldest file in the feed (366.3 s in the Drill 2 rehearsal). Warnings that keep coming while the job runs normally are not expected: check status.

## Freshness alert

### What it watches, and why

`jobs/tools/freshness_alert.py` checks every 15 s the age of the **oldest waiting file**: a `.csv` in `landing/` or `landing/ready/` whose name has no per-file metrics row yet, in any stream. These are the same "waiting files" `status.py` shows; the alert uses status.py's own code for them. No waiting files means healthy.

It does not watch "time since the last batch". With an idle feed there is no batch for a long time and nothing is wrong. A file that keeps getting older is exactly the problem: landed, but not queryable. So the alert catches a dead, hung or slow job, and stays quiet when the feed is idle.

### When it emails

Emails go to `oncall-data@kloudkart.example`, from `pipeline-alerts@kloudkart.example`. In this lab they go to Mailpit, the inbox at http://localhost:8025.

| Email | When |
|---|---|
| `[FIRING] Kloud Kart scoreboard is stale: oldest file waiting <N> s` | The oldest waiting file is older than 30 s. |
| `[FIRING] Kloud Kart scoreboard is stale: cannot reach the database` | The check failed 2 times in a row (30 s): with the database down, nothing can be queryable. One failed check alone fires nothing. |
| `[STILL FIRING] ...` | At most one reminder every 30 minutes while it lasts. |
| `[RESOLVED] Kloud Kart scoreboard is fresh again` | After 2 healthy checks in a row (one is not enough). It says how long the problem lasted. |

Nothing else is sent. An email counts as sent only once the mail server has accepted it. If it refuses or can't be reached, the alert logs an `ERROR` (`email ... NOT sent`) and tries again at the next check.

### Who acts, and the first step

The on-call data engineer. First run status:

```powershell
docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py
```

then follow "Drill 1: the job died". The FIRING email gives the same first step, the oldest waiting file, its age, how many files are waiting and since when.

### Expected alerts

- **Any job outage longer than about 30 s while files keep arriving** fires it, and the restart resolves it: a stop for a deploy, a restart, Drill 1. Rehearsed (see below).
- **A Drill 2 switch-over** fires it if the feed is running, because the job is down for longer than 30 s (111 s in the Drill 2 rehearsal). The new stream's first batch re-reads every old file, but that alone does not fire the alert: those files already have metrics rows from the old stream, so they are not waiting. Not rehearsed with the alert running.
- **A long outage** sends a reminder every 30 minutes until it is fixed.

### Start it, check it, stop it

Start it after the containers are up, at the start of a shift if it is not running, and after any `docker compose down` or Docker Desktop restart:

```powershell
docker compose --profile alerts up -d mailpit
docker compose run -d --rm --name kloudkart_alert spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py
```

It runs in its own container, `kloudkart_alert`, from the Spark image, so it sees the landing volume. If Docker says the name `kloudkart_alert` is already in use, one is already running: check it (below) and don't start a second.

Check that it is running:

1. `docker ps --filter name=kloudkart_alert` shows one line, `Up ...`.
2. Its log has a heartbeat line every 5 minutes, for example `alive, last check healthy, not firing, oldest waiting 3 s, 2 file(s) waiting`. If the newest heartbeat is more than 5 minutes old, it is not checking.
   ```powershell
   docker compose exec spark tail -n 5 /opt/kloudkart/checkpoints/logs/freshness_alert.log
   ```
3. One check by hand (sends nothing, doesn't touch the state). Exit code 0 healthy, 1 breached, 2 could not check:
   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/tools/freshness_alert.py --once
   ```

Read its log: `/opt/kloudkart/checkpoints/logs/freshness_alert.log` (also `docker logs kloudkart_alert`), in UTC. It has one start line with every setting, then `state loaded`, the heartbeats, and one line for every state change: `state change: healthy -> BREACHED`, `email FIRE sent`, `state change: breached -> RESOLVED`, `email RESOLVED sent`, `email ... NOT sent` (an ERROR), and `stopped (exit code 0)`. Problems only: `docker compose exec spark grep -e WARNING -e ERROR /opt/kloudkart/checkpoints/logs/freshness_alert.log`.

Stop it: `docker stop kloudkart_alert`. It finishes the current check, writes its state, and logs `stopped (exit code 0)`. The container is then removed.

### Its state

`/opt/kloudkart/checkpoints/alerts/freshness_state.json`, in the checkpoints volume, so it outlives the container. It holds firing or not, since when, when FIRE and the last email went out, a RESOLVED not yet sent, and the healthy and failed counters in a row. The file is replaced whole on every check, never half-written. A restart of the alert while it is firing does not send a second FIRE. `status.py` does not list `alerts/` as a checkpoint.

Reset it only with the alert stopped:

```powershell
docker stop kloudkart_alert
docker compose exec spark rm -f /opt/kloudkart/checkpoints/alerts/freshness_state.json
```

After a reset while it was firing, the next breached check sends a new FIRE, and no RESOLVED comes for the old one.

### Its limits

- **If the alert container itself dies, nothing alerts.** There is no dead-man's switch: nobody is told that the alert stopped. Check it is running at the start of every shift and after any `docker compose down` or Docker restart (see "Start it, check it, stop it").
- Whether it survives `docker compose kill spark` was **not rehearsed**. It runs in its own container (`kloudkart_alert`), not in the `spark` service's container, so it is not expected to die with it, but that was not tested.
- The database-down rule and the retry after a refused email are covered by unit tests (`jobs/tests/test_freshness_alert.py`), not rehearsed live.

### Rehearsed: a forced stop with the feed running

Rehearsed in Phase 6 (`evidence/phase6/`, see `latency_report.md`). The job was stopped gracefully at 20:08:16Z while the generator kept running. The alert sent FIRE at 20:08:47Z, 31.6 s after the stop (oldest file waiting 33 s, 12 files waiting). The job was restarted at 20:09:58Z, and its first batch committed at 20:10:13Z. The alert sent RESOLVED at 20:10:32Z, 18.9 s after that first commit; the breach lasted 105 s. Exactly 2 emails were sent, and none in the 12 minutes of normal running before the stop. The most the delay can be is 30 s (threshold) + 15 s (check interval) = 45 s after the first file is left waiting.

## Drill 1: the job died

Use this when the job stopped without a graceful stop: killed, crashed, or its container restarted.

1. Check the containers first:
   ```powershell
   docker compose ps
   ```
   If `spark` (or `db`) is not running, bring it back BEFORE anything else:
   ```powershell
   docker compose up -d
   docker compose ps
   ```
   Until then, status can't run: Docker says `service "spark" is not running`, and a saved copy of status (see "Keeping a copy of the output") is empty, because that message goes to the terminal, not into the file. If the whole Spark container was down, the generator that runs inside it died too (see step 6).
   Then run status:
   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/tools/status.py
   ```
2. Read `how the job last ended` under "Job" (see "Check health" for what each answer means):
   - `killed (no stop line in the log)`: the job died without stopping. Its last log line is the latest it could have died: use that time as the start of the outage.
   - `failed at <time>`: a batch failed. Read the end of the log first (see "When something else goes wrong"), fix the cause, then go on with step 3.
   - `stopped cleanly at <time>`: someone stopped it gracefully. Nothing died; this is a plain restart (see "Start"). The steps below are still safe.
   If this contradicts what you were told (for example "it was killed", but status says `stopped cleanly`), believe the log and the checkpoint: they are written by the job itself. Say in the incident notes what you were told, and what the log and the checkpoint showed.
3. Read "In flight":
   - `nothing in flight`: the job died between batches. Nothing is half-done.
   - `metrics row ... committed after offsets/N was written: no`: killed or failed before the database COMMIT. Nothing from that batch is in the tables. On restart Spark redoes it.
   - `metrics row ... : yes`: killed or failed after the database COMMIT. The batch is in the tables. On restart Spark redoes it, and every row comes back as a duplicate.
   All three were rehearsed, and each recovered with the steps below.
4. Check that nothing is left running: `stream job running: no`, no Java launcher line, and no "other Spark processes" line. Only when NO job is running and status reports leftover Spark processes, stop them with the command status prints. Never kill anything while a job is running: its PySpark workers are part of the job (status counts them under `job processes`).
5. Start the job with the stream name status prints (see "Start", step 3).
6. Wait for the first `batch N` line in the log. If a batch was in flight, the first batch is that batch, redone. In the rehearsal, a batch killed before the COMMIT was redone once (55 rows inserted). A batch that failed after the COMMIT was redone with 0 inserted and 50 duplicates.
   - **No feed running.** If status shows no waiting files and none arrive, there is no new batch to wait for: the job has nothing to do, and that is fine. The proof is then reconcile with exit 0 and `pending 0` (step 7). Starting the feed is not on-call's job: in production the feed comes from the shop. In this lab, the person running the exercise starts the generator.
   - **The feed died too.** If the whole Spark container was down, the generator running inside it died with it. Tell whoever runs the feed (in this lab, the person running the exercise) that it was cut off; don't restart it yourself. Reconcile's final proof (step 7) is then taken once nothing is pending, on the files that did arrive.
7. Run reconcile until it gives exit 3 or 0 while the feed runs. Once the feed has finished and the job has caught up, it must give exit 0, with `pending 0` in the summary.
   - "Files read by more than one committed attempt" lists the files read twice. A file read twice by the SAME stream is a batch redone after a failure after the COMMIT, which is expected after that failure. The second attempt found only duplicates, and the per-file counts still match the tables. Files re-read by a newer stream after a switch-over are listed too; they are not part of this incident (see "reconcile.py").
8. If reconcile gives exit 1, stop and escalate. Don't delete the checkpoint, and don't reset anything.
9. **How to leave it** depends on what this was:
   - **After a real incident: leave the job running.** That is the point of recovering it. Before you hand over, status must say `VERDICT: HEALTHY`. It says HEALTHY whether the feed is running or idle, as long as no file has waited 30 s. `BEHIND` right after the restart is fine if it turns HEALTHY within a minute or two.
   - **After a rehearsal, drill or test** (including a cold test of this runbook): stop the job gracefully (see "Stop"), never with a kill, and check status says `stopped cleanly`.

**What to tell people about what was in flight.** If the batch died before the COMMIT, its files were simply late: none of their rows were visible until the restart, and then all of them were. If it died after the COMMIT, its rows were already visible and stayed correct; the restart re-read the files and changed nothing. Either way no event was lost or counted twice, and reconcile proves it. If nothing was in flight, say so: the job died between batches, and nothing was half-done.

**How long it was down.** From when the job died (with `killed`, the time of the last log line status shows; with `failed`, the time of the failure) to the first committed batch after the restart (status's "Last committed batch", or the first `batch N` line in the log). It was 32 to 50 s in the rehearsal, including the checks. With no feed running there is no first batch. Then give the time from the death to the restart (`stream <name> started` in the log), and say that no file was waiting.

**Catch-up after an outage at load: rehearsed** in the Phase 7 load test (`evidence/phase7/steps/x3_results.txt`). The feed ran at 3 times today's rate (79 events per second). The job was stopped gracefully for 2 minutes and then restarted. The first batch after the restart took every waiting file at once: 138 files, 10,562 rows, in 5.33 s, committed 20.69 s after the restart was requested. Files that landed from 10 s after the restart on had a p95 under 10 s. The freshness alert sent one FIRE and one RESOLVED. The job has no cap on files per batch, so after a longer outage, or at a higher rate, the first batch is bigger and takes longer (the largest measured, under overload, was 5,803 files in 105.4 s: `load_test_report.md`). The data is safe either way.

**A kill of the whole Spark container: rehearsed** in the runbook cold test, `evidence/phase5/runbook_cold_test/attempt_2/`. The container was killed at 19:24:57Z, a session using only this runbook brought it back (`docker compose up -d`, then the steps above; status said `killed (no stop line in the log)`, nothing in flight), the first new batch committed at 19:26:37Z (about 100 s from the last log line, including bringing the container back), and reconcile passed.

## Drill 2: a change the checkpoint can't absorb

### First, which kind of change is it?

Ask: does the change touch Spark's query, or only the SQL and Python that write the tables? Spark's query here reads whole files from `landing/ready/` and hands each batch to the writer. It keeps no state between batches: no aggregation, no watermark, no de-duplication in Spark. The checkpoint holds only which files were read in which batch.

- **Only SQL, or the Python that cleans and writes rows** (for example a new scoreboard column, or a new event type spelling): the existing checkpoint stays valid. Use the light path.
- **Spark's query itself** (a different source, such as another folder or a queue instead of files, or a stateful operation added to the query): the old checkpoint no longer matches the query. Use the full switch-over with a new stream name.

A change to how rows are cleaned applies only to files read after the restart; rows already in the tables are not re-cleaned.

### The light path (same checkpoint)

Not rehearsed as such: its steps are the rehearsed switch-over's steps without the rename and the new name.

1. Stop the job gracefully (see "Stop"). Run status: `STOPPED`, nothing in flight.
2. Deploy: put the new code in the repo working tree (for example `git pull`). The Spark container sees `jobs/` directly, so nothing needs rebuilding.
3. If there is SQL: `powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1`. Expect it to finish without errors. It is safe to re-run.
4. If the change touches how the scoreboard is counted: rebuild it, with nothing writing:
   ```powershell
   docker compose exec spark python3 /opt/kloudkart/jobs/tools/rebuild_scoreboard.py
   ```
   Expect exit 0 and `RESULT: DONE`.
5. Start the job with the SAME stream name (see "Start").
6. Run reconcile: exit 3 or 0, then 0 once the feed has finished.

### The full switch-over (new checkpoint)

In the rehearsed order. In the examples the current stream is `raw_events_v2` and the new one is `raw_events_v3`.

1. **Stop gracefully** (see "Stop"). Status: `STOPPED`, nothing in flight. Note the current stream name.
2. **Deploy** the new code into the repo working tree.
3. **Apply the SQL:** `powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1`. Expect no errors.
4. **Reconcile** (`reconcile.py`). If the scoreboard's shape changed, check 5a failing is expected: the existing cells don't have the new values yet. Any other failed check: stop and escalate.
5. **Rebuild the scoreboard** with nothing writing (`rebuild_scoreboard.py`). Expect exit 0.
6. **Reconcile again.** Expect exit 3 or 0, with every check passing.
7. **Retire the old checkpoint** by renaming it with the UTC time:
   ```powershell
   docker compose exec spark mv /opt/kloudkart/checkpoints/raw_events_v2 /opt/kloudkart/checkpoints/raw_events_v2.retired-<YYYYMMDDTHHMMZ>
   ```
   For example `raw_events_v2.retired-20270105T0930Z`. Status then lists it as `retired`.
8. **Start the job with a NEW stream name**, for example `--stream-name raw_events_v3` (see "Start", step 3). Until the new stream's first batch commits, status warns that the running job's stream differs from the current stream. That is expected here, and only here.
9. **Check the first batch.** The new stream re-reads every file, so files the old stream finished must come back as duplicates only. Run, with the old and new names:
   ```powershell
   $sql = @'
   SELECT CASE WHEN f.source_file IN (SELECT fo.source_file FROM pipeline_file_metrics fo JOIN pipeline_metrics mo USING (metric_id) WHERE mo.stream_name = :'old') THEN 'finished by the old stream' ELSE 'not finished by the old stream' END AS files,
          count(*) AS n, sum(f.rows_read) AS read, sum(f.rows_inserted) AS inserted, sum(f.rows_duplicate) AS duplicate, sum(f.rows_quarantined) AS quarantined
   FROM pipeline_file_metrics f JOIN pipeline_metrics m USING (metric_id)
   WHERE m.stream_name = :'new' AND m.batch_id = 0
   GROUP BY 1 ORDER BY 1;
   '@
   $sql | docker compose exec -T db sh -c 'psql -X -U $POSTGRES_USER -d $POSTGRES_DB -v old=raw_events_v2 -v new=raw_events_v3'
   ```
   On the "finished by the old stream" row, `inserted` and `quarantined` must be 0. In the rehearsal that row was 83 files, 6634 read, 0 inserted, 6634 duplicate, 0 quarantined. If either is not 0, stop the job and escalate.
10. **Reconcile** until exit 3 or 0, and 0 once the feed has finished. After that, the retired checkpoint may be deleted (see "Checkpoints").

What to expect:

- **Don't run the database tests (`test_db.ps1`) during a real switch-over.** They can't run while a job runs, and they were run in the rehearsal.
- **The new stream's first batch re-reads every file.** So it takes longer the longer the feed has run: 5.5 s for 9,372 rows in the rehearsal. It also logs an "over the 30s bar" WARNING with the age of the oldest file in the feed. That warning is expected.
- **The outage.** From the old stream stopping to the new stream's first commit, it was 111 s in the rehearsal, most of it checks. The steps that can't be skipped took about 22 s: one `init_db.ps1` run (4 s), the rebuild (0.2 s), and from the job's start to its first commit (18 s).

## Checkpoints: when it is safe to delete one, and when it isn't

- **The current stream's checkpoint: never delete it while its tables are kept.** Spark would re-read every file. That is safe for the data, because every row would come back as a duplicate, but it is slow and confusing. If a checkpoint seems broken, stop and escalate.
- **A retired checkpoint** (`<name>.retired-<UTC time>`): keep it until the new stream has reconciled with exit 0. After that it may be deleted:
  ```powershell
  docker compose exec spark rm -rf /opt/kloudkart/checkpoints/<name>.retired-<UTC time>
  ```
- **Starting again from nothing:** delete the files, the checkpoints and the tables together, never one without the others. A checkpoint without its tables, or tables without their checkpoint, no longer describe the same data. Stop the job first, then:
  ```powershell
  docker compose exec spark sh -c 'rm -f /opt/kloudkart/landing/*.csv /opt/kloudkart/landing/.*.partial /opt/kloudkart/landing/ready/*.csv'
  docker compose exec spark rm -rf /opt/kloudkart/checkpoints/<every stream folder status lists>
  powershell -ExecutionPolicy Bypass -File .\scripts\init_db.ps1 -Reset
  ```
  The table reset asks you to type `RESET`. A person runs it, at the prompt; it can't be piped in. Leave `logs/` alone. Also reset the freshness alert's state, with the alert stopped (see "Freshness alert", "Its state"); then start it again.

## Rules that keep the numbers right

- **Never run two streams at once.** Two jobs would read the same files and write the same tables at the same time, each with its own idea of what is done. Status warns if it sees two.
- **Don't run the database tests while a job runs.** Run `test_db.ps1` and the database Python tests only with no job running.
- **Don't use the generator's `--emit-truth` option.**
- **Never run `init_db.ps1 -Reset` on a live system.** It deletes every loaded event, quarantine row, scoreboard count and metric.

## Routine changes

**Add a category.** One INSERT, with no restart needed:

```sql
INSERT INTO categories (category) VALUES ('New Category');
```

Also add it to the list in `sql/005_categories.sql`, so a database built from scratch has it too. Events already stored as `unknown` are not changed.

**Add a product.** One INSERT into `product_catalog`. The category must already exist in `categories` and can't be `unknown`. `rows_seen` must be over 0, and `agreement_pct` between 0 and 100:

```sql
INSERT INTO product_catalog (product_id, category, rows_seen, agreement_pct) VALUES (<id>, '<category>', <rows seen>, <agreement %>);
```

The table is defined in `sql/050_product_catalog.sql`. Its data is in `sql/055_product_catalog_data.sql`, which is generated from the feed (the command is in that file's header); add the product there too, or regenerate the file.

**Add an event type.** Today a line with an unknown event type is quarantined as `unknown_event_type`, never guessed. To accept a new one:

1. **Mapping:** add its spellings to `EVENT_TYPE_MAP` in `jobs/common/cleaning.py`. `jobs/tools/profile_feed.py` has the same map; keep them equal.
2. **The CHECK constraints** in `raw_events` (`sql/010_raw_events.sql`) and `scoreboard` (`sql/030_scoreboard.sql`). Those files only create missing tables, so an existing database also needs a new numbered SQL file that drops and re-adds `raw_events_event_type_check` and `scoreboard_event_type_check` with the new list.
3. **The view** `scoreboard_by_minute` in `sql/035_scoreboard_value.sql`. A new column can only be added at the end of the view.
4. **Quarantined `unknown_event_type` rows** from before the change stay in quarantine. Nothing reprocesses them yet; that is not built.

Deploy it with the light path (see "Drill 2"). Run the database tests before deploying, with no job running.

## When something else goes wrong

- **The job exits with code 1.** A batch failed. Read the end of the log (`tail`, see "Quick reference"); the `ERROR` line says why. The batch's transaction was rolled back, unless the failure came after the COMMIT, as in the next item; status's "In flight" section tells you which. Don't delete the checkpoint. Fix the cause, then start the job again with the same stream name, and run reconcile.
- **The database is unreachable.** Reconcile or status exits with code 2 and says it cannot connect, and a running job fails its next batch. Run `docker compose ps`. If `db` is not running, run `docker compose up -d`, wait until `docker compose ps` shows `db` as healthy, then follow "Start".
- **"Permission denied" on the checkpoint's `commits/`.** The job fails with an error like `.../commits/..20.<id>.tmp.crc (Permission denied)` and exit code 1. This was seen in the rehearsal, where `commits/` had been made read-only (555). The batch was already committed in PostgreSQL. Restore the folder's permissions, check them, then start the job again:
  ```powershell
  docker compose exec spark chmod 755 /opt/kloudkart/checkpoints/<stream>/commits
  docker compose exec spark ls -ld /opt/kloudkart/checkpoints/<stream>/commits
  ```
  You should see `drwxr-xr-x ... spark spark`. On restart Spark redoes the batch, and every row comes back as a duplicate.

## Evidence

- `evidence/phase3/stop_test.txt`: a graceful stop, exit code 0.
- `evidence/phase5/drill1/`: Drill 1 rehearsal: killed before the COMMIT, failed after the COMMIT, a plain kill; final reconcile PASS.
- `evidence/phase5/drill2/`: Drill 2 rehearsal: switch-over from `raw_events_v1` to `raw_events_v2` with the scoreboard value change; final reconcile PASS.
- `evidence/phase5/status_stopped.txt`: `status.py` on the stopped system.
- `evidence/phase5/runbook_cold_test/attempt_2/`: cold test of this runbook: a whole-container kill, recovered by a session that read only the runbook; final reconcile PASS.
- `evidence/phase6/`: the 20-minute latency run and the freshness alert rehearsal: a forced graceful stop with the feed running fired the alert, the restart resolved it; final reconcile PASS. See `evidence/phase6/README.md` and `latency_report.md`.
- `evidence/phase5/spark_processes_while_running.txt`: the job's processes while it ran a batch: Java launcher, Python driver, PySpark daemon and workers.
