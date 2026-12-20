-- Phase 7: one step of the load test. Throughput, per-file landed-to-queryable
-- latency, batch sizes and durations, per minute of the step, and (for the
-- catch-up test) the first batch after a restart and how long until files
-- were fresh again.
--
-- Read-only: one REPEATABLE READ READ ONLY snapshot, rolled back at the end;
-- it creates nothing (the step's files and batches are CTEs in each query).
-- Run it once the step's backlog has cleared. From the repo root (Git Bash),
-- the window as psql variables (UTC, host clock, from
-- evidence/phase7/steps/timeline.txt):
--
--   MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c "psql -X -a -v ON_ERROR_STOP=1 \
--     -v t_start=<step start> -v t_end=<generator end> -v steady_end=<end of steady> \
--     [-v restart_at=<restart requested>] -U \$POSTGRES_USER -d \$POSTGRES_DB 2>&1" \
--     < sql/checks/phase7_load.sql > evidence/phase7/steps/<label>_sql.txt
--
-- Variables (the host clock's whole seconds, as date -u +%FT%TZ writes them;
-- t_end and steady_end are taken as the END of that second, + 1 s, so a file
-- that landed at 12:00:03.6 is inside a window that ends at 12:00:03):
--   t_start     the step's start (just before the generator container starts)
--   t_end       the generator's end (just after its container exits)
--   steady_end  the end of the steady window: t_end, except for x3, where it
--               is the graceful stop at 4:00
--   restart_at  optional: when the job restart was requested (x3 only)
--
-- Definitions:
--   - A file's latency is landed (file modification time) to the FIRST commit
--     of a batch that read it (file_latency); a file read again by a re-run
--     batch keeps its first commit.
--   - Steady window: files landed from t_start + 30 s to steady_end (with
--     restart_at: and committed by steady_end).
--   - Last minute: files landed from steady_end - 60 s to steady_end (same
--     rule).
--   - Throughput: rows read by batches COMMITTED from t_start to t_end,
--     divided by the window's seconds.
--   - The step's batches: every batch that read at least one file landed from
--     t_start to t_end (so the batches after t_end that drain the backlog
--     count too).
-- Lines starting "KV " are for scripts/phase7_step_summary.py.

-- With a restart (x3), files committed after the stop are outage-affected,
-- not steady (as in Phase 6), so the steady window also needs the file to be
-- committed by steady_end; without one, any commit time counts.
\if :{?restart_at}
\set steady_commit_limit :steady_end
\else
\set steady_commit_limit infinity
\endif

BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET TIME ZONE 'UTC';

-- Q0. The window.
SELECT :'t_start'::timestamptz                              AS t_start,
       :'t_start'::timestamptz + interval '30 seconds'      AS steady_from,
       (:'steady_end'::timestamptz + interval '1 second')                           AS steady_end,
       (:'t_end'::timestamptz + interval '1 second')                                AS t_end,
       extract(epoch FROM (:'t_end'::timestamptz + interval '1 second') - :'t_start'::timestamptz) AS window_s;

-- Q1. Files landed in the window (compare with the generator's output).
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT count(*) AS files_landed, sum(rows_read) AS rows_read_first_commit,
       count(*) FILTER (WHERE commits > 1) AS files_committed_twice,
       min(file_landed_at) AS first_landed, max(file_landed_at) AS last_landed,
       max(committed_at) AS last_committed
FROM step_files;
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT count(*) AS files_landed, coalesce(sum(rows_read), 0) AS rows_landed FROM step_files \gset q1_
\echo KV files_landed :q1_files_landed
\echo KV rows_landed :q1_rows_landed

-- Q2. Throughput: batches committed in the window.
SELECT count(*) AS batches_committed, coalesce(sum(files), 0) AS files,
       coalesce(sum(rows_read), 0) AS rows_read,
       round(coalesce(sum(rows_read), 0)
             / extract(epoch FROM (:'t_end'::timestamptz + interval '1 second') - :'t_start'::timestamptz)::numeric, 2)
           AS rows_per_s
FROM pipeline_metrics
WHERE committed_at >= :'t_start'::timestamptz AND committed_at <= (:'t_end'::timestamptz + interval '1 second')
\gset q2_
\echo batches_committed :q2_batches_committed files :q2_files rows_read :q2_rows_read rows_per_s :q2_rows_per_s
\echo KV throughput_rows :q2_rows_read
\echo KV throughput_rows_per_s :q2_rows_per_s

-- Q3. Steady window, per file.
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT count(*) AS files,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p95_s,
       round(max(latency_s), 2) AS max_s,
       count(*) FILTER (WHERE latency_s >= 30) AS files_30s_or_more
FROM step_files
WHERE file_landed_at >= :'t_start'::timestamptz + interval '30 seconds'
  AND file_landed_at <= (:'steady_end'::timestamptz + interval '1 second')
  AND committed_at <= (:'steady_commit_limit'::timestamptz + interval '1 second')
\gset q3_
\echo files :q3_files p50_s :q3_p50_s p95_s :q3_p95_s max_s :q3_max_s files_30s_or_more :q3_files_30s_or_more
\echo KV steady_files :q3_files
\echo KV steady_p50_s :q3_p50_s
\echo KV steady_p95_s :q3_p95_s
\echo KV steady_max_s :q3_max_s
\echo KV steady_files_30s_or_more :q3_files_30s_or_more

-- Q4. Last minute of the steady window, per file.
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT count(*) AS files,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p95_s,
       round(max(latency_s), 2) AS max_s
FROM step_files
WHERE file_landed_at >= (:'steady_end'::timestamptz + interval '1 second') - interval '60 seconds'
  AND file_landed_at <= (:'steady_end'::timestamptz + interval '1 second')
  AND committed_at <= (:'steady_commit_limit'::timestamptz + interval '1 second')
\gset q4_
\echo files :q4_files p95_s :q4_p95_s max_s :q4_max_s
\echo KV last_minute_files :q4_files
\echo KV last_minute_p95_s :q4_p95_s

-- Q5. The step's batches: size and duration (committed_at - batch_started_at),
-- and the wait before the batch (batch_started_at - oldest file landed).
WITH step_batches AS (
    SELECT m.*, extract(epoch FROM m.committed_at - m.batch_started_at)::numeric AS duration_s,
           extract(epoch FROM m.batch_started_at - m.oldest_file_landed_at)::numeric AS waited_s
    FROM pipeline_metrics m
    WHERE m.metric_id IN (SELECT f.metric_id FROM pipeline_file_metrics f
                          WHERE f.file_landed_at >= :'t_start'::timestamptz
                            AND f.file_landed_at <= (:'t_end'::timestamptz + interval '1 second')))
SELECT count(*) AS batches, min(batch_id) AS first_batch, max(batch_id) AS last_batch,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY files) AS files_median, max(files) AS files_max,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY rows_read) AS rows_median, max(rows_read) AS rows_max,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_s)::numeric, 2) AS duration_p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_s)::numeric, 2) AS duration_p95_s,
       round(max(duration_s), 2) AS duration_max_s,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY waited_s)::numeric, 2) AS waited_p50_s,
       round(max(waited_s), 2) AS waited_max_s,
       max(committed_at) AS last_commit
FROM step_batches
\gset q5_
\echo batches :q5_batches first_batch :q5_first_batch last_batch :q5_last_batch
\echo files_median :q5_files_median files_max :q5_files_max rows_median :q5_rows_median rows_max :q5_rows_max
\echo duration_p50_s :q5_duration_p50_s duration_p95_s :q5_duration_p95_s duration_max_s :q5_duration_max_s
\echo waited_p50_s :q5_waited_p50_s waited_max_s :q5_waited_max_s last_commit :q5_last_commit
\echo KV batches :q5_batches
\echo KV first_batch :q5_first_batch
\echo KV last_batch :q5_last_batch
\echo KV files_per_batch_median :q5_files_median
\echo KV files_per_batch_max :q5_files_max
\echo KV rows_per_batch_median :q5_rows_median
\echo KV rows_per_batch_max :q5_rows_max
\echo KV batch_p50_s :q5_duration_p50_s
\echo KV batch_p95_s :q5_duration_p95_s
\echo KV batch_max_s :q5_duration_max_s

-- Q5b. The largest batch of the step (most rows).
WITH step_batches AS (
    SELECT m.*, extract(epoch FROM m.committed_at - m.batch_started_at)::numeric AS duration_s,
           extract(epoch FROM m.batch_started_at - m.oldest_file_landed_at)::numeric AS waited_s
    FROM pipeline_metrics m
    WHERE m.metric_id IN (SELECT f.metric_id FROM pipeline_file_metrics f
                          WHERE f.file_landed_at >= :'t_start'::timestamptz
                            AND f.file_landed_at <= (:'t_end'::timestamptz + interval '1 second')))
SELECT batch_id, files, rows_read, batch_started_at, committed_at,
       round(duration_s, 2) AS duration_s, round(waited_s, 2) AS waited_s
FROM step_batches ORDER BY rows_read DESC, batch_id LIMIT 1;

-- Q6. Per minute of landing: files, rows, p95 and worst latency, and the
-- batches that committed in that minute. A backlog that grows shows up here
-- as a p95 that rises minute by minute.
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT date_trunc('minute', f.file_landed_at) AS landed_minute,
       count(*) AS files, sum(f.rows_read) AS rows,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY f.latency_s)::numeric, 2) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY f.latency_s)::numeric, 2) AS p95_s,
       round(max(f.latency_s), 2) AS max_s
FROM step_files f
GROUP BY 1 ORDER BY 1;

\if :{?restart_at}
-- Q7. Catch-up: the first batch committed after the restart.
SELECT batch_id, files, rows_read, batch_started_at, committed_at,
       round(extract(epoch FROM committed_at - batch_started_at)::numeric, 2) AS duration_s,
       round(extract(epoch FROM committed_at - oldest_file_landed_at)::numeric, 2) AS oldest_file_waited_s,
       round(extract(epoch FROM committed_at - :'restart_at'::timestamptz)::numeric, 2) AS restart_to_commit_s
FROM pipeline_metrics
WHERE committed_at > :'restart_at'::timestamptz
ORDER BY committed_at LIMIT 1
\gset q7_
\echo catchup_batch :q7_batch_id files :q7_files rows :q7_rows_read duration_s :q7_duration_s oldest_file_waited_s :q7_oldest_file_waited_s restart_to_commit_s :q7_restart_to_commit_s
\echo KV catchup_batch :q7_batch_id
\echo KV catchup_files :q7_files
\echo KV catchup_rows :q7_rows_read
\echo KV catchup_duration_s :q7_duration_s
\echo KV catchup_started_at :q7_batch_started_at
\echo KV catchup_committed_at :q7_committed_at
\echo KV catchup_restart_to_commit_s :q7_restart_to_commit_s

-- Q8. Recovery: minute-long windows of landing time, starting at the
-- restart and moving 5 s at a time; the first window whose files have p95
-- under 10 s. Its end is the first moment a full minute of fresh files
-- exists.
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at),
w AS (
    SELECT ws AS window_start, ws + interval '60 seconds' AS window_end
    FROM generate_series(:'restart_at'::timestamptz,
                         (:'t_end'::timestamptz + interval '1 second') - interval '60 seconds',
                         interval '5 seconds') AS ws
), s AS (
    SELECT w.window_start, w.window_end, count(f.*) AS files,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY f.latency_s) AS p95_s
    FROM w JOIN step_files f
      ON f.file_landed_at >= w.window_start AND f.file_landed_at < w.window_end
    GROUP BY w.window_start, w.window_end
)
SELECT window_start, window_end, files, round(p95_s::numeric, 2) AS p95_s,
       round(extract(epoch FROM window_start - :'restart_at'::timestamptz)::numeric, 1) AS start_after_restart_s,
       round(extract(epoch FROM window_end - :'restart_at'::timestamptz)::numeric, 1) AS end_after_restart_s
FROM s WHERE p95_s < 10
ORDER BY window_start LIMIT 1
\gset q8_
\echo recovered_window :q8_window_start to :q8_window_end files :q8_files p95_s :q8_p95_s start_after_restart_s :q8_start_after_restart_s end_after_restart_s :q8_end_after_restart_s
\echo KV recovered_window_start_after_restart_s :q8_start_after_restart_s
\echo KV recovered_window_end_after_restart_s :q8_end_after_restart_s
\echo KV recovered_window_p95_s :q8_p95_s

-- Q9. The last minute of the step (after the catch-up).
WITH step_files AS (
    SELECT source_file, file_landed_at, min(committed_at) AS committed_at,
           extract(epoch FROM min(committed_at) - file_landed_at)::numeric AS latency_s,
           (array_agg(rows_read ORDER BY committed_at))[1] AS rows_read,
           count(*) AS commits
    FROM file_latency
    WHERE file_landed_at >= :'t_start'::timestamptz
      AND file_landed_at <= (:'t_end'::timestamptz + interval '1 second')
    GROUP BY source_file, file_landed_at)
SELECT count(*) AS files,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric, 2) AS p95_s,
       round(max(latency_s), 2) AS max_s
FROM step_files
WHERE file_landed_at >= (:'t_end'::timestamptz + interval '1 second') - interval '60 seconds'
\gset q9_
\echo final_minute files :q9_files p95_s :q9_p95_s max_s :q9_max_s
\echo KV final_minute_p95_s :q9_p95_s
\endif

ROLLBACK;
