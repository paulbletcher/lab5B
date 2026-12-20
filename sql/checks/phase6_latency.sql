-- Phase 6: landed-to-queryable latency of the 20-minute measurement run,
-- per file (file_latency view) and per batch (pipeline_metrics), split into
-- steady state, outage-affected (the forced breach) and after restart.
--
-- Read-only: one READ ONLY snapshot, rolled back at the end. Run from the
-- repo root (Git Bash), output saved as evidence:
--
--   MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c 'psql -X -a -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB 2>&1' < sql/checks/phase6_latency.sql > evidence/phase6/latency_queries.txt
--
-- The one input: when the graceful stop (the forced breach) happened, from
-- the job's log (evidence/phase6/job_log.txt):
--   2026-12-20T20:08:16Z INFO kloudkart.stream: stop requested: stopping the stream
-- Every other boundary is derived from the tables below.
--
-- Scenarios, per file:
--   1 steady state     committed before the stop (the first run's batches)
--   2 outage-affected  committed after the stop, landed before the restart's
--                      first commit: files that waited through the outage,
--                      including those that landed just before the stop and
--                      were not committed yet
--   3 after restart    landed at or after the restart's first commit
--   4 overall          all files
-- Per batch, the same split by committed_at: before the stop = steady state.

\set stop_at '2026-12-20 20:08:16+00'

BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET TIME ZONE 'UTC';

-- Q1. Boundaries of the run.
SELECT :'stop_at'::timestamptz                                                    AS stop_requested_at,
       (SELECT min(file_landed_at) FROM file_latency)                             AS first_file_landed_at,
       (SELECT max(committed_at) FROM pipeline_metrics
         WHERE committed_at < :'stop_at')                                         AS last_commit_before_stop,
       (SELECT min(file_landed_at) FROM file_latency
         WHERE committed_at > :'stop_at')                                         AS first_file_left_waiting_landed_at,
       (SELECT min(committed_at) FROM pipeline_metrics
         WHERE committed_at > :'stop_at')                                         AS restart_first_commit,
       (SELECT max(committed_at) FROM pipeline_metrics)                           AS last_commit;

-- Q2. Per-file latency (landed -> committed, file_latency) by scenario.
WITH b AS (
    SELECT :'stop_at'::timestamptz AS stop_at,
           (SELECT min(committed_at) FROM pipeline_metrics WHERE committed_at > :'stop_at') AS restart_commit
), f AS (
    SELECT l.landed_to_queryable_s::float8 AS s,
           CASE WHEN l.committed_at < b.stop_at       THEN '1 steady state'
                WHEN l.file_landed_at < b.restart_commit THEN '2 outage-affected'
                ELSE '3 after restart' END AS scenario
    FROM file_latency l CROSS JOIN b
)
SELECT coalesce(scenario, '4 overall')                                            AS scenario,
       count(*)                                                                   AS files,
       round(min(s)::numeric, 2)                                                  AS min_s,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY s)::numeric, 2)        AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY s)::numeric, 2)        AS p95_s,
       round(max(s)::numeric, 2)                                                  AS max_s,
       count(*) FILTER (WHERE s >= 30)                                            AS files_30s_or_more
FROM f
GROUP BY GROUPING SETS ((scenario), ())
ORDER BY 1;

-- Q3. The outage-affected files: landed before the stop (waiting when the job
-- stopped) or during the outage, and the batch that committed them.
WITH b AS (
    SELECT :'stop_at'::timestamptz AS stop_at,
           (SELECT min(committed_at) FROM pipeline_metrics WHERE committed_at > :'stop_at') AS restart_commit
)
SELECT CASE WHEN l.file_landed_at < b.stop_at THEN 'landed before the stop, not yet committed'
            ELSE 'landed during the outage' END                                   AS landed,
       count(*)                                                                   AS files,
       min(l.file_landed_at)                                                      AS first_landed,
       max(l.file_landed_at)                                                      AS last_landed,
       string_agg(DISTINCT l.batch_id::text, ', ')                                AS committed_in_batch,
       round(max(l.landed_to_queryable_s)::numeric, 2)                            AS max_s
FROM file_latency l CROSS JOIN b
WHERE l.committed_at > b.stop_at AND l.file_landed_at < b.restart_commit
GROUP BY 1
ORDER BY 1;

-- Q4. Per batch, steady state: time waiting for the batch (batch_started_at
-- - oldest_file_landed_at), time in the batch (committed_at -
-- batch_started_at), and their sum (the batch's oldest file, landed ->
-- committed). Batches with files only.
WITH m AS (
    SELECT EXTRACT(EPOCH FROM (batch_started_at - oldest_file_landed_at))::float8 AS wait_s,
           EXTRACT(EPOCH FROM (committed_at - batch_started_at))::float8         AS in_batch_s,
           EXTRACT(EPOCH FROM (committed_at - oldest_file_landed_at))::float8    AS oldest_total_s
    FROM pipeline_metrics
    WHERE committed_at < :'stop_at' AND files > 0
)
SELECT 'waiting for the batch' AS part, count(*) AS batches,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY wait_s)::numeric, 2) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait_s)::numeric, 2) AS p95_s,
       round(max(wait_s)::numeric, 2) AS max_s
FROM m
UNION ALL
SELECT 'in the batch', count(*),
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY in_batch_s)::numeric, 2),
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY in_batch_s)::numeric, 2),
       round(max(in_batch_s)::numeric, 2)
FROM m
UNION ALL
SELECT 'oldest file, landed to committed', count(*),
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY oldest_total_s)::numeric, 2),
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY oldest_total_s)::numeric, 2),
       round(max(oldest_total_s)::numeric, 2)
FROM m;

-- Q4b. The steady-state batches with the longest oldest-file latency, with
-- their split (is the worst the cold first batch?).
SELECT batch_id, files,
       round(EXTRACT(EPOCH FROM (batch_started_at - oldest_file_landed_at))::numeric, 2) AS wait_s,
       round(EXTRACT(EPOCH FROM (committed_at - batch_started_at))::numeric, 2)         AS in_batch_s,
       round(EXTRACT(EPOCH FROM (committed_at - oldest_file_landed_at))::numeric, 2)    AS oldest_total_s
FROM pipeline_metrics
WHERE committed_at < :'stop_at' AND files > 0
ORDER BY committed_at - oldest_file_landed_at DESC
LIMIT 3;

-- Q5. The same per-batch split for the batches after the stop (the restart's
-- catch-up batch is the first of them), for comparison.
SELECT batch_id, files, rows_read,
       round(EXTRACT(EPOCH FROM (batch_started_at - oldest_file_landed_at))::numeric, 2) AS wait_s,
       round(EXTRACT(EPOCH FROM (committed_at - batch_started_at))::numeric, 2)         AS in_batch_s,
       committed_at
FROM pipeline_metrics
WHERE committed_at > :'stop_at'
ORDER BY committed_at
LIMIT 3;

-- Q6. Totals: files, batches and rows, per part of the run and overall.
SELECT coalesce(part, '3 overall')          AS part,
       count(*)                              AS batches,
       sum(files)                            AS files,
       sum(rows_read)                        AS rows_read,
       sum(rows_inserted)                    AS rows_inserted,
       sum(rows_duplicate)                   AS rows_duplicate,
       sum(rows_quarantined)                 AS rows_quarantined,
       sum(rows_too_late)                    AS rows_too_late
FROM (SELECT *, CASE WHEN committed_at < :'stop_at' THEN '1 before the stop'
                     ELSE '2 after the restart' END AS part
      FROM pipeline_metrics) m
GROUP BY GROUPING SETS ((part), ())
ORDER BY 1;

-- Q7. Batch counts: with files, and empty (if any are recorded), per stream.
SELECT stream_name, count(*) AS batches, count(*) FILTER (WHERE files = 0) AS empty_batches,
       min(batch_id) AS first_batch_id, max(batch_id) AS last_batch_id
FROM pipeline_metrics
GROUP BY stream_name;

ROLLBACK;
