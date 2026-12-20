-- Drill day: what the tables say about an incident window. For postmortem.md.
--
-- Read-only: one READ ONLY snapshot, rolled back at the end. Safe while the
-- job runs. Two inputs, as psql variables, UTC:
--   win_start  a little before the failure (for example the last good batch)
--   win_end    a little after recovery (for example the reconcile PASS)
-- Run from the repo root in Windows PowerShell, saving the output:
--
--   Get-Content -Raw sql\checks\drill_window.sql | docker compose exec -T db sh -c 'psql -X -a -v ON_ERROR_STOP=1 -v win_start=2027-01-05T09:30:00Z -v win_end=2027-01-05T09:45:00Z -U $POSTGRES_USER -d $POSTGRES_DB 2>&1' | Out-File -Encoding ascii evidence\phase8\drill<N>\drill_window.txt
--
-- (Git Bash: MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c '...' < sql/checks/drill_window.sql > ...)
--
-- Q1 batches committed in the window, Q2 gaps between commits (the freshness
-- gap), Q3 files that landed in the window and how long they waited, Q4 the
-- most files waiting at once, Q5 files read by more than one batch (redone
-- or re-read), Q6 scoreboard minutes in the window and when they were last
-- updated.

BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET TIME ZONE 'UTC';

SELECT :'win_start'::timestamptz AS win_start, :'win_end'::timestamptz AS win_end,
       :'win_end'::timestamptz - :'win_start'::timestamptz AS length;

-- Q1. Every batch committed in the window, with how long its oldest file waited.
SELECT stream_name, batch_id, batch_started_at, committed_at, files, rows_read,
       rows_inserted, rows_duplicate, rows_quarantined, rows_too_late,
       oldest_file_landed_at,
       round(EXTRACT(epoch FROM committed_at - oldest_file_landed_at)::numeric, 1)
           AS oldest_file_waited_s
FROM pipeline_metrics
WHERE committed_at >= :'win_start'::timestamptz AND committed_at < :'win_end'::timestamptz
ORDER BY committed_at;

-- Q2. Gaps between consecutive commits in the window, largest first (the
-- time nothing new became queryable). The first row's previous commit may be
-- before the window.
WITH c AS (
    SELECT stream_name, batch_id, committed_at,
           lag(committed_at) OVER (ORDER BY committed_at) AS previous_commit
    FROM pipeline_metrics
    WHERE committed_at < :'win_end'::timestamptz
)
SELECT stream_name, batch_id, previous_commit, committed_at,
       round(EXTRACT(epoch FROM committed_at - previous_commit)::numeric, 1) AS gap_s
FROM c
WHERE committed_at >= :'win_start'::timestamptz
ORDER BY gap_s DESC NULLS LAST
LIMIT 5;

-- Q3. Files that landed in the window: how many, and landed-to-queryable.
SELECT count(*) AS files, sum(rows_read) AS rows_read,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 2) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 2) AS p95_s,
       round(max(landed_to_queryable_s), 2) AS max_s,
       count(*) FILTER (WHERE landed_to_queryable_s > 30) AS files_over_30s
FROM file_latency
WHERE file_landed_at >= :'win_start'::timestamptz AND file_landed_at < :'win_end'::timestamptz;

-- The 10 files that waited longest (first commit of each file).
SELECT source_file, file_landed_at, min(committed_at) AS first_committed_at,
       round(min(landed_to_queryable_s), 1) AS waited_s
FROM file_latency
WHERE file_landed_at >= :'win_start'::timestamptz AND file_landed_at < :'win_end'::timestamptz
GROUP BY source_file, file_landed_at
ORDER BY waited_s DESC
LIMIT 10;

-- Q4. The most files waiting at once: just before each commit in the window,
-- the files that had landed and were not committed yet. Only files that were
-- committed in the end are known to the tables.
WITH first_commit AS (
    SELECT source_file, min(file_landed_at) AS landed_at, min(committed_at) AS committed_at
    FROM file_latency GROUP BY source_file
), moments AS (
    SELECT DISTINCT committed_at AS t FROM pipeline_metrics
    WHERE committed_at >= :'win_start'::timestamptz AND committed_at < :'win_end'::timestamptz
)
SELECT m.t AS just_before_commit_at,
       count(f.source_file) AS files_waiting,
       round(max(EXTRACT(epoch FROM m.t - f.landed_at))::numeric, 1) AS oldest_waiting_s
FROM moments m
LEFT JOIN first_commit f ON f.landed_at <= m.t AND f.committed_at >= m.t
GROUP BY m.t
ORDER BY files_waiting DESC, m.t
LIMIT 5;

-- Q5. Files committed by more than one batch, with a commit in the window
-- (a batch redone after a failure after the COMMIT, or a new stream re-reading).
SELECT f.source_file, count(*) AS attempts,
       string_agg(m.stream_name || ' batch ' || m.batch_id || ': ' || f.rows_inserted
                  || ' ins / ' || f.rows_duplicate || ' dup', '; ' ORDER BY m.committed_at) AS each
FROM pipeline_file_metrics f JOIN pipeline_metrics m USING (metric_id)
GROUP BY f.source_file
HAVING count(*) > 1
   AND bool_or(m.committed_at >= :'win_start'::timestamptz AND m.committed_at < :'win_end'::timestamptz)
ORDER BY min(m.committed_at)
LIMIT 50;

-- Q6. Scoreboard minutes in the window (all categories together) and when
-- each was last updated: a minute updated long after it ended was filled in
-- by the catch-up after the outage.
SELECT window_start, sum(views) AS views, sum(cart_adds) AS cart_adds,
       sum(purchases) AS purchases, sum(revenue_ghs) AS revenue_ghs,
       sum(cart_value_ghs) AS cart_value_ghs, max(updated_at) AS last_updated_at,
       round(EXTRACT(epoch FROM max(updated_at) - (window_start + interval '1 minute'))::numeric, 1)
           AS updated_s_after_minute_end
FROM scoreboard_by_minute
WHERE window_start >= :'win_start'::timestamptz - interval '1 minute'
  AND window_start < :'win_end'::timestamptz
GROUP BY window_start
ORDER BY window_start;

ROLLBACK;
