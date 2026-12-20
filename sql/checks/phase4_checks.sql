-- phase4_checks.sql: whether the scoreboard is right. It proves that every
-- scoreboard cell equals a fresh recount of the on-time events in raw_events
-- (decision 4.1, ADR-002), that every loaded event is either on the
-- scoreboard or counted as too late (decision 4.2, ADR-003), and, run before
-- and after a replay, that the replay touched no cell at all.
-- Read-only: apart from SET TIME ZONE for this session, it only SELECTs.
--
-- Run it against the database (Git Bash, from the repo root):
--   MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -X -f -' < sql/checks/phase4_checks.sql
-- It is in sql/checks/, not sql/, so init_db.ps1 never runs it.
--
-- The late rule appears below as interval '30 minutes': it must stay equal to
-- LATE_THRESHOLD in jobs/common/config.py (decision 4.2).

-- The job cuts scoreboard minutes in UTC, so date_trunc('minute', ...) here
-- must work in UTC too, or a session in another time zone with a part-hour
-- offset would cut different minutes.
SET TIME ZONE 'UTC';

\echo '== 1. Scoreboard fingerprint (run before and after a replay)'
-- An identical fingerprint, updated_at included, proves the replay touched no
-- cell at all: not even a recount that wrote back the same number.
SELECT count(*)         AS cells,
       sum(event_count) AS events_counted,
       max(updated_at)  AS last_recount,
       md5(string_agg(window_start || '|' || category || '|' || event_type || '|'
                      || event_count || '|' || updated_at,
                      ',' ORDER BY window_start, category, event_type)) AS fingerprint
FROM scoreboard;

\echo '== 2. Scoreboard = fresh recount of on-time raw_events (both numbers must be 0)'
-- The same rule as the job's RECOUNT_MINUTES, over every minute at once. A
-- cell the job never recounted, or one it added to instead of overwriting,
-- shows up here.
WITH recount AS (
    SELECT date_trunc('minute', event_time) AS window_start, category, event_type,
           count(*) AS event_count
    FROM raw_events
    WHERE file_landed_at - event_time <= interval '30 minutes'   -- LATE_THRESHOLD
    GROUP BY 1, 2, 3
), compared AS (
    SELECT coalesce(s.window_start, r.window_start) AS window_start,
           coalesce(s.category, r.category)         AS category,
           coalesce(s.event_type, r.event_type)     AS event_type,
           s.event_count AS scoreboard_count,
           r.event_count AS recount_count
    FROM scoreboard s
    FULL OUTER JOIN recount r
      ON r.window_start = s.window_start
     AND r.category     = s.category
     AND r.event_type   = s.event_type
)
SELECT count(*) FILTER (WHERE scoreboard_count IS NOT NULL
                          AND scoreboard_count IS DISTINCT FROM recount_count)
           AS scoreboard_cells_wrong_or_extra,
       count(*) FILTER (WHERE scoreboard_count IS NULL)
           AS recount_cells_missing_from_scoreboard
FROM compared;

-- The differing rows themselves (should print none).
WITH recount AS (
    SELECT date_trunc('minute', event_time) AS window_start, category, event_type,
           count(*) AS event_count
    FROM raw_events
    WHERE file_landed_at - event_time <= interval '30 minutes'   -- LATE_THRESHOLD
    GROUP BY 1, 2, 3
)
SELECT coalesce(s.window_start, r.window_start) AS window_start,
       coalesce(s.category, r.category)         AS category,
       coalesce(s.event_type, r.event_type)     AS event_type,
       s.event_count AS scoreboard_count,
       r.event_count AS recount_count
FROM scoreboard s
FULL OUTER JOIN recount r
  ON r.window_start = s.window_start
 AND r.category     = s.category
 AND r.event_type   = s.event_type
WHERE s.event_count IS DISTINCT FROM r.event_count
ORDER BY 1, 2, 3
LIMIT 20;

\echo '== 3. Every loaded event is on the scoreboard or counted as too late'
-- Too-late events are stored but left off the scoreboard, so raw_events must
-- equal what the scoreboard counts plus the too-late ones, and the too-late
-- count found by the rule must equal what both metrics tables recorded.
WITH n AS (
    SELECT (SELECT count(*) FROM raw_events) AS raw_events_rows,
           (SELECT coalesce(sum(event_count), 0) FROM scoreboard) AS scoreboard_sum,
           (SELECT count(*) FROM raw_events
            WHERE file_landed_at - event_time > interval '30 minutes')   -- LATE_THRESHOLD
               AS too_late_in_raw_events,
           (SELECT coalesce(sum(rows_too_late), 0) FROM pipeline_metrics)
               AS too_late_batch_metrics,
           (SELECT coalesce(sum(rows_too_late), 0) FROM pipeline_file_metrics)
               AS too_late_file_metrics
)
SELECT raw_events_rows, scoreboard_sum, too_late_in_raw_events,
       too_late_batch_metrics, too_late_file_metrics,
       raw_events_rows = scoreboard_sum + too_late_in_raw_events AS raw_eq_scoreboard_plus_too_late,
       too_late_in_raw_events = too_late_batch_metrics
           AND too_late_in_raw_events = too_late_file_metrics AS too_late_matches_metrics
FROM n;

\echo '== 4. The too-late events, by type'
-- Phase 1 found the late events at over 1 hour (up to 30 hours), none
-- between 30 and 60 minutes, so the 30-minute line cuts only them.
SELECT event_type,
       count(*)                            AS too_late,
       min(file_landed_at - event_time)    AS min_lateness,
       max(file_landed_at - event_time)    AS max_lateness
FROM raw_events
WHERE file_landed_at - event_time > interval '30 minutes'   -- LATE_THRESHOLD
GROUP BY event_type
ORDER BY event_type;

\echo '== 5. Lateness of the loaded events (bands as in finding 7)'
-- Exactly 30 minutes is on time, so it falls in the 2-30 min band.
WITH banded AS (
    SELECT CASE
             WHEN lateness < interval '0'          THEN 0
             WHEN lateness < interval '30 seconds' THEN 1
             WHEN lateness < interval '2 minutes'  THEN 2
             WHEN lateness <= interval '30 minutes' THEN 3
             WHEN lateness <= interval '1 hour'    THEN 4
             ELSE 5
           END AS band_no
    FROM (SELECT file_landed_at - event_time AS lateness FROM raw_events) l
)
SELECT band_no,
       (ARRAY['event after landing', '0-30 s', '30 s - 2 min', '2-30 min',
              '30-60 min', 'over 1 hour'])[band_no + 1] AS lateness,
       count(*) AS events,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct_of_raw_events
FROM banded
GROUP BY band_no
ORDER BY band_no;

\echo '== 6. The analyst''s view: the 10 most recent minutes of scoreboard_by_minute'
SELECT *
FROM scoreboard_by_minute
WHERE window_start IN (SELECT DISTINCT window_start FROM scoreboard
                       ORDER BY window_start DESC LIMIT 10)
ORDER BY window_start DESC, category;

\echo '== 7. Batches that recounted nothing (rows_inserted = rows_too_late)'
-- A batch whose inserted rows were all too late (or that inserted none)
-- touched no scoreboard minute. The replay's batches belong here: they read
-- rows but insert none.
SELECT count(*)                            AS batches_recounting_nothing,
       count(*) FILTER (WHERE rows_read > 0) AS of_which_read_rows
FROM pipeline_metrics
WHERE rows_inserted = rows_too_late;
