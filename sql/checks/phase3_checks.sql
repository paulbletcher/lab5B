-- phase3_checks.sql: what a run of the raw-events stream loaded, and whether
-- every row is accounted for. Read-only: it changes nothing.
--
-- Run it against the database (Git Bash, from the repo root):
--   MSYS_NO_PATHCONV=1 docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -X -f -' < sql/checks/phase3_checks.sql
-- It is in sql/checks/, not sql/, so init_db.ps1 never runs it.

\echo '== 1. Batches: every row read is inserted, a duplicate or quarantined'
SELECT stream_name,
       count(*)              AS batch_attempts,
       sum(files)            AS files,
       sum(rows_read)        AS rows_read,
       sum(rows_inserted)    AS inserted,
       sum(rows_duplicate)   AS duplicate,
       sum(rows_quarantined) AS quarantined,
       sum(rows_read) = sum(rows_inserted) + sum(rows_duplicate) + sum(rows_quarantined) AS adds_up
FROM pipeline_metrics
GROUP BY stream_name
ORDER BY stream_name;

\echo '== 2. The tables hold exactly what the metrics say was written'
SELECT (SELECT count(*) FROM raw_events)                       AS raw_events_rows,
       (SELECT coalesce(sum(rows_inserted), 0) FROM pipeline_metrics)    AS metrics_inserted,
       (SELECT count(*) FROM quarantine)                       AS quarantine_rows,
       (SELECT coalesce(sum(rows_quarantined), 0) FROM pipeline_metrics) AS metrics_quarantined;

\echo '== 3. No event ID in both tables (an ID is used up once, decision 2.4)'
SELECT count(*) AS ids_in_both_tables
FROM raw_events r JOIN quarantine q USING (event_id);

\echo '== 4. Each file processed once, and its per-file counts add up'
SELECT count(*)                         AS file_rows,
       count(DISTINCT source_file)      AS distinct_files,
       count(*) FILTER (WHERE rows_read <> rows_inserted + rows_duplicate + rows_quarantined)
                                        AS files_not_adding_up
FROM pipeline_file_metrics;

\echo '== 5. Quarantine by reason'
SELECT reason, count(*) AS rows
FROM quarantine
GROUP BY reason
ORDER BY rows DESC, reason;

\echo '== 6. Loaded events by type, and where their category came from'
SELECT event_type, count(*) AS events FROM raw_events GROUP BY event_type ORDER BY event_type;
SELECT category_source, category, count(*) AS events
FROM raw_events
GROUP BY category_source, category
ORDER BY category_source, category;

\echo '== 7. Landed-to-queryable per file, seconds (the 30-second bar)'
SELECT stream_name,
       count(*) AS files,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 1) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s)::numeric, 1) AS p95_s,
       round(max(landed_to_queryable_s)::numeric, 1) AS max_s
FROM file_latency
GROUP BY stream_name
ORDER BY stream_name;

\echo '== 8. Per file: rows read (compare with the file''s own line count) and what happened to them'
SELECT regexp_replace(source_file, '^.*/', '') AS file,
       rows_read, rows_inserted AS inserted, rows_duplicate AS duplicate,
       rows_quarantined AS quarantined
FROM pipeline_file_metrics
ORDER BY file;
