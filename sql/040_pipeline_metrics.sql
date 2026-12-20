-- Pipeline metrics: what each batch did, written in the same transaction as
-- the data.
--
-- One row per batch attempt, not per batch_id: a batch that is re-run, or a
-- checkpoint that is changed, can repeat a batch_id.
-- Rows read must equal inserted + duplicate + quarantined, so no row can
-- disappear silently.
-- Per-file rows give each file's latency and catch half-read files.
-- The file_latency view feeds the 30-second latency report and alert.

-- pipeline_metrics: one row per batch attempt of a stream, recording when
-- it ran, how many files and rows it read, and what happened to each row.
-- Every row read is either inserted, a duplicate or quarantined, so the three
-- counts must add up to rows_read. The landed_at columns give the age range
-- of the batch's input files (null when not known).
--
-- rows_too_late is NOT a fourth bucket. Too-late rows are inserted into
-- raw_events (so read = inserted + duplicate + quarantined still holds);
-- they are the part of rows_inserted left off the scoreboard because their
-- file landed more than 30 minutes after their event_time (decision 4.2).
-- Hence rows_too_late <= rows_inserted.
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream_name           text        NOT NULL,
    batch_id              bigint      NOT NULL,
    batch_started_at      timestamptz NOT NULL,
    committed_at          timestamptz NOT NULL,
    files                 integer     NOT NULL CHECK (files >= 0),
    rows_read             integer     NOT NULL CHECK (rows_read >= 0),
    rows_inserted         integer     NOT NULL CHECK (rows_inserted >= 0),
    rows_duplicate        integer     NOT NULL CHECK (rows_duplicate >= 0),
    rows_quarantined      integer     NOT NULL CHECK (rows_quarantined >= 0),
    rows_too_late         integer     NOT NULL DEFAULT 0 CHECK (rows_too_late >= 0),
    oldest_file_landed_at timestamptz,
    newest_file_landed_at timestamptz,
    CHECK (rows_read = rows_inserted + rows_duplicate + rows_quarantined),
    CHECK (rows_too_late <= rows_inserted),
    CHECK (committed_at >= batch_started_at)
);

-- Indexes for looking up metrics by commit time and by stream and batch.
CREATE INDEX IF NOT EXISTS pipeline_metrics_committed_at_idx ON pipeline_metrics (committed_at);
CREATE INDEX IF NOT EXISTS pipeline_metrics_batch_idx        ON pipeline_metrics (stream_name, batch_id);

-- pipeline_file_metrics: the per-file breakdown of a batch in
-- pipeline_metrics, one row per source file in that batch, with when the file
-- landed and the same inserted / duplicate / quarantined split of its rows.
-- Rows are deleted along with their batch's pipeline_metrics row.
-- rows_too_late is the part of rows_inserted left off the scoreboard, as in
-- pipeline_metrics (decision 4.2).
CREATE TABLE IF NOT EXISTS pipeline_file_metrics (
    metric_id        bigint      NOT NULL REFERENCES pipeline_metrics (metric_id) ON DELETE CASCADE,
    source_file      text        NOT NULL,
    file_landed_at   timestamptz NOT NULL,
    rows_read        integer     NOT NULL CHECK (rows_read >= 0),
    rows_inserted    integer     NOT NULL CHECK (rows_inserted >= 0),
    rows_duplicate   integer     NOT NULL CHECK (rows_duplicate >= 0),
    rows_quarantined integer     NOT NULL CHECK (rows_quarantined >= 0),
    rows_too_late    integer     NOT NULL DEFAULT 0 CHECK (rows_too_late >= 0),
    PRIMARY KEY (metric_id, source_file),
    CHECK (rows_read = rows_inserted + rows_duplicate + rows_quarantined),
    CHECK (rows_too_late <= rows_inserted)
);

-- Index for looking up a file's metrics by its name.
CREATE INDEX IF NOT EXISTS pipeline_file_metrics_source_file_idx ON pipeline_file_metrics (source_file);

-- file_latency: for each processed file, how long it took from landing to
-- being queryable, in seconds: the time from file_landed_at until its
-- batch's committed_at. rows_too_late is the last column because CREATE OR
-- REPLACE VIEW can only add columns at the end of an existing view.
CREATE OR REPLACE VIEW file_latency AS
SELECT f.source_file,
       f.file_landed_at,
       m.committed_at,
       EXTRACT(EPOCH FROM (m.committed_at - f.file_landed_at)) AS landed_to_queryable_s,
       m.stream_name,
       m.batch_id,
       f.rows_read,
       f.rows_too_late
FROM pipeline_file_metrics f
JOIN pipeline_metrics m USING (metric_id);