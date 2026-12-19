-- quarantine: rows rejected for impossible or missing values.
--
-- Each rejected row is kept with its raw line, the reason and the source
-- file. Rows are never dropped silently.
-- An event_id is "used up" the first time it is seen in either table: a row
-- is not quarantined if its event_id is already in raw_events, and the
-- loader skips raw_events rows whose event_id is already here.
-- The unique indexes on event_id and on md5(raw_line) stop a re-uploaded
-- file from quarantining the same row twice, with or without an event_id.
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id   bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        text        CHECK (event_id <> ''),
    reason          text        NOT NULL CHECK (reason IN (
                        'short_row',
                        'missing_event_id',
                        'invalid_event_time',
                        'unknown_event_type',
                        'non_positive_quantity',
                        'invalid_price',
                        'unknown_currency'
                    )),
    raw_line        text        NOT NULL,
    source_file     text        NOT NULL,
    file_landed_at  timestamptz NOT NULL,
    quarantined_at  timestamptz NOT NULL DEFAULT now(),
    loaded_batch_id bigint      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS quarantine_event_id_uq
    ON quarantine (event_id) WHERE event_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS quarantine_raw_line_uq
    ON quarantine (md5(raw_line));

CREATE INDEX IF NOT EXISTS quarantine_source_file_idx
    ON quarantine (source_file);