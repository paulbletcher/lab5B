-- Live scoreboard: per-minute counts (UTC, by event_time) for each category
-- and event type.
--
-- The primary key allows one row per cell. Counts are no longer added: each
-- batch finds the minutes its newly inserted rows fall in, recounts those
-- minutes from raw_events (on-time events only) and OVERWRITES those cells.
-- So a re-uploaded or re-run batch, which inserts nothing, touches nothing,
-- and running the recount twice gives the same answer (ADR-002, decision
-- 4.1). Events more than 30 minutes late (file_landed_at - event_time) are
-- not counted (ADR-003, decision 4.2).
-- The view scoreboard_by_minute, which shows views, cart adds and purchases
-- side by side per minute and category, is defined in
-- sql/035_scoreboard_value.sql, after the value_ghs column it also shows.
-- Keeping it in one file keeps every SQL file safe to re-run: init_db.ps1
-- re-applies all of them, and a view can gain columns but never lose them.

-- scoreboard: event counts per one-minute window, category and event type.
-- One row per (window_start, category, event_type); category must exist in
-- categories, and only view / add_to_cart / purchase events are counted.
-- updated_at records when the cell was last recounted.
CREATE TABLE IF NOT EXISTS scoreboard (
    window_start timestamptz NOT NULL,
    category     text        NOT NULL REFERENCES categories (category),
    event_type   text        NOT NULL
        CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    event_count  bigint      NOT NULL CHECK (event_count >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, category, event_type)
);
