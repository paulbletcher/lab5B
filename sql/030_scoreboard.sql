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
-- The view scoreboard_by_minute shows views, cart adds and purchases side by
-- side per minute and category.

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

-- scoreboard_by_minute: the scoreboard pivoted to one row per minute and
-- category, with views, cart adds and purchases side by side (0 where a
-- type has no row) and the latest updated_at among that minute's rows.
CREATE OR REPLACE VIEW scoreboard_by_minute AS
SELECT window_start,
       window_start + interval '1 minute' AS window_end,
       category,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'view'),        0) AS views,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'add_to_cart'), 0) AS cart_adds,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'purchase'),    0) AS purchases,
       MAX(updated_at) AS updated_at
FROM scoreboard
GROUP BY window_start, category;