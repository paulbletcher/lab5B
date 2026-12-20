-- Scoreboard value: what the counted events were worth, per minute, category
-- and event type.
--
-- Nana asked for money next to the counts: revenue per minute from purchases,
-- and the value going into carts from add-to-cart events (the signal missed
-- in last month's sale). Each cell's value_ghs is the sum of
-- quantity * unit_price_ghs over exactly the events the cell counts: the same
-- minute, category and event type, on-time events only (the same 30-minute
-- rule as event_count). The live recount and the rebuild write it in the same
-- statement as the count, overwriting, never adding (ADR-002), so it is
-- duplicate-safe in the same way.
--
-- Re-runnable: on a database that already has the column, nothing changes.
-- Cells that existed before this file get 0 until the scoreboard is rebuilt
-- (jobs/tools/rebuild_scoreboard.py).
-- This file also holds the only definition of the view scoreboard_by_minute
-- (it used to be in sql/030_scoreboard.sql). init_db.ps1 re-applies every
-- SQL file, and a view can gain columns but never lose them, so a second,
-- shorter definition in 030 would fail every re-run after this one.

-- Plain numeric, with no precision limit: exact money, like
-- raw_events.unit_price_ghs, and no valid event can overflow it (cleaning
-- accepts prices up to 10 billion cedis and quantities up to 2,147,483,647,
-- so a fixed precision could make a single event fail its batch).
ALTER TABLE scoreboard
    ADD COLUMN IF NOT EXISTS value_ghs numeric NOT NULL DEFAULT 0
        CHECK (value_ghs >= 0);

-- scoreboard_by_minute: the scoreboard pivoted to one row per minute and
-- category, with views, cart adds and purchases side by side (0 where a
-- type has no row), the latest updated_at among that minute's rows, then
-- the purchase value (revenue) and the add-to-cart value (0 where the minute
-- has no cell of that type). The first seven columns are the view's original
-- ones, in their original order; the two value columns come last because
-- PostgreSQL can only add columns to an existing view at the end.
CREATE OR REPLACE VIEW scoreboard_by_minute AS
SELECT window_start,
       window_start + interval '1 minute' AS window_end,
       category,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'view'),        0) AS views,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'add_to_cart'), 0) AS cart_adds,
       COALESCE(SUM(event_count) FILTER (WHERE event_type = 'purchase'),    0) AS purchases,
       MAX(updated_at) AS updated_at,
       COALESCE(SUM(value_ghs) FILTER (WHERE event_type = 'purchase'),      0) AS revenue_ghs,
       COALESCE(SUM(value_ghs) FILTER (WHERE event_type = 'add_to_cart'),   0) AS cart_value_ghs
FROM scoreboard
GROUP BY window_start, category;
