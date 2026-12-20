-- Phase 8 Step 8: per-minute scoreboard (all categories), read-only.
-- Complete minutes of the live feed: from 22:15 (the first whole minute after
-- the generator started at 22:14:27Z) to 22:23 (the last minute ending more
-- than 1 minute before the query, as the cart alert's settle rule).
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET TIME ZONE 'UTC';
-- Q1. Every scoreboard minute so far, including the sparse minutes before
-- the feed started (filled only by events the generator back-dated).
SELECT window_start, sum(views) AS views, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases,
       round(sum(cart_value_ghs), 2) AS cart_value_ghs, round(sum(revenue_ghs), 2) AS revenue_ghs,
       round(sum(revenue_ghs) / NULLIF(sum(cart_value_ghs), 0), 4) AS ratio
FROM scoreboard_by_minute GROUP BY window_start ORDER BY window_start;
-- Q2. The complete live minutes 22:15-22:23: ratio min / median / max, and
-- revenue per minute and per hour.
WITH m AS (
  SELECT window_start, sum(revenue_ghs) AS rev, sum(cart_value_ghs) AS cart
  FROM scoreboard_by_minute
  WHERE window_start >= '2026-12-20 22:15+00' AND window_start < '2026-12-20 22:24+00'
  GROUP BY window_start)
SELECT count(*) AS minutes,
       round(min(rev / NULLIF(cart, 0)), 4) AS ratio_min,
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY rev / NULLIF(cart, 0)))::numeric, 4) AS ratio_median,
       round(max(rev / NULLIF(cart, 0)), 4) AS ratio_max,
       round(sum(rev) / NULLIF(sum(cart), 0), 4) AS ratio_pooled,
       round(sum(rev), 2) AS revenue_total_ghs,
       round(sum(rev) / count(*), 2) AS revenue_per_minute_ghs,
       round(sum(rev) / count(*) * 60, 2) AS revenue_per_hour_ghs,
       round(min(rev), 2) AS revenue_min_minute, round(max(rev), 2) AS revenue_max_minute
FROM m;
ROLLBACK;
