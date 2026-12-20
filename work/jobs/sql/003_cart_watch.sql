-- 003_cart_watch.sql: the improvement beyond the brief (improvement.md).
--
-- "Carts without checkouts" was the signal Nana missed in last month's
-- phone-accessories sale. The scoreboard shows counts; these views show the
-- RATE at which carts turn into purchases, now against earlier today, per
-- category, and say in words when a category's carts have stopped converting.
-- Views over kk.events, so they inherit its duplicate safety: a re-sent or
-- re-uploaded event cannot move them either.

-- Per category and minute: the series an analyst can chart during a promotion.
CREATE OR REPLACE VIEW kk.funnel_by_minute AS
SELECT date_trunc('minute', event_time)                       AS minute,
       category,
       count(*) FILTER (WHERE event_type = 'view')            AS views,
       count(*) FILTER (WHERE event_type = 'add_to_cart')     AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase')        AS purchases
FROM kk.events
WHERE event_time >= date_trunc('day', now())
GROUP BY 1, 2;

-- The watch: last 15 minutes against the rest of today, per category.
CREATE OR REPLACE VIEW kk.cart_watch AS
WITH w AS (
    SELECT category,
           count(*) FILTER (WHERE event_type = 'add_to_cart' AND event_time >= now() - interval '15 minutes') AS carts_15m,
           count(*) FILTER (WHERE event_type = 'purchase'    AND event_time >= now() - interval '15 minutes') AS buys_15m,
           count(*) FILTER (WHERE event_type = 'add_to_cart' AND event_time <  now() - interval '15 minutes') AS carts_before,
           count(*) FILTER (WHERE event_type = 'purchase'    AND event_time <  now() - interval '15 minutes') AS buys_before
    FROM kk.events
    WHERE event_time >= date_trunc('day', now()) AND event_time <= now()
    GROUP BY category
)
SELECT category,
       carts_15m, buys_15m,
       round(100.0 * buys_15m / nullif(carts_15m, 0), 1)       AS conversion_15m_pct,
       round(100.0 * buys_before / nullif(carts_before, 0), 1) AS conversion_earlier_today_pct,
       CASE
         WHEN carts_15m < 20 THEN 'too few carts in 15 min to judge'
         WHEN carts_before < 50 THEN 'no baseline yet today'
         WHEN buys_15m::numeric / carts_15m < 0.5 * buys_before / nullif(carts_before, 0)
           THEN 'CARTS NOT CONVERTING: under half of earlier today'
         ELSE 'normal'
       END AS verdict
FROM w
ORDER BY category;
