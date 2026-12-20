-- 020_scoreboard_v2.sql: DRILL 2 REHEARSAL, the "ship it deliberately" step.
-- Run with the job STOPPED, as one transaction:
--   psql -v ON_ERROR_STOP=1 -1 -f jobs/sql/020_scoreboard_v2.sql
-- It builds the new scoreboard (per device as well as per category) and fills
-- its whole history from kk.events, which holds every event exactly once. Then
-- the job is restarted with KK_APPLY_SQL=011_apply_batch_by_device.sql and moves
-- the new table forward from exactly where this rebuild stopped.

CREATE TABLE kk.scoreboard_v2 (
    event_date     date          NOT NULL,
    category       text          NOT NULL,
    device         text          NOT NULL,
    event_type     text          NOT NULL,
    events         bigint        NOT NULL,
    units          bigint        NOT NULL,
    revenue_ghs    numeric(14,2) NOT NULL,
    last_event_at  timestamptz   NOT NULL,
    updated_at     timestamptz   NOT NULL,
    PRIMARY KEY (event_date, category, device, event_type)
);

-- History: the same rules as the live path (late_after_close events stay off).
INSERT INTO kk.scoreboard_v2
SELECT event_date, category, coalesce(device, 'unknown'), event_type, count(*),
       coalesce(sum(quantity), 0),
       coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0),
       max(event_time), clock_timestamp()
FROM kk.events
WHERE NOT late_after_close
GROUP BY 1, 2, 3, 4;

-- Nana's view keeps its shape: today per category, now summed over devices.
CREATE OR REPLACE VIEW kk.scoreboard_today AS
SELECT category,
       sum(events) FILTER (WHERE event_type = 'view')          AS views,
       sum(events) FILTER (WHERE event_type = 'add_to_cart')   AS cart_adds,
       sum(events) FILTER (WHERE event_type = 'purchase')      AS purchases,
       sum(revenue_ghs) FILTER (WHERE event_type = 'purchase') AS revenue_ghs,
       max(updated_at)                                         AS updated_at
FROM kk.scoreboard_v2
WHERE event_date = (now() AT TIME ZONE 'Africa/Accra')::date
GROUP BY category;

-- The switch-over mark: how far history goes, for the proof.
CREATE TABLE IF NOT EXISTS kk.switchovers (
    at          timestamptz PRIMARY KEY DEFAULT clock_timestamp(),
    new_table   text   NOT NULL,
    events_at_rebuild bigint NOT NULL,
    last_batch  text
);
INSERT INTO kk.switchovers (new_table, events_at_rebuild, last_batch)
SELECT 'kk.scoreboard_v2', (SELECT count(*) FROM kk.events),
       (SELECT stream_id || ':' || max(batch_id) FROM kk.processed_batches
         GROUP BY stream_id ORDER BY max(committed_at) DESC LIMIT 1);
