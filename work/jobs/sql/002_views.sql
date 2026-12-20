-- 002_views.sql: what Nana's analyst queries. Views only, so they can be
-- replaced at any time without touching data. CREATE OR REPLACE keeps it re-runnable.

-- Today's scoreboard, one row per category, the three counts side by side.
-- Created only if missing: a deliberate switch to a new scoreboard table
-- (drill 2, jobs/sql/020_scoreboard_v2.sql) replaces this view, and a job
-- restart must not quietly point it back at the old table.
DO $$
BEGIN
  IF to_regclass('kk.scoreboard_today') IS NULL THEN
    CREATE VIEW kk.scoreboard_today AS
    SELECT category,
           sum(events) FILTER (WHERE event_type = 'view')          AS views,
           sum(events) FILTER (WHERE event_type = 'add_to_cart')   AS cart_adds,
           sum(events) FILTER (WHERE event_type = 'purchase')      AS purchases,
           sum(revenue_ghs) FILTER (WHERE event_type = 'purchase') AS revenue_ghs,
           max(updated_at)                                         AS updated_at
    FROM kk.scoreboard
    WHERE event_date = (now() AT TIME ZONE 'Africa/Accra')::date
    GROUP BY category;
  END IF;
END $$;

-- How fresh the numbers are right now: the newest file that has become
-- queryable, and any landed file still waiting is seen by the monitor.
CREATE OR REPLACE VIEW kk.freshness AS
SELECT max(committed_at)                                   AS last_commit,
       extract(epoch FROM clock_timestamp() - max(committed_at)) AS seconds_since_last_commit,
       (SELECT extract(epoch FROM committed_at - landed_at)
          FROM kk.file_log ORDER BY committed_at DESC LIMIT 1) AS last_file_latency_s
FROM kk.file_log;

-- Landed-to-queryable per file (first time each file was applied).
CREATE OR REPLACE VIEW kk.file_latency AS
SELECT DISTINCT ON (source_file)
       source_file, landed_at, committed_at,
       extract(epoch FROM committed_at - landed_at) AS latency_s,
       data_rows, inserted, replaced, duplicates, quarantined
FROM kk.file_log
ORDER BY source_file, committed_at;

-- Events that arrived after their day was closed (ADR-003): stored, not on
-- the scoreboard, listed here for Finance.
CREATE OR REPLACE VIEW kk.late_after_close AS
SELECT event_date, category, event_type, count(*) AS events,
       sum(quantity * unit_price_ghs) AS revenue_ghs
FROM kk.events WHERE late_after_close
GROUP BY 1, 2, 3;
