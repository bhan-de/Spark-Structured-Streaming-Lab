-- 011_apply_batch_by_device.sql: DRILL 2 REHEARSAL. Identical to 010 except that
-- the scoreboard it maintains is kk.scoreboard_v2, per (day, category, DEVICE,
-- event type). Shipped with KK_APPLY_SQL=011_apply_batch_by_device.sql after
-- jobs/sql/020_scoreboard_v2.sql has rebuilt the table's history (runbook s.7).
-- 010_apply_batch.sql: how one micro-batch reaches PostgreSQL (ADR-001, ADR-002).
--
-- jobs/kk_sink.py runs these steps, in this order, inside ONE transaction,
-- after it has (a) claimed the batch in kk.processed_batches and (b) COPYed the
-- batch's parsed rows into the temporary tables stage and stage_q.
-- Steps are separated by "-- @step <name>" lines; %(stream_id)s and
-- %(batch_id)s are filled in by psycopg as bound parameters (never by string
-- formatting). If anything fails, the whole transaction rolls back and Spark
-- retries the same batch.

-- @step learn_products
-- Rows whose category is spelt exactly right teach us each product's category.
INSERT INTO kk.product_category (product_id, category, n)
SELECT product_id, category_norm, count(*)
FROM stage
WHERE category_exact AND product_id IS NOT NULL
GROUP BY product_id, category_norm
ON CONFLICT (product_id, category) DO UPDATE SET n = kk.product_category.n + EXCLUDED.n;

-- @step resolve_category
-- A variant spelling ("fashion", "phones & accessories") is not trusted on its
-- own: if the product is known, the product's category wins (data_findings F-03).
UPDATE stage s
SET category_final = pc.category,
    dq_flags = CASE WHEN pc.category <> s.category_norm
                    THEN array_append(s.dq_flags, 'category_corrected_from_product')
                    ELSE s.dq_flags END
FROM (SELECT DISTINCT ON (product_id) product_id, category
        FROM kk.product_category ORDER BY product_id, n DESC, category) pc
WHERE NOT s.category_exact AND s.product_id = pc.product_id;

-- @step insert_events
-- The heart of it (ADR-002).
--   src    : one row per event_id in this batch: the earliest-written copy
--            (file_order = the storefront's own name stamp + sequence).
--   before : rows already stored that this batch holds an EARLIER-written copy
--            of (only possible when files land out of order). Read before the
--            change: every part of one statement sees the same snapshot.
--   fresh  : INSERT ... ON CONFLICT. A new id is inserted. A stored id is left
--            alone, unless this batch's copy was written earlier, in which case
--            it replaces the later copy. RETURNING hands back only rows that
--            changed; (xmax = 0) is true for a brand-new row.
--   board  : the scoreboard moves by +1 for every row in fresh and by -1 for
--            the old version of every replaced row. Nothing else moves it, so a
--            re-sent row, a re-uploaded file or a replayed batch moves nothing.
WITH src AS (
    SELECT DISTINCT ON (event_id) *
    FROM stage
    ORDER BY event_id, file_order, row_order
),
before AS (
    SELECT e.event_id, e.event_date, e.category, e.device, e.event_type, e.quantity,
           e.unit_price_ghs, e.late_after_close
    FROM kk.events e JOIN src s USING (event_id)
    WHERE s.file_order < e.file_order
),
fresh AS (
    INSERT INTO kk.events AS e (event_id, event_time, event_date, event_type, category,
                           product_id, session_id, customer_id, quantity,
                           unit_price_ghs, device, city, ab_variant,
                           event_type_raw, category_raw, price_raw, currency_raw,
                           dq_flags, late_after_close, lateness_s,
                           source_file, file_order, landed_at, stream_id, batch_id)
    SELECT event_id, event_time, (event_time AT TIME ZONE 'Africa/Accra')::date,
           event_type, coalesce(category_final, category_norm),
           product_id, session_id, customer_id, quantity,
           unit_price_ghs, device, city, ab_variant,
           event_type_raw, category_raw, price_raw, currency_raw,
           dq_flags, late_after_close, lateness_s,
           source_file, file_order, landed_at, %(stream_id)s, %(batch_id)s
    FROM src
    ON CONFLICT (event_id) DO UPDATE SET
           event_time = EXCLUDED.event_time, event_date = EXCLUDED.event_date,
           event_type = EXCLUDED.event_type, category = EXCLUDED.category,
           product_id = EXCLUDED.product_id, session_id = EXCLUDED.session_id,
           customer_id = EXCLUDED.customer_id, quantity = EXCLUDED.quantity,
           unit_price_ghs = EXCLUDED.unit_price_ghs, device = EXCLUDED.device,
           city = EXCLUDED.city, ab_variant = EXCLUDED.ab_variant,
           event_type_raw = EXCLUDED.event_type_raw, category_raw = EXCLUDED.category_raw,
           price_raw = EXCLUDED.price_raw, currency_raw = EXCLUDED.currency_raw,
           dq_flags = array_append(EXCLUDED.dq_flags, 'replaced_later_copy'),
           late_after_close = EXCLUDED.late_after_close, lateness_s = EXCLUDED.lateness_s,
           source_file = EXCLUDED.source_file, file_order = EXCLUDED.file_order,
           landed_at = EXCLUDED.landed_at, stream_id = EXCLUDED.stream_id,
           batch_id = EXCLUDED.batch_id, ingested_at = clock_timestamp()
       WHERE EXCLUDED.file_order < e.file_order
    RETURNING e.event_id, e.event_date, e.category, e.device, e.event_type, e.quantity,
              e.unit_price_ghs, e.event_time, e.late_after_close, e.source_file,
              (e.xmax = 0) AS is_new
),
moves AS (
    SELECT event_date, category, device, event_type, 1 AS sign, quantity, unit_price_ghs,
           event_time, late_after_close
    FROM fresh
    UNION ALL
    SELECT b.event_date, b.category, b.device, b.event_type, -1, b.quantity, b.unit_price_ghs,
           NULL, b.late_after_close
    FROM before b JOIN fresh f ON f.event_id = b.event_id AND NOT f.is_new
),
board AS (
    INSERT INTO kk.scoreboard_v2 AS sb (event_date, category, device, event_type, events,
                                        units, revenue_ghs, last_event_at, updated_at)
    SELECT event_date, category, device, event_type, sum(sign),
           coalesce(sum(sign * quantity), 0),
           coalesce(sum(sign * quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0),
           coalesce(max(event_time), '-infinity'), clock_timestamp()
    FROM moves
    WHERE NOT late_after_close
    GROUP BY event_date, category, device, event_type
    ON CONFLICT (event_date, category, device, event_type) DO UPDATE
       SET events        = sb.events + EXCLUDED.events,
           units         = sb.units + EXCLUDED.units,
           revenue_ghs   = sb.revenue_ghs + EXCLUDED.revenue_ghs,
           last_event_at = greatest(sb.last_event_at, EXCLUDED.last_event_at),
           updated_at    = EXCLUDED.updated_at
    RETURNING 1
)
INSERT INTO fresh_per_file (source_file, inserted, replaced)
SELECT source_file, count(*) FILTER (WHERE is_new), count(*) FILTER (WHERE NOT is_new)
FROM fresh GROUP BY source_file;

-- @step insert_quarantine
-- Bad lines are kept whole. A line already quarantined (re-upload) only
-- bumps times_seen (a sightings counter), so the count of bad rows cannot double.
INSERT INTO kk.quarantine AS q (line_hash, reason, raw_line, source_file, landed_at,
                                stream_id, batch_id, times_seen)
SELECT md5(raw_line), min(reason), min(raw_line), min(source_file), min(landed_at),
       %(stream_id)s, %(batch_id)s, count(*)
FROM stage_q
GROUP BY md5(raw_line)
ON CONFLICT (line_hash) DO UPDATE SET times_seen = q.times_seen + EXCLUDED.times_seen;

-- @step file_log
-- Per file: rows read, rows that were new, duplicates, quarantined, and the
-- landed-to-queryable clock. committed_at is taken as the last thing before COMMIT.
INSERT INTO kk.file_log (source_file, stream_id, batch_id, landed_at, committed_at,
                         data_rows, inserted, replaced, duplicates, quarantined)
SELECT f.source_file, %(stream_id)s, %(batch_id)s, f.landed_at, clock_timestamp(),
       f.good + f.bad, coalesce(n.inserted, 0), coalesce(n.replaced, 0),
       f.good - coalesce(n.inserted, 0) - coalesce(n.replaced, 0), f.bad
FROM (SELECT source_file, min(landed_at) AS landed_at,
             sum(good) AS good, sum(bad) AS bad
        FROM (SELECT source_file, landed_at, 1 AS good, 0 AS bad FROM stage
              UNION ALL
              SELECT source_file, landed_at, 0, 1 FROM stage_q
              UNION ALL
              SELECT source_file, landed_at, 0, 0 FROM stage_files) u
       GROUP BY source_file) f
LEFT JOIN fresh_per_file n USING (source_file)
-- Folder source: a file arrives whole in one batch, so this never conflicts.
-- Queue source (stretch record): one batch's messages can be split over two
-- micro-batches, so the second part adds to the first part's row.
ON CONFLICT (source_file, stream_id) DO UPDATE
SET data_rows    = kk.file_log.data_rows   + EXCLUDED.data_rows,
    inserted     = kk.file_log.inserted    + EXCLUDED.inserted,
    replaced     = kk.file_log.replaced    + EXCLUDED.replaced,
    duplicates   = kk.file_log.duplicates  + EXCLUDED.duplicates,
    quarantined  = kk.file_log.quarantined + EXCLUDED.quarantined,
    landed_at    = least(kk.file_log.landed_at, EXCLUDED.landed_at),
    committed_at = EXCLUDED.committed_at,
    batch_id     = EXCLUDED.batch_id;

-- @step close_batch
UPDATE kk.processed_batches
SET files       = (SELECT count(*) FROM stage_files),
    rows_read   = (SELECT count(*) FROM stage) + (SELECT count(*) FROM stage_q),
    inserted    = (SELECT coalesce(sum(inserted), 0) FROM fresh_per_file),
    replaced    = (SELECT coalesce(sum(replaced), 0) FROM fresh_per_file),
    duplicates  = (SELECT count(*) FROM stage)
                  - (SELECT coalesce(sum(inserted + replaced), 0) FROM fresh_per_file),
    quarantined = (SELECT count(*) FROM stage_q),
    committed_at = clock_timestamp()
WHERE stream_id = %(stream_id)s AND batch_id = %(batch_id)s
RETURNING files, rows_read, inserted, replaced, duplicates, quarantined;
