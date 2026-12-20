-- 001_tables.sql: every table the streaming job writes, in schema "kk".
-- Safe to run again: everything is CREATE ... IF NOT EXISTS. The job runs this
-- file itself on start-up (kk_sink.ensure_schema), so a fresh database
-- needs nothing but the feed and .env.

CREATE SCHEMA IF NOT EXISTS kk;

-- One row per unique shopper event. event_id is the business key (ADR-002):
-- a second copy of the same event, from a duplicate row, a re-sent row or a
-- whole re-uploaded file, is refused by the primary key.
CREATE TABLE IF NOT EXISTS kk.events (
    event_id         text        PRIMARY KEY,
    event_time       timestamptz NOT NULL,
    event_date       date        NOT NULL,      -- Ghana business day (UTC+0 all year)
    event_type       text        NOT NULL CHECK (event_type IN ('view','add_to_cart','purchase')),
    category         text        NOT NULL,
    product_id       integer,
    session_id       text,
    customer_id      text,                      -- blank = guest shopper, not an error
    quantity         integer     CHECK (quantity > 0),
    unit_price_ghs   numeric(12,2),
    device           text,
    city             text,
    ab_variant       text,
    event_type_raw   text        NOT NULL,      -- what the feed actually said
    category_raw     text        NOT NULL,
    price_raw        text,
    currency_raw     text,
    dq_flags         text[]      NOT NULL DEFAULT '{}',
    late_after_close boolean     NOT NULL DEFAULT false,
    lateness_s       integer     NOT NULL,      -- landed_at - event_time
    source_file      text        NOT NULL,
    file_order       text        NOT NULL,      -- <name stamp>_<seq>: the storefront's own order
    landed_at        timestamptz NOT NULL,      -- the file's modification time
    stream_id        text        NOT NULL,
    batch_id         bigint      NOT NULL,
    ingested_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS events_day_type ON kk.events (event_date, event_type, category);
CREATE INDEX IF NOT EXISTS events_time     ON kk.events (event_time);

-- The live scoreboard: one row per day, category and event type. It only
-- ever moves by events that were *newly inserted* into kk.events in the same
-- transaction, never by the rows that merely arrived (ADR-002).
CREATE TABLE IF NOT EXISTS kk.scoreboard (
    event_date     date        NOT NULL,
    category       text        NOT NULL,
    event_type     text        NOT NULL,
    events         bigint      NOT NULL,
    units          bigint      NOT NULL,        -- sum of known quantities
    revenue_ghs    numeric(14,2) NOT NULL,      -- purchases with a known price and quantity
    last_event_at  timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL,
    PRIMARY KEY (event_date, category, event_type)
);

-- Rows that cannot be trusted as events at all. Kept whole, never dropped.
-- Keyed by a hash of the exact line so a re-uploaded file cannot add the same
-- bad line twice.
CREATE TABLE IF NOT EXISTS kk.quarantine (
    line_hash    text        PRIMARY KEY,       -- md5 of the raw line
    reason       text        NOT NULL,
    raw_line     text        NOT NULL,
    source_file  text        NOT NULL,
    landed_at    timestamptz NOT NULL,
    stream_id    text        NOT NULL,
    batch_id     bigint      NOT NULL,
    first_seen   timestamptz NOT NULL DEFAULT clock_timestamp(),
    times_seen   integer     NOT NULL DEFAULT 1
);

-- The batch sentinel: a (stream, batch) is applied at most once. stream_id is
-- the id Spark writes into the checkpoint's metadata file, so a brand-new
-- checkpoint (whose batch ids restart at 0) can never be mistaken for an old one.
CREATE TABLE IF NOT EXISTS kk.processed_batches (
    stream_id     text        NOT NULL,
    batch_id      bigint      NOT NULL,
    files         integer,
    rows_read     integer,
    inserted      integer,
    replaced      integer,                      -- an earlier-written copy displaced a later one
    duplicates    integer,
    quarantined   integer,
    started_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    committed_at  timestamptz,
    PRIMARY KEY (stream_id, batch_id)
);

-- One row per landed file per stream: what was in it, what became of it, and
-- how long it took from landing to queryable. The freshness alert and the
-- latency report both read this table.
CREATE TABLE IF NOT EXISTS kk.file_log (
    source_file    text        NOT NULL,
    stream_id      text        NOT NULL,
    batch_id       bigint      NOT NULL,
    landed_at      timestamptz NOT NULL,
    committed_at   timestamptz NOT NULL,
    data_rows      integer     NOT NULL,
    inserted       integer     NOT NULL,
    replaced       integer     NOT NULL,
    duplicates     integer     NOT NULL,
    quarantined    integer     NOT NULL,
    PRIMARY KEY (source_file, stream_id)
);
CREATE INDEX IF NOT EXISTS file_log_committed ON kk.file_log (committed_at);

-- product -> category, learned from rows whose category is spelt exactly
-- right. Used to correct rows whose category text is a variant spelling,
-- because those variants are often the wrong category altogether (data_findings F-03).
CREATE TABLE IF NOT EXISTS kk.product_category (
    product_id  integer NOT NULL,
    category    text    NOT NULL,
    n           bigint  NOT NULL,
    PRIMARY KEY (product_id, category)
);

-- Alert state for the freshness monitor (jobs/freshness_monitor.py).
CREATE TABLE IF NOT EXISTS kk.alert_log (
    id          bigserial   PRIMARY KEY,
    at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    alert       text        NOT NULL,
    state       text        NOT NULL CHECK (state IN ('FIRING','REMINDER','RESOLVED')),
    lag_s       numeric,
    detail      text
);
