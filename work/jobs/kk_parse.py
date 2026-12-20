"""
kk_parse.py - turn raw feed lines into typed, cleaned rows, or a quarantine reason.

Everything here is a Spark column expression: no Python UDFs, so the work
runs inside the JVM at full speed (Learning Path topic 6). The rules match
tools/profile_feed.py, which applies them independently in plain Python.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# All 13 columns a line can carry (the 13th, ab_variant, appears in some files).
# Every field is read as a string first: types are decided below, on purpose.
CSV_DDL = ("event_id STRING, event_time STRING, session_id STRING, customer_id STRING, "
           "product_id STRING, category STRING, event_type STRING, quantity STRING, "
           "unit_price STRING, currency STRING, device STRING, city STRING, "
           "ab_variant STRING")

# The rule tables live in kk_rules.py (plain Python, shared with the poller).
from kk_rules import CATEGORIES, EVENT_TYPES, FUTURE_SLACK_SECONDS, LATE_CLOSE_SECONDS  # noqa: E402,F401


def _map(mapping: dict, key: Column) -> Column:
    """A literal lookup map, e.g. {'checkout': 'purchase'}[key], as a column."""
    pairs = []
    for k, v in mapping.items():
        pairs += [F.lit(k), F.lit(v)]
    return F.element_at(F.create_map(*pairs), key)


def parse_event_time(t: Column) -> Column:
    """The feed uses four timestamp layouts (data_findings F-06). Try each;
    try_to_timestamp returns NULL instead of failing, so a bad value becomes a
    quarantine reason, not a crashed job. The session time zone is UTC."""
    t = F.trim(t)
    return F.coalesce(
        F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.when(t.rlike(r"^\d{13}$"), F.timestamp_millis(t.cast("bigint"))),
        F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm")),
    )


def parse(lines: DataFrame) -> DataFrame:
    """lines has: value (one raw line), source_file, landed_at.
    Returns one row per line with kind = 'header' | 'event' | 'quarantine'."""
    p = F.from_csv(F.col("value"), CSV_DDL)
    df = lines.withColumn("p", p)

    is_header = F.col("value").startswith("event_id,")
    is_blank = F.trim(F.col("value")) == ""

    eid = F.trim(F.col("p.event_id"))
    ts = parse_event_time(F.col("p.event_time"))
    etype = _map(EVENT_TYPES, F.lower(F.trim(F.col("p.event_type"))))
    cat_key = F.regexp_replace(
        F.lower(F.trim(F.regexp_replace(F.col("p.category"), "&", "and"))), r"\s+", " ")
    cat_norm = _map(CATEGORIES, cat_key)
    lateness = F.col("landed_at").cast("long") - ts.cast("long")

    # A row missing its trailing fields was cut short (F-09). The last three
    # fields are never blank in a whole row, so any NULL there means truncation.
    truncated = (F.col("p.currency").isNull() | F.col("p.device").isNull()
                 | F.col("p.city").isNull())

    reason = (F.when(truncated, "truncated_row")
               .when(~eid.rlike(r"^e-[0-9a-f]{13}$") | eid.isNull(), "bad_event_id")
               .when(ts.isNull(), "bad_event_time")
               .when(lateness < -FUTURE_SLACK_SECONDS, "event_time_in_future")
               .when(etype.isNull(), "unknown_event_type")
               .when(cat_norm.isNull(), "unknown_category"))

    kind = (F.when(is_header | is_blank, "header")
             .when(reason.isNotNull(), "quarantine")
             .otherwise("event"))

    # ---- field-level cleaning: the row is kept, the field may be blanked + flagged
    price_raw = F.trim(F.col("p.unit_price"))
    currency = F.trim(F.col("p.currency"))
    price_ok = price_raw.rlike(r"^\d+(\.\d{1,2})?$")
    unit_price = (F.when(price_ok & (currency == "GHp"),
                         (price_raw.cast("decimal(14,2)") / 100).cast("decimal(12,2)"))
                   .when(price_ok & (currency == "GHS"), price_raw.cast("decimal(12,2)")))
    qty_raw = F.col("p.quantity").try_cast("int")
    quantity = F.when(qty_raw > 0, qty_raw)
    product_id = F.trim(F.col("p.product_id")).try_cast("int")

    flags = F.array_compact(F.array(
        F.when(unit_price.isNull(), F.lit("price_unparseable")),
        F.when(price_ok & (currency == "GHp"), F.lit("price_converted_from_pesewas")),
        F.when(quantity.isNull(), F.lit("quantity_invalid")),
        F.when(product_id.isNull(), F.lit("product_id_missing")),
        F.when(F.col("p.session_id").isNull(), F.lit("session_id_missing")),
        F.when(cat_norm != F.col("p.category"), F.lit("category_respelt")),
        F.when(lateness > LATE_CLOSE_SECONDS, F.lit("late_after_close")),
    ))

    # Timestamps travel to PostgreSQL as text with an explicit +00 (UTC), so the
    # database's own time-zone setting can never shift them.
    ts_txt = lambda c: F.concat(F.date_format(c, "yyyy-MM-dd HH:mm:ss.SSSSSS"), F.lit("+00"))  # noqa: E731

    return df.select(
        kind.alias("kind"),
        reason.alias("reason"),
        F.col("value").alias("raw_line"),
        F.col("source_file"),
        ts_txt(F.col("landed_at")).alias("landed_at"),
        # The storefront's own order: the wall-clock stamp and sequence number in
        # the file name (events_<seq>_<yyyymmddThhmmss>.csv). It does not change
        # when a file lands late, so the earliest-written copy of an event wins
        # whatever order files arrive in (ADR-002). A re-upload gets a later stamp.
        F.concat_ws("_",
                    F.regexp_extract("source_file", r"_(\d{8}T\d{6})\.csv$", 1),
                    F.regexp_extract("source_file", r"^events_(\d+)_", 1)).alias("file_order"),
        eid.alias("event_id"),
        ts_txt(ts).alias("event_time"),
        etype.alias("event_type"),
        cat_norm.alias("category_norm"),
        (F.col("p.category") == cat_norm).alias("category_exact"),
        product_id.alias("product_id"),
        F.col("p.session_id").alias("session_id"),
        F.col("p.customer_id").alias("customer_id"),
        quantity.alias("quantity"),
        unit_price.cast("string").alias("unit_price_ghs"),
        F.col("p.device").alias("device"),
        F.col("p.city").alias("city"),
        F.col("p.ab_variant").alias("ab_variant"),
        F.col("p.event_type").alias("event_type_raw"),
        F.col("p.category").alias("category_raw"),
        price_raw.alias("price_raw"),
        currency.alias("currency_raw"),
        F.array_join(flags, ",").alias("dq_flags"),
        (lateness > LATE_CLOSE_SECONDS).alias("late_after_close"),
        lateness.cast("int").alias("lateness_s"),
    )
