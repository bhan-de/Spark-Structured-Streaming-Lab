"""
kk_sink.py - write one micro-batch to PostgreSQL, exactly once in effect.

Called by Spark's foreachBatch with (batch_df, batch_id). Everything for one
batch happens in ONE PostgreSQL transaction (ADR-001):

  1. claim (stream_id, batch_id) in kk.processed_batches; already there -> stop
  2. COPY the parsed rows into temporary stage tables
  3. run sql/010_apply_batch.sql: events ON CONFLICT DO NOTHING RETURNING,
     scoreboard moved only by the returned (new) rows, quarantine, file_log
  4. COMMIT

If the job dies anywhere before COMMIT, PostgreSQL throws the half-done work
away and Spark replays the same batch on restart. If it dies after COMMIT but
before Spark records the batch as done, the replay finds its batch already
claimed in step 1 and does nothing (ADR-002).

Connection details come only from the environment (PGHOST, PGUSER,
PGPASSWORD, ...), which docker compose fills from .env. Nothing is written down.
"""
import json
import os
import time
from pathlib import Path

import psycopg

HERE = Path(__file__).resolve().parent
SQL_DIR = Path(os.environ.get("KK_SQL_DIR", HERE / "sql"))

STAGE_COLS = ["event_id", "event_time", "event_type", "category_norm", "category_exact",
              "product_id", "session_id", "customer_id", "quantity", "unit_price_ghs",
              "device", "city", "ab_variant", "event_type_raw", "category_raw",
              "price_raw", "currency_raw", "dq_flags", "late_after_close", "lateness_s",
              "source_file", "landed_at", "file_order", "row_order"]
STAGE_Q_COLS = ["raw_line", "reason", "source_file", "landed_at"]

STAGE_DDL = """
CREATE TEMP TABLE stage (
    event_id text, event_time timestamptz, event_type text, category_norm text,
    category_exact boolean, product_id integer, session_id text, customer_id text,
    quantity integer, unit_price_ghs numeric(12,2), device text, city text,
    ab_variant text, event_type_raw text, category_raw text, price_raw text,
    currency_raw text, dq_flags text[], late_after_close boolean, lateness_s integer,
    source_file text, landed_at timestamptz, file_order text, row_order bigint,
    category_final text
) ON COMMIT DROP;
CREATE TEMP TABLE stage_q (raw_line text, reason text, source_file text,
                           landed_at timestamptz) ON COMMIT DROP;
CREATE TEMP TABLE stage_files (source_file text, landed_at timestamptz) ON COMMIT DROP;
CREATE TEMP TABLE fresh_per_file (source_file text, inserted bigint, replaced bigint) ON COMMIT DROP;
"""


def dsn() -> str:
    """psycopg reads PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD itself when the
    connection string is empty, so the password never passes through our code."""
    return ""


def ensure_schema():
    with psycopg.connect(dsn(), autocommit=True) as cx:
        for name in ("001_tables.sql", "002_views.sql", "003_cart_watch.sql"):
            cx.execute((SQL_DIR / name).read_text())


# Which apply-batch SQL to run. Default 010; drill 2 ships a new scoreboard as
# a NEW file (e.g. 011_apply_batch_by_device.sql) and switches with this variable,
# so the switch-over is explicit and the old file stays as the way back.
APPLY_SQL = os.environ.get("KK_APPLY_SQL", "010_apply_batch.sql")


def _steps() -> list:
    text = (SQL_DIR / APPLY_SQL).read_text()
    steps = []
    for chunk in text.split("-- @step ")[1:]:
        name, _, body = chunk.partition("\n")
        steps.append((name.strip(), body.strip().rstrip(";")))
    return steps


STEPS = _steps()


def stream_id_from_checkpoint(checkpoint: str) -> str:
    """Spark writes {"id": "<uuid>"} into <checkpoint>/metadata when a query
    first starts with that checkpoint. The id survives restarts from the same
    checkpoint and changes if the checkpoint is replaced: exactly the identity
    the batch sentinel needs."""
    for _ in range(50):
        try:
            return json.loads((Path(checkpoint) / "metadata").read_text())["id"]
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            time.sleep(0.1)
    raise RuntimeError(f"no Spark metadata in {checkpoint}")


def _pg_array(csv_flags):
    return "{" + csv_flags + "}" if csv_flags else "{}"


class BatchWriter:
    """The foreachBatch function, as an object so it can carry the stream id,
    a log file, and an optional fault-injection hook for the drills."""

    def __init__(self, checkpoint: str, log_path: str):
        self.checkpoint = checkpoint
        self.log_path = log_path
        self._stream_id = None

    @property
    def stream_id(self):
        if self._stream_id is None:
            self._stream_id = stream_id_from_checkpoint(self.checkpoint)
        return self._stream_id

    def log(self, **kw):
        kw["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        line = json.dumps(kw)
        print(line, flush=True)
        with open(self.log_path, "a") as fh:
            fh.write(line + "\n")

    def __call__(self, df, batch_id: int):
        from pyspark.sql import functions as F    # only the Spark job needs Spark
        t0 = time.time()
        # row_order: position of each line within the batch (files are read in
        # order, one partition at a time), used to keep the FIRST copy of an id.
        # Not allowed on a streaming DataFrame, fine on the batch Spark hands us.
        df = df.withColumn("row_order", F.monotonically_increasing_id())
        rows = df.collect()                       # small: one micro-batch
        t_collect = time.time() - t0
        events = [r for r in rows if r["kind"] == "event"]
        bad = [r for r in rows if r["kind"] == "quarantine"]
        files = {}
        for r in rows:
            files.setdefault(r["source_file"], r["landed_at"])

        result = apply_batch(self.stream_id, batch_id, events, bad, files)
        if result is None:
            self.log(event="batch_skipped_already_applied", batch_id=batch_id,
                     stream_id=self.stream_id)
            return
        files_n, rows_read, inserted, replaced, dups, quarantined = result
        self.log(event="batch_committed", batch_id=batch_id, stream_id=self.stream_id,
                 files=files_n, rows_read=rows_read, inserted=inserted, replaced=replaced,
                 duplicates=dups, quarantined=quarantined,
                 collect_s=round(t_collect, 3), total_s=round(time.time() - t0, 3))


def apply_batch(stream_id, batch_id, events, bad, files):
    """Apply one batch in ONE transaction. events / bad are rows (Spark Rows or
    dicts) with the STAGE_COLS / STAGE_Q_COLS fields; files maps file name ->
    landed_at. Returns the close_batch counts, or None if this (stream_id,
    batch_id) was already applied. Shared by the Spark job and by the plain-Python
    poller used as the simpler alternative in the load test (ADR-004)."""
    params = {"stream_id": stream_id, "batch_id": batch_id}
    with psycopg.connect(dsn()) as cx:            # one transaction until the with ends
        with cx.cursor() as cur:
            cur.execute(
                "INSERT INTO kk.processed_batches (stream_id, batch_id) VALUES (%s, %s) "
                "ON CONFLICT DO NOTHING RETURNING batch_id",
                (stream_id, batch_id))
            if cur.fetchone() is None:            # already applied: do nothing at all
                cx.rollback()
                return None
            cur.execute(STAGE_DDL)
            with cur.copy("COPY stage (%s) FROM STDIN" % ", ".join(STAGE_COLS)) as cp:
                for r in events:
                    cp.write_row([_pg_array(r[c]) if c == "dq_flags" else r[c]
                                  for c in STAGE_COLS])
            with cur.copy("COPY stage_q (%s) FROM STDIN" % ", ".join(STAGE_Q_COLS)) as cp:
                for r in bad:
                    cp.write_row([r[c] for c in STAGE_Q_COLS])
            with cur.copy("COPY stage_files (source_file, landed_at) FROM STDIN") as cp:
                for f, landed in files.items():
                    cp.write_row([f, landed])
            result = None
            for name, sql in STEPS:
                _fault_point(name)
                cur.execute(sql, params)
                if name == "close_batch":
                    result = cur.fetchone()
        # leaving the 'with psycopg.connect' block commits
    _fault_point("after_commit")                  # drill: died after COMMIT, before Spark's commit
    return result


def _fault_point(step: str):
    """Drill helper: kill the driver right here, mid-transaction, as a real crash
    would. Armed by KK_FAIL_AT_STEP=<step> in the environment, or by creating the
    file <checkpoints>/FAIL_AT_<step> (one shot: the file is removed first), so a
    running job can be crashed mid-batch on purpose. Off unless armed."""
    marker = Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")) / f"FAIL_AT_{step}"
    armed = os.environ.get("KK_FAIL_AT_STEP") == step
    if marker.exists():
        marker.unlink()
        armed = True
    if armed:
        print(f"FAULT INJECTION at step {step}: killing the driver mid-batch", flush=True)
        os._exit(137)
