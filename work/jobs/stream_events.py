"""
stream_events.py - Kloud Kart's live shopper-event pipeline.

A Spark Structured Streaming query: it watches the landing folder, picks up
each new CSV file as it lands, parses and cleans its lines (kk_parse.py) and
hands each micro-batch to kk_sink.BatchWriter, which applies it to PostgreSQL
in one transaction. It keeps running until stopped.

Run inside the Spark container (see runbook.md):

    docker compose exec -d spark bash /opt/kloudkart/jobs/run_stream.sh

Settings come from the environment, with defaults that match ADR-001:
    LANDING_DIR, CHECKPOINT_DIR           set by docker-compose.yml
    KK_STREAM_NAME     checkpoint sub-folder        (default events_v1)
    KK_TRIGGER         micro-batch interval         (default "5 seconds")
    KK_MAX_FILES       files per micro-batch cap    (default 500)
    KK_AVAILABLE_NOW   "1" = process every file present, then exit (a one-off
                       sweep/rebuild with its own KK_STREAM_NAME; runbook.md)
    KK_SOURCE          "folder" (default) or "kafka" (stretch: read KK_TOPIC instead)
"""
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kk_parse  # noqa: E402
import kk_sink   # noqa: E402

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINTS = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
NAME = os.environ.get("KK_STREAM_NAME", "events_v1")
TRIGGER = os.environ.get("KK_TRIGGER", "5 seconds")
MAX_FILES = os.environ.get("KK_MAX_FILES", "500")
AVAILABLE_NOW = os.environ.get("KK_AVAILABLE_NOW") == "1"
SOURCE = os.environ.get("KK_SOURCE", "folder")       # folder | kafka (stretch, decisions/STRETCH-folder-to-queue.md)
TOPIC = os.environ.get("KK_TOPIC", "shopper-events")
CHECKPOINT = f"{CHECKPOINTS}/{NAME}"
STOP_FILE = Path(CHECKPOINTS) / f"STOP_{NAME}"
LOG_DIR = Path(CHECKPOINTS) / "logs"


def main():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    kk_sink.ensure_schema()                       # tables and views, idempotent

    spark = (SparkSession.builder
             .appName(f"kloudkart-{NAME}")
             .master("local[2]")                  # the 2 CPUs the container is pinned to
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if SOURCE == "kafka":
        # Stretch (decisions/STRETCH-folder-to-queue.md): the same feed as messages on a topic, one CSV line per
        # message. Only this block differs; parsing and writing are unchanged.
        # The batch_file header carries the file name the batch would have had,
        # and the broker's timestamp stands in for the landing time.
        lines = (spark.readStream
                 .format("kafka")
                 .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092"))
                 .option("subscribe", TOPIC)
                 .option("startingOffsets", "earliest")
                 .option("includeHeaders", "true")
                 .option("maxOffsetsPerTrigger", str(int(MAX_FILES) * 120))
                 .load()
                 .select(F.col("value").cast("string").alias("value"),
                         F.coalesce(
                             F.expr("cast(filter(headers, h -> h.key = 'batch_file')[0].value as string)"),
                             F.concat(F.lit("kafka_p"), F.col("partition").cast("string"),
                                      F.lit("_o"), F.col("offset").cast("string"))).alias("source_file"),
                         F.col("timestamp").alias("landed_at")))
    else:
        lines = (spark.readStream
                 .format("text")                  # raw lines: bad rows survive intact
                 .option("pathGlobFilter", "events_*.csv")
                 .option("maxFilesPerTrigger", MAX_FILES)
                 .load(LANDING)
                 .select(F.col("value"),
                         F.col("_metadata.file_name").alias("source_file"),
                         F.col("_metadata.file_modification_time").alias("landed_at")))

    parsed = kk_parse.parse(lines)
    writer = kk_sink.BatchWriter(CHECKPOINT, str(LOG_DIR / f"{NAME}.jsonl"))

    stream = (parsed.writeStream
              .queryName(NAME)
              .foreachBatch(writer)
              .option("checkpointLocation", CHECKPOINT))
    if AVAILABLE_NOW:
        stream = stream.trigger(availableNow=True)   # everything present, then stop
    else:
        stream = stream.trigger(processingTime=TRIGGER)
    query = stream.start()
    writer.log(event="query_started", name=NAME, query_id=query.id, run_id=str(query.runId),
               trigger="availableNow" if AVAILABLE_NOW else TRIGGER, max_files=MAX_FILES,
               source=SOURCE, landing=LANDING if SOURCE == "folder" else TOPIC)

    # Keep running; a STOP_<name> file in the checkpoint folder asks for a stop.
    # query.stop() interrupts a batch in flight; its transaction rolls back and
    # Spark redoes it on the next start, which is safe by design (ADR-002).
    while query.isActive:
        if STOP_FILE.exists():
            STOP_FILE.unlink()
            writer.log(event="stop_requested", name=NAME)
            query.stop()
            break
        time.sleep(2)
    if query.exception():
        writer.log(event="query_failed", name=NAME, error=str(query.exception())[:2000])
        sys.exit(1)
    writer.log(event="query_stopped", name=NAME)


if __name__ == "__main__":
    main()
