#!/usr/bin/env bash
# run_stream.sh - start the streaming job inside the Spark container, with its
# output appended to a log file that survives the job.
#   docker compose exec -d spark bash /opt/kloudkart/jobs/run_stream.sh
# Optional: KK_STREAM_NAME=events_v2 (see runbook.md, drill 2).
set -euo pipefail
NAME="${KK_STREAM_NAME:-events_v1}"
LOG_DIR="${CHECKPOINT_DIR:-/opt/kloudkart/checkpoints}/logs"
mkdir -p "$LOG_DIR"
exec spark-submit --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" \
    /opt/kloudkart/jobs/stream_events.py >> "$LOG_DIR/${NAME}.driver.log" 2>&1
