# ADR-001: Every 5 seconds, write the new micro-batch to PostgreSQL in one transaction, from `foreachBatch`, using COPY into a staging table and set-based SQL

- **Status:** Accepted
- **Date:** 19-12-2026
- **Decision owner:** Bright Hanyabui

## Context

PostgreSQL is the analytics database and is not changing. Every micro-batch has to change
four things together: the raw events, the scoreboard, the bad-row quarantine and the per-file
log the freshness alert reads. If the job dies half-way (Drill 1), the database must not be left
holding half a batch. That would mean events written but not counted, or counted but not written.

The freshness bar is 30 s from landing to queryable, and the feed writes a file every ~3 s, so
the job also has to be told how often to look for new files (the *trigger*) and how much to take
at once. The container is pinned to 2 CPUs and 4 GB, but `nproc` inside it reports the host's 4
cores: Spark's default `local[*]` would run 4 threads on 2 CPUs' worth of quota.

Spark's built-in JDBC writer can only `append` or `overwrite` a table. It cannot say "insert
unless it already exists" or "add to the existing count" (Learning Path topic 16). It also opens
one connection per partition, each with its own transaction, so a single batch is never one
atomic change.

## Decision

The streaming query hands every micro-batch to `kk_sink.BatchWriter` through `foreachBatch`.
For each batch the writer opens **one** PostgreSQL transaction (psycopg 3). Inside it, the writer:

1. claims the batch in `kk.processed_batches`;
2. COPYs the parsed rows into temporary `stage` tables;
3. runs the steps in `jobs/sql/010_apply_batch.sql`. These insert events with
   `ON CONFLICT DO NOTHING RETURNING`, move the scoreboard by the returned rows only, keep bad
   lines in `kk.quarantine`, and write `kk.file_log`;
4. commits.

Nothing is visible to a reader until the commit, and after it everything is.

**How often and how much:**

- `trigger(processingTime="5 seconds")` (`KK_TRIGGER`): look for new files every 5 s.
- `maxFilesPerTrigger = 500` (`KK_MAX_FILES`): after an outage, catch up in batches of at most
  500 files (~40,000 rows), so a backlog never becomes one batch too big for the driver.
- `master("local[2]")` and `spark.sql.shuffle.partitions = 2`: exactly the CPUs we are given.
- The folder is read as **text**, one row per line, and parsed with Spark functions. There is no
  Python user-defined function on the hot path.

The batch is collected to the driver (`df.collect()`). That is safe at this size: a normal
5-second batch is about 150 rows, and the load test's largest batch is in `load_test_report.md`.

## Alternatives considered

### Alternative A: Spark's JDBC writer, `mode("append")`

- **How it would work:** `batch_df.write.jdbc(url, "kk.events", mode="append")`.
- **Why it is attractive:** One line. No Python database driver.
- **Why rejected:** A duplicate key makes it fail, so it can't skip duplicates. Without a key, a
  re-upload doubles everything (Learning Path 17.1 measured 600 → 1,200). It can't express
  "count only what was new". Its partitions commit separately, so a crash leaves part of a batch.

### Alternative B: JDBC into a staging table, then a separate SQL merge

- **How it would work:** Spark appends to `kk.stage_events` with the JDBC writer. A second
  connection then runs `INSERT … SELECT … ON CONFLICT` and deletes the staged rows.
- **Why it is attractive:** Spark's executors do the network work in parallel. It scales
  further than collecting to the driver.
- **Why rejected:** The staging write and the merge are two transactions. A crash between them
  leaves staged rows that the next attempt must find and clean up, which is more recovery logic
  to get right. The parallelism doesn't matter at ~27 events/s (see ADR-004). This becomes the
  right choice if one batch no longer fits comfortably in driver memory.

### Alternative C: One `INSERT … RETURNING` per row (the Learning Path's example)

- **How it would work:** Loop over rows and execute one insert each, then one scoreboard upsert.
- **Why it is attractive:** It is easiest to read, and it is the shape the Learning Path proves correct.
- **Why rejected:** It is correct but makes one round-trip per row. COPY plus one set-based
  statement does the same work with a handful of round-trips. That matters in the load test,
  where the batch holds thousands of rows. The guarantee is unchanged: the same
  `ON CONFLICT … RETURNING` decides what is new.

### Alternative D: Let Spark keep the scoreboard as a streaming aggregation

- **How it would work:** `groupBy(category, event_type).count()` with a watermark, written in
  `update` mode.
- **Why it is attractive:** It is the textbook streaming scoreboard.
- **Why rejected:** Spark would count rows *as they arrive*. A re-uploaded afternoon arrives
  again, so it would be counted again. The count would also live in the checkpoint, so Drill 2's
  change would throw it away. See ADR-002 and ADR-003.

### Alternative E: a different cadence

- **Spark's default (next batch as soon as the last ends):** about 1 s latency, but the query
  lists the folder in a tight loop, burning the CPU the load test needs, and makes a stream of
  tiny transactions. 5 s costs ~2.5 s of average latency and leaves 20+ s of margin.
- **A 60-second poll (the developer's suggestion):** a file landing just after a poll waits up
  to 60 s, so the 30 s target fails by design. The scoreboard only has to *update* every minute,
  but *every* event must be queryable within 30 s.
- **15–20 s:** meets 30 s on paper but leaves no margin for a slow batch, a database hiccup or a
  restart backlog.

## Consequences

- **What this buys:** All-or-nothing batches. After a crash the database holds either the whole
  batch or none of it, so Drill 1 recovery is "restart the job". One place (`010_apply_batch.sql`)
  holds every rule that touches the numbers. The 5 s cadence gives a median of 2.7 s and a
  worst case of 8.7 s on the normal feed (`latency_report.md`).
- **What this costs:** The driver holds each batch in memory, and the work is single-threaded
  in Python while it copies rows out. We maintain a little Python (`kk_sink.py`) instead of one
  JDBC call. The job runs 12 transactions a minute even when the feed is quiet, and each empty
  trigger lists the folder, which grows (caveats in `latency_report.md`).
- **What it costs the client if I am wrong:** If a batch outgrew driver memory, the job would
  fail with an out-of-memory error and stop. Nothing would be double-counted, but the numbers
  would go stale and the freshness alert would fire. The fix is `KK_MAX_FILES` (a smaller cap
  per batch) or Alternative B.
- **What would make me revisit this:** The load test showing collect time as the bottleneck
  before freshness breaks, folder listing approaching a few seconds, or volume growth past the
  point in ADR-004.

## What this survives

- A job killed at any point before COMMIT: PostgreSQL rolls back, and Spark replays the batch.
- A job killed after COMMIT but before Spark's own commit: the replay finds its batch already
  claimed and does nothing (ADR-002).
- PostgreSQL restarting mid-batch: the transaction fails, foreachBatch raises an error, the query
  stops, and the restarted job replays the batch.
- Restarts and tripled volume, as far as cadence goes: the trigger is configuration, not state
  (`load_test_report.md`).
- It does **not** survive losing the database itself. That is a backup question outside this lab.
