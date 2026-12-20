# ADR-002: Make every event count once by its `event_id`, move the scoreboard only by rows that were really new, and record each batch once per checkpoint

- **Status:** Accepted
- **Date:** 19-12-2026
- **Decision owner:** Bright Hanyabui

## Context

Nana's sharpest requirement: "a day's purchases must match Finance exactly, nothing counted
twice". She wants a plain yes or no, covering raw events **and** the scoreboard. Duplicates
reach us in four different ways, and each needs a defence:

| Way in | Example | Who sees it as new |
|---|---|---|
| Duplicate rows inside a file | 230 exact copies (data_findings F-02a) | Spark, in one batch |
| An old id re-sent later, with different content | 101 rows (F-02b) | Spark, in a later batch |
| A whole afternoon re-uploaded under new file names | the outage; `event_generator.py --replay` | Spark: new files, **new batch ids** |
| The same batch replayed after a crash | Drill 1 | Spark: **same batch id** |

The Learning Path (17.1) measured the trap: a key on the raw table alone keeps the raw events
right, but **doubles the scoreboard** if the scoreboard is counted from the rows that *arrived*.

## Decision

Two protections, each against what the other can't see:

1. **The business key: `event_id`**, enforced as the primary key of `kk.events`. Every insert
   is `ON CONFLICT (event_id) DO NOTHING RETURNING …`. The scoreboard, the per-file statistics
   and revenue are computed **only from the rows that `RETURNING` hands back**, in the same SQL
   statement (`jobs/sql/010_apply_batch.sql`, step `insert_events`). An event already stored
   moves nothing. The same goes for duplicates inside one batch (`DISTINCT ON`, first copy
   wins), a re-sent id and a re-uploaded file.
2. **The batch sentinel: `(stream_id, batch_id)`** in `kk.processed_batches`, claimed first, in
   the same transaction. A batch Spark replays after a crash finds itself already claimed and
   does nothing. `stream_id` is the query id Spark writes into the checkpoint's own `metadata`
   file. Batch ids restart at 0 in a new checkpoint, and the new checkpoint also brings a new
   `stream_id`, so a new checkpoint's batch 0 can never be mistaken for an old batch 0.

Bad lines get the same treatment. `kk.quarantine` is keyed by a hash of the exact line, so a
re-uploaded bad line raises `times_seen` (a sightings counter) and never adds a second bad row.

### Choosing the key: why `event_id`, and why it can be trusted

The Learning Path calls the choice of key "the most important ADR in 5B". I checked it against
the data before trusting it:

- **Unique when it should be:** across 31,489 accepted rows, every repeated `event_id` is
  either an identical copy (230) or an old id pasted onto a copy of a neighbouring row (101).
  Not one repeat looks like a genuinely different event that happens to share an id.
- **Stable across a re-upload:** `--replay` copies files byte for byte, so the ids are identical.
- **Always present and well-formed:** `^e-[0-9a-f]{13}$`. A row without one is quarantined
  (`bad_event_id`); this feed had none.

## Alternatives considered

### Alternative A: Key on the source file and row number

- **How it would work:** `(source_file, line_no)` as the key.
- **Why it is attractive:** Always unique. It needs no trust in the feed's ids.
- **Why rejected:** A re-upload has **new file names**, so every re-uploaded row would look new
  and the whole afternoon would count twice. This is exactly the outage Nana is afraid of.

### Alternative B: Key on a hash of the row's content

- **How it would work:** `md5(event_time || session_id || product_id || event_type || …)`.
- **Why it is attractive:** It catches the re-upload and exact copies without trusting the id.
- **Why rejected:** Hashing *with* the id keeps the 101 re-sent rows as new, which overcounts.
  Hashing *without* the id would merge two genuine events that look alike, such as a shopper
  viewing the same product twice in a second (the `dd/mm/yyyy HH:mm` timestamps drop seconds,
  which makes this likely). It also drops a real event.

### Alternative C: The sentinel alone (skip any batch id already applied)

- **How it would work:** Only `kk.processed_batches`; plain inserts.
- **Why it is attractive:** One table, one check, and it handles Drill 1.
- **Why rejected:** A re-upload arrives as **new** batches with new ids. In our test, 10
  re-uploaded files arrived as 2 new batches. The sentinel cannot see them; only the key can.

### Alternative D: Spark's own deduplication (`dropDuplicatesWithinWatermark`)

- **How it would work:** Spark keeps the ids it has seen in its state store, for as long as the watermark allows.
- **Why it is attractive:** Duplicates never reach PostgreSQL.
- **Why rejected:** It remembers only as far back as the watermark. The re-uploaded afternoon
  and the 30-hour-late events are further back than any sensible watermark. The memory also
  lives in the checkpoint, so Drill 2 (a new checkpoint) would forget it all. PostgreSQL's key
  remembers forever, and survives any checkpoint change.

### Alternative E: Delta-style `txnAppId` / `txnVersion` write options

- **Why rejected:** They belong to Delta Lake. PostgreSQL's JDBC writer ignores them
  **silently**: a pipeline that looks deduplicated and isn't (Learning Path 16).

## Consequences

- **What this buys:** A plain answer for Nana: **yes, it is duplicate-safe**. A re-uploaded
  afternoon cannot double anything, because every event carries a key the database enforces,
  and the scoreboard only ever moves by events that were new. A replayed batch cannot either,
  because the batch is recorded in the same transaction as its rows. Proven on real runs:
  `evidence/reconcile_run2_after_reupload.md` (re-upload of 200 files, 16,018 rows: 0 added),
  `evidence/reconcile_run2_after_drill1.md` (a batch replayed after a crash) and
  `evidence/reconcile_drill2_rehearsal.md` (a new checkpoint re-read every file: 11,060 refused).
  `evidence/reconcile_run1.md` is the one **FAIL** on record: the out-of-order case that led to
  the earliest-written rule (`evidence/out_of_order_replace_test.md`).
- **A side benefit:** A lost or replaced checkpoint can cost time (Spark re-reads the landing
  folder) but never correctness. This makes Drill 2 safe (runbook.md section 7).
- **What this costs:** One primary-key lookup per row (an index on `event_id`). `kk.events`
  must be kept for as long as a duplicate could arrive. A purge policy must keep at least the
  48-hour close window (ADR-003).
- **What it costs the client if I am wrong:** If the storefront ever reused an id for a new
  event, that event would be silently refused. It would be an undercount, never an overcount,
  and visible as `duplicates` > 0 in `kk.file_log` for files that were not re-uploaded.
- **What would make me revisit this:** The web team saying ids are not globally unique, or
  repeats that differ in time by more than a re-send would explain.

## What this survives

- A whole afternoon re-uploaded under new names: raw events and scoreboard both unchanged (proven).
- A crash before COMMIT: the batch is rolled back and replayed. After COMMIT: the replay is skipped by the sentinel.
- A new or lost checkpoint: everything is re-read, nothing is added twice.
- A swap to a message queue (stretch record): the key travels in the message, so the guarantee does not
  depend on files at all.
