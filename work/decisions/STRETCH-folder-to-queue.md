# Stretch decision record: swap the landing folder for a message queue?

- **Status:** Accepted
- **Date:** 19-12-2026
- **Decision owner:** Bright Hanyabui

## Context

Someone at Kloud Kart floated Kafka. The stretch goal asks for the swap to be built, run and
judged on offsets, consumer groups, partitions and retention. I built it rather than argued it:

- **What changed:** one block in `jobs/stream_events.py` (`KK_SOURCE=kafka`). The job reads the
  topic `shopper-events` (3 partitions, on a single Redpanda broker speaking the Kafka protocol,
  pinned to 1 CPU / 1.5 GB). Each message is one CSV row; the `batch_file` header becomes
  `source_file` and the broker's timestamp becomes `landed_at`. Parsing, the SQL, the key, the
  sentinel and the scoreboard are unchanged.
- **One SQL change:** a batch's messages can now be split over two micro-batches, so the per-file
  log adds the second part to the first instead of ignoring it
  (`ON CONFLICT … DO UPDATE` in `010_apply_batch.sql`; a folder file never splits, so folder runs
  are unaffected).
- **An independent check:** `tools/topic_to_files.py` reads the topic with a plain client (no
  Spark, no consumer group) and writes it back as batch files, so the same `reconcile.py` can
  judge the queue run.

The run (19 Dec 2026, 23:42–23:57 UTC; Spark container 2 CPU / 4 GB, 4-vCPU Xeon 2.3 GHz host,
15 GB RAM): generator `--sink kafka`, `cohort_1`, 10 minutes, 200 batches, 15,639 messages.
Evidence: `evidence/kafka/`, `evidence/reconcile_kafka.md`.

| Test | Result |
|---|---|
| Same feed as folder mode? | Yes: the 15,456 event ids on the topic are exactly the ids in the first 200 files of the folder run 3 (same cohort) |
| Reconciliation, after the crash below | **PASS** on all 11 checks: 15,369 unique events, 442 purchases, every scoreboard cell and revenue cell, 88 distinct bad lines, 200 batches, 15,639 rows |
| Crash inside a batch's transaction (23:45:17) | Spark had written its plan for batch 26 (offsets p0 1182, p1 1127, p2 1083) but not its commit; PostgreSQL rolled back. Restart at 23:46:06 re-ran batch 26 over **exactly those offsets** (112 rows), then caught up 21 batches in one micro-batch |
| Re-publish the last half (100 batches, 7,743 messages) | **0 inserted**, 7,699 refused as duplicates, 44 bad lines re-seen; scoreboard byte-for-byte identical before and after |
| Landed (broker time) to queryable, 170 batches outside the crash | median 3.6 s, p95 6.1 s, max 6.1 s (folder run 3: median 3.1 s, p95 5.2 s) |
| Worst wait during the 50 s outage | 63.5 s (30 batches), as expected while the job was down |
| Memory | broker 250 MB on top of the 1.2 GB Spark container |

### Offsets, consumer groups, partitions, retention: what the run showed

- **Offsets.** The job's position in each partition lives in **Spark's checkpoint**
  (`offsets/26` above), not in the broker. That is why a restart is exactly-once with our
  sentinel: Spark replays the planned range, and the database refuses what it already has.
- **Consumer groups.** `rpk group list` was **empty** during the run: Spark's source does not
  commit offsets to a consumer group. A second application (a fraud check, say) would read the
  same topic independently under its own group or checkpoint, without disturbing ours. That is
  the one capability the folder cannot offer cleanly.
- **Partitions.** The generator keys messages by `session_id`, so one shopper's events stay in
  order within one partition, while batches spread over all three. Order across partitions is
  not kept, which is harmless here: the database's rule (earliest-written copy wins, by the
  batch name stamp) does not depend on arrival order (ADR-002, ADR-003). Three partitions let
  up to three readers share the work; at 26 events/s one would do.
- **Retention.** The topic keeps messages for **7 days** (`retention.ms` 604,800,000, the
  default). If the job were down longer than that, the oldest unread events would be deleted
  before it read them, and Spark would stop with a data-loss error rather than skip silently.
  The folder has no such clock: files wait until they are read. Seven days is far beyond our
  48-hour day close, so it is safe as long as the freshness alert is answered.

## Decision

**As of 19 December 2026: keep the landing folder for the trial and the fashion sale. Do not
adopt a queue now. Decide again by 6 February 2027**, after the fashion sale, against the
triggers below.

The queue works: the same guarantees held, proven by the same reconciliation. But at Kloud
Kart's volume it adds a broker to run, patch and watch (a fourth always-on service, ~250 MB, one
more thing on the runbook) and buys nothing the folder lacks today. Speed is not the reason:
latency was slightly worse in this test, mostly a heavier read per micro-batch (about 1 s
against 0.05 s).

Adopt the queue when **any** of these becomes true:

1. A second system needs the same live feed (the consumer-group point above).
2. The storefront can publish events directly, which removes the half-written-file risk the
   folder can never fully rule out (memo, "What I could not stand behind").
3. Sustained volume approaches the limits in ADR-004 and the work has to be shared between
   readers (partitions).

## Alternatives

- **A. Adopt the queue now.** Rejected for now: proven, but it adds a service and on-call work
  for no gain at this volume, five weeks before the sale.
- **B. Folder for the trial, dated review (chosen).** The queue code stays in the repo, tested,
  behind one setting, so adopting it later is a configuration change plus a broker.
- **C. Never.** Rejected: triggers 1 and 2 are plausible within the year.

## Consequences

- The trial runs on the simpler, already-proven folder pipeline.
- The queue path is built and tested, so the February decision starts from evidence, not from
  zero.
- If a queue is adopted, the freshness alert must change: "oldest waiting file" becomes
  consumer lag (newest offset on the topic minus the job's offset, in seconds). Not built.
- The 7-day retention becomes a new failure mode to put in the runbook if adopted.

## What this survives

- **A crash mid-batch:** shown above, replayed over the same offsets, PASS.
- **A re-sent afternoon:** shown above, 0 inserted, scoreboard identical.
- **Out-of-order arrival across partitions:** the earliest-written rule ignores arrival order.
- **Not covered:** a broker outage (single node here; producers would fail, not queue), and
  retention expiry (not tested; reasoned from the setting).
