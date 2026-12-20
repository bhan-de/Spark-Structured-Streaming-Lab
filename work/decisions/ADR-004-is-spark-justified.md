# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 19-12-2026
- **Decision owner:** Bright Hanyabui
## Context

Nana has heard that Spark is for "big data" and asks, fairly, whether Kloud Kart has any. A
developer favours polling the folder; someone floated Kafka. The answer has to come from our
own measurements (`load_test_report.md`), not from Spark's reputation.

The volume, measured and stated:

| | Events/s |
|---|---:|
| Normal feed, as delivered | 26.4 |
| Kloud Kart's stated 4,000 orders/day (≈ 142,000 events/day), average / flash-sale peak | 1.6 / ≈ 21 |
| **Design point: tripled, with a flash sale on top (simulator reading)** | **≈ 160** |

To give the simpler design a fair hearing, I **built it** (`jobs/simple_poller.py`): one Python
process that polls the folder every 5 s and writes through the **same** rules, the **same** SQL,
the same key, sentinel and scoreboard. Then I load-tested both on the same pinned container
(2 CPUs, 4 GB):

| | Spark Structured Streaming | One Python process |
|---|---|---|
| p95 at today's feed (≈ 50 ev/s step) | 5.05 s | 4.78 s |
| p95 at tripled + flash sale (160 ev/s) | 5.20 s | 4.87 s |
| Memory at 160 ev/s | 1,251 MB | **75 MB** |
| CPU at 160 ev/s (peak) | 96% of a core | **3%** |
| Highest rate still fresh | 7,500 ev/s (p95 14.2 s) | **20,000 ev/s (p95 8.8 s)** |
| Breaks at | 10,000 ev/s (p95 40–65 s) | 30,000 ev/s (p95 37 s) |
| Start-up, restart to first committed batch | 11 s (drill 1: restart 21:32:38, batch 21:32:49) | about 1 s |
| Headroom over the design point | 47× | 125× |

## Decision

**No. At Kloud Kart's volume, Spark is not justified on performance or cost.** The simpler
design meets every target with more headroom, on a sixteenth of the memory and a fraction of a
core. Kloud Kart's busiest realistic moment in a year's time is about 160 events a second; one
ordinary Python process handles over a hundred times that on this hardware.

What I recommend doing with that verdict:

- **For the trial,** run the Spark job as delivered. It is the brief's required pipeline, it is
  proven against the drills, and it already fits on one ordinary machine at no extra cost.
  Spark's main costs here are memory and complexity, not money.
- **After the trial,** if no message queue is planned within the year, switch production to
  the simple poller, using the same SQL and the same reconciliation. It is already built and
  load-tested, so the switch is a configuration change in the runbook, not a rewrite.
  Revisit at the first sign in the "flip" list below.

### What would a simpler design need?

| Volume | What a simpler design needs | Measured headroom |
|---|---|---|
| Today (≈ 26 ev/s, simulator) | One Python process, 1 core, ~60 MB. Polling every 5 s, not every minute: a 60-s poll fails the 30-s target by design (ADR-001) | ~750× |
| Tripled + flash sale (≈ 160 ev/s) | The same process, at 3% of a core and 75 MB | 125× |

### What Spark buys here, and what it costs

- **Buys:** (1) A queue swap that changes one block of code: Spark's Kafka reader keeps its
  position in the checkpoint (stretch record). The poller would need a Kafka client and
  offset-handling code written and tested. (2) Checkpoint semantics proven by two drills, and
  `availableNow` for sweeps and rebuilds. (3) Parsing that spreads over every core it is given,
  and a path to a multi-machine cluster if Kloud Kart were ever 100× bigger.
- **Costs:** ~1.2–2.2 GB of memory instead of ~0.1 GB. A JVM and an ~11-second start, so a restart
  after Drill 1 takes about 10 s longer. More moving parts for the on-call to understand. And on 2
  cores it is the **slower** of the two: its per-batch overhead (planning, file index, moving
  rows from the JVM into Python on the driver) outweighs its parallelism at this size.

### The volume at which the answer flips

Spark becomes the right choice when **one process on one machine is no longer enough**. On
this hardware, that means:

1. **Sustained volume above ~20,000 events/s**, where the single Python process saturates its
   core (it broke at 30,000). That is ~750× today's feed, ~125× the tripled flash-sale peak, and
   ~12,000× Kloud Kart's stated average. At that point the answer is "Spark on more than one
   machine", because Spark on these same 2 cores broke earlier.
2. **Or heavier work per event**, such as joining every event against large history, windows
   kept over hours, or sessionisation across a day. That moves the cost from the database into
   the stream processor, where Spark's parallelism and state store earn their keep.
3. **Or a partitioned queue whose partitions must be read in parallel** at high volume (stretch record).

None of these is in sight: tripling in a year puts Kloud Kart at under 1% of the first threshold.

## Alternatives considered

### Alternative A: The developer's 60-second poll

- **How it would work:** cron or a loop, once a minute.
- **Why it is attractive:** Simplest of all.
- **Why rejected:** A file landing just after a poll waits up to 60 s, so the 30-s target fails
  by construction. The same code polling every 5 s passes. The developer was right about the
  engine and wrong about the interval.

### Alternative B: Spark, as delivered, for good

- **Why not my long-run recommendation:** It pays 16× the memory for capacity Kloud Kart will
  not use, and makes every restart and incident slower to handle.

### Alternative C: Kafka now

- **Why rejected:** A broker to run and secure, for a volume a folder handles with a 125×
  margin. The stretch record dates the decision.

## Consequences

- **What this buys:** A plain answer for Nana, measured on her kind of hardware. "No, you don't
  have big data, and here is the system sized for what you do have, with a hundredfold margin."
- **What this costs:** Two engines to keep in step during the trial. Both share the rules
  (`kk_rules.py`) and the SQL (`010_apply_batch.sql`), so the only duplicated code is parsing,
  and the reconciliation checks it on every run.
- **What it costs the client if I am wrong:** If volume grew 100× unexpectedly, the poller
  would lag. The freshness alert would say so, nothing would be lost, and the Spark job is
  ready to take over.
- **What would make me revisit this:** Any item on the flip list. Or a decision to adopt a
  queue (then Spark's Kafka reader tips the balance back towards Spark).

## What this survives

Tripling (125× margin with the poller, 47× with Spark). A flash sale on top (both measured at
160 ev/s with p95 ≈ 5 s). A swap to a queue: easier with Spark, possible with the poller, at a
cost (stretch record).
