# Load test report: how far the pipeline goes before freshness breaks

## Target

Every landed file queryable within **30 s** (p95, with nothing left unapplied). That has to
hold at today's volume, at tripled volume, and at tripled volume with a flash sale on top.
Then keep going until freshness breaks or the generator can't keep up.

**Result.** The Spark job stays fresh up to **7,500 events/s** and breaks by **10,000 events/s**.
The simpler plain-Python design (same rules, same SQL, same guarantees) stays fresh up to
**20,000 events/s** and breaks by **30,000 events/s**. The normal feed delivers **26.4 events/s**.
Tripled with a flash sale, it is about **160 events/s**. Both designs meet the target there with
p95 ≈ 5 s and room to spare: Spark 47×, the poller 125×. The generator reached every rate asked
of it, up to 30,000 events/s, so it was never the limit.

## Method

- **Hardware / container spec:** Both engines ran inside the provided Spark container, pinned to
  **2 CPUs and 4 GB** (cgroup checked: quota 200000/100000, limit 4,294,967,296 bytes), on a
  4-vCPU Intel Xeon @ 2.30 GHz Linux host with 15 GB RAM. PostgreSQL 16 ran in its own container
  (not pinned, as shipped). The generator ran on the host, as the brief describes. CPU % is from
  `docker stats` of the Spark container, where 100% means one full core and 200% is the cap.
  Memory is the container's peak.
- **What was timed:** landed-to-queryable for **every file**, measured from outside by
  `tools/latency_probe.py`, exactly as in `latency_report.md`.
- **Steps:** each step starts clean (empty database schema, landing folder and checkpoint),
  runs `event_generator.py --rate N --minutes 3` under its own cohort (`load_N`, so its events
  are new, not duplicates), then waits for the backlog to drain. A step ending in `f` adds
  `--flash-sale` (batches about 2× bigger). "Asked" is `--rate`. "Achieved" is the generator's
  own final line. One run per step, warm (engine already started).
- **The two engines:** `jobs/stream_events.py` (Spark Structured Streaming, `local[2]`, 5 s
  trigger), and `jobs/simple_poller.py` (one Python process polling every 5 s). Both write
  through `kk_sink.apply_batch` and `010_apply_batch.sql`, so the database work is identical.
- **How to reproduce** (it **drops schema `kk`**, so use a test environment):
  ```bash
  set -a; . ./.env; set +a
  python3 tools/load_test.py --engine spark  --rates 50,80,160f,400,1000,2500,5000,7500,10000 --minutes 3 --out evidence/load_spark.csv
  python3 tools/load_test.py --engine poller --rates 50,80,160f,400,1000,2500,5000,10000,15000,20000,30000 --minutes 3 --out evidence/load_poller.csv
  ```

### What the volume actually is

| Reading | Events/s | Source |
|---|---:|---|
| The normal feed, as the simulator delivers it | **26.4** | 31,657 rows in 1,198 s (`evidence/profile_normal.json`) |
| Kloud Kart's stated 4,000 orders a day, at the feed's 2.8% purchase share | 1.6 average | ≈ 142,000 events/day |
| …with a flash sale (a day's traffic doubled into a 2-hour window) | ≈ 21 peak | +142,000 events in 7,200 s |
| Tripled, with a flash sale (business reading) | ≈ 64 peak | 3 × the above |
| **Tripled, with a flash sale (simulator reading: 3 × 26.4 × ~2)** | **≈ 160** | the `160f` step |

I size against the higher, simulator-based reading. The simulator's purchase rate is about 16×
the stated order count (data_findings, "Could not verify").

## Results

### Spark Structured Streaming (`evidence/load_spark.csv`, `evidence/load_spark_cap5000.csv`)

| Step | Asked (ev/s) | Achieved (ev/s) | Rows | Median | p95 | Worst | Max backlog (files) | CPU peak | Memory peak | Target met? |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| ≈2× today | 50 | 50 | 9,113 | 2.90 s | 5.05 s | 5.58 s | 4 | 97% | 1,222 MB | Yes |
| 3× today | 80 | 80 | 14,444 | 2.89 s | 5.00 s | 6.55 s | 6 | 185% | 1,252 MB | Yes |
| **3× + flash sale** | **160** | **160** | 28,818 | **3.03 s** | **5.20 s** | 5.41 s | 6 | 96% | 1,251 MB | **Yes** |
| | 400 | 400 | 72,029 | 3.12 s | 5.32 s | 5.97 s | 29 | 116% | 1,362 MB | Yes |
| | 1,000 | 1,000 | 180,034 | 3.68 s | 6.03 s | 10.49 s | 85 | 192% | 1,249 MB | Yes |
| | 2,500 | 2,500 | 450,005 | 4.47 s | 6.75 s | 10.35 s | 222 | 208% | 1,278 MB | Yes |
| | 5,000 | 5,000 | 900,080 | 5.89 s | 8.53 s | 12.07 s | 486 | 200% | 1,295 MB | Yes |
| | 7,500 | 7,500 | 1,350,040 | 11.63 s | 14.23 s | 15.84 s | 1,366 | 205% | 1,390 MB | Yes |
| **breaks** | 10,000 | 10,000 | 1,800,065 | 40.64 s | **65.19 s** | 68.19 s | 6,126 | 207% | 1,460 MB | **No** |
| re-test, cap 5,000 files | 10,000 | 10,000 | 1,800,065 | 28.68 s | **39.83 s** | 42.88 s | 5,062 | 204% | 2,217 MB | **No** |

### The simpler design: one Python process (`evidence/load_poller.csv`)

| Step | Asked (ev/s) | Achieved (ev/s) | Rows | Median | p95 | Worst | Max backlog (files) | CPU peak | Memory peak | Target met? |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| ≈2× today | 50 | 50 | 9,113 | 2.62 s | 4.78 s | 5.10 s | 4 | 2% | 56 MB | Yes |
| 3× today | 80 | 80 | 14,444 | 2.50 s | 4.80 s | 5.11 s | 5 | 2% | 73 MB | Yes |
| **3× + flash sale** | **160** | **160** | 28,818 | **2.85 s** | **4.87 s** | 5.18 s | 6 | 3% | 75 MB | **Yes** |
| | 400 | 400 | 72,029 | 2.70 s | 4.96 s | 5.31 s | 26 | 7% | 78 MB | Yes |
| | 1,000 | 1,000 | 180,034 | 2.83 s | 5.09 s | 5.47 s | 63 | 17% | 84 MB | Yes |
| | 2,500 | 2,500 | 450,005 | 3.08 s | 5.33 s | 5.73 s | 164 | 36% | 100 MB | Yes |
| | 5,000 | 5,000 | 900,080 | 3.58 s | 5.83 s | 6.45 s | 358 | 56% | 122 MB | Yes |
| | 10,000 | 10,000 | 1,800,065 | 4.47 s | 6.72 s | 7.17 s | 836 | 99% | 154 MB | Yes |
| | 15,000 | 15,000 | 2,700,056 | 5.45 s | 7.72 s | 8.54 s | 1,419 | 100% | 206 MB | Yes |
| | 20,000 | 20,000 | 3,600,080 | 6.46 s | 8.75 s | 9.58 s | 2,061 | 102% | 258 MB | Yes |
| **breaks** | 30,000 | 30,000 | 5,400,004 | 18.91 s | **37.09 s** | 42.30 s | 13,346 | 102% | 1,148 MB | **No** |

In every step of both tables, every file was eventually applied (`never_applied = 0`). A broken
step means late numbers, never lost ones.

## Before / after

| Setting | Before | After | Change |
|---|---|---|---|
| Spark `maxFilesPerTrigger` | 500 files | 5,000 files (re-test at 10,000 ev/s) | p95 65 s → 40 s. At 500 files (~40,000 rows) per 5-s trigger, the cap alone limits Spark to ~8,000 ev/s. The job log showed every batch at exactly 500 files and finishing in 2.2 s, then waiting for the next tick. Raising the cap moved the limit to the 2 CPUs themselves (204%), so 10,000 ev/s still breaks. The default stays 500: it bounds driver memory at today's volumes with 47× headroom. |

## Caveats

- **Why the simple design is faster here.** Both engines do the same database work. Spark adds
  planning, a JVM, a folder listing through its file index, and, in my design (ADR-001),
  converting each batch's rows from the JVM into Python objects on the driver. At these volumes
  that overhead costs more than Spark's parallelism gains on 2 cores. A Spark design that writes
  from the executors in parallel (ADR-001 alternative B) would raise Spark's limit. On one
  2-CPU machine, PostgreSQL's single connection would soon become the shared limit for both.
- **The poller uses one core.** It saturated at 100% from 10,000 ev/s. It has no way to use the
  second core without being redesigned.
- **3-minute steps.** That is long enough to see a backlog grow or drain at each rate, but not
  hours of growth. At the breaking steps the backlog was still climbing when the generator
  stopped.
- **The folder only grows.** Each step started with an empty folder. A full day at today's rate
  is ~28,800 files, a size these steps passed through (up to 66,804 files in the 30,000 ev/s step),
  so listing cost at a day's size is inside these numbers.
- **Unpinned PostgreSQL and a host-side generator.** Both share the host's 4 vCPUs with the
  pinned container, as they would on the lab machine.
- **`files_measured` is a few files short of `files` in some steps.** The probe ignores files
  already present when it starts, so a step's first file or two are not timed. Every file was
  still applied.
