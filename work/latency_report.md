# Landed-to-queryable latency report

## Target

A file's rows must be queryable in PostgreSQL **within 30 seconds of the file landing** in the
folder, shown on a real run. **Result: met.** On the normal feed, every one of 400 files was
queryable within **8.7 s**. The median was **2.7 s** and the 95th percentile **4.9 s**.

## Method

- **Hardware / container spec:** The Spark container from the provided `docker-compose.yml`,
  pinned to **2 CPUs and 4 GB** (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`). The cgroup confirms
  `cpu.cfs_quota_us = 200000` per 100000 period and `memory.limit_in_bytes = 4294967296`. The
  driver has 2 GB and Spark runs `local[2]`. PostgreSQL 16 runs in its own container (not
  pinned, as shipped). The host has 4 vCPU (Intel Xeon @ 2.30 GHz) and 15 GB RAM, on Linux, so
  the landing folder is a native bind mount with no Docker Desktop file-sharing slowdown.
- **What was timed:** From the file's **modification time** (the moment the generator finished
  it, just before its atomic rename into `landing/`) to the moment an **outside observer**
  (`tools/latency_probe.py`, polling every 0.25 s) can see the file's row in `kk.file_log`.
  That row is written in the same transaction as the file's events and scoreboard changes, so
  seeing it means the events are queryable. The probe does not trust the pipeline's clock. The
  pipeline also records its own `committed_at` per file (`kk.file_latency`), and the two agree
  to within the probe's polling interval.
- **Runs:** Two full 20-minute runs of the normal feed (`event_generator.py --cohort cohort_1`,
  one file every ~3 s). Every file is measured, not a sample. Both runs are warm (the job was
  already running when the first file landed). Reported: median, p95, p99 and worst.
- **Pipeline settings:** micro-batch trigger every **5 s** (`KK_TRIGGER`), up to 500 files per
  batch (`KK_MAX_FILES`), one PostgreSQL transaction per batch (ADR-001).
- **How to reproduce:**
  ```bash
  set -a; . ./.env; set +a
  docker compose exec -d spark bash /opt/kloudkart/jobs/run_stream.sh
  python3 tools/latency_probe.py --landing ./landing --csv evidence/latency_mine.csv --label mine --seconds 1230 &
  python3 event_generator.py --cohort cohort_1 --out ./landing
  ```

## Results

| Scenario | Files | Median | p95 | p99 | Worst | Target met? |
|---|---:|---:|---:|---:|---:|---|
| Run 1: normal feed, 20 min (`evidence/latency_normal.csv`) | 400 | 2.69 s | 4.92 s | 5.38 s | 8.65 s | **Yes**, every file |
| Run 2: normal feed + re-upload, steady state (`evidence/latency_run2.csv`) | 580 | 3.02 s | 5.24 s | | 29.1 s | **Yes** |
| Run 2: files that landed while the job was deliberately killed (drill 1 rehearsal) | 20 | | | | 87.2 s | **No, by design.** The job was dead for 65 s; the alert fired and cleared |
| Run 3: normal feed, outside the two planned stops (`evidence/latency_run3.csv`) | 319 | 3.10 s | 5.24 s | | 8.19 s | **Yes** |
| Run 3: files landed during the drill-2 switch-over (7 s stop, new checkpoint) | 7 | | | | 19.4 s | **Yes**, even during the switch-over |
| Run 3: files landed during the 3-minute alert-reminder stop | 75 | | | | 181.5 s | **No, by design** (`evidence/alert_reminder_test.md`) |
| Stretch: queue source instead of the folder, measured inside (broker time to commit; `evidence/kafka/latency.txt`) | 170 | 3.57 s | 6.05 s | | 6.07 s | **Yes** (stretch record) |
| Load test, by rate | see `load_test_report.md` | | | | | holds up to the rate stated there |

Where the time goes on the normal feed:

| Part | Typical | Why |
|---|---:|---|
| Waiting for the next 5-second trigger | 0–5 s (avg 2.5 s) | The cadence chosen; the main component |
| Spark lists the folder, reads and parses the new file(s) | 0.1–0.3 s | `collect_s` in the job log |
| COPY + one transaction in PostgreSQL | 0.02–0.1 s | `total_s − collect_s` |
| Probe polling | 0–0.25 s | Measurement resolution |

A file that lands just after a trigger has fired waits almost the full 5 s for the next one,
then rides a batch of 1–3 files. That is why the worst case on the normal feed is about 5–9 s,
leaving ample margin under 30 s.

## Before / after

| Setting | Before | After | Change |
|---|---|---|---|
| Trigger interval | Spark default (start the next batch immediately) | 5 seconds | The default keeps a CPU busy listing the folder dozens of times a second for a file that arrives every 3 s. 5 s adds ~2.5 s average latency, frees the CPU, and gives far fewer, fuller transactions |
| How a batch reaches PostgreSQL | One `INSERT` per row (Learning Path example) | COPY into staging + one set-based statement | Same guarantee; a handful of round trips per batch instead of one per row (ADR-001) |

## Caveats

- **These are my machine's numbers, at the pinned limits.** The container limits are those of
  the provided compose file. The host is a Linux VM, so the bind-mounted `landing/` is fast. On
  Windows or macOS, Docker Desktop's shared folders are much slower, and listing a growing
  folder gets slower as it grows. The compose file's comment suggests a Docker volume for
  `landing/` there. Re-run the command above on the lab machine; the job's log gives
  `collect_s` per batch to see where any extra time goes.
- **The folder only grows.** Spark lists the whole folder at every trigger. A normal day is
  about 28,800 files. The load test (`load_test_report.md`) measures listing cost at larger
  folder sizes. A nightly archive of applied files (`cleanSource`, or a move to a dated folder)
  keeps the listing small; it is noted as a follow-up in the runbook.
- **"Landed" means the file's modification time.** A file copied in with its old timestamp
  preserved (`cp -p`) looks old and reads as late. I hit this in testing, which is why the
  tests use the generator's own atomic writes.
- **PostgreSQL was not pinned** (as shipped). Its CPU use under load is recorded in the load test.
