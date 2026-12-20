# Kloud Kart live shopper events (Module 5B)

A Spark Structured Streaming pipeline that picks up the storefront's CSV micro-batches as they
land and makes them queryable in PostgreSQL within seconds. Every write is duplicate-safe, for
raw events and the scoreboard alike. Every number comes from a real run on the provided
containers (Spark pinned to 2 CPUs / 4 GB).

## Run it from nothing but the feed and `.env`

```bash
cp .env.example .env
sed -i 's/\r$//' .env                 # .env.example ships with Windows line endings (data_findings F-17)
# put one long random password in BOTH POSTGRES_PASSWORD= and PGPASSWORD= in .env (never commit .env)
docker compose up -d --build
docker compose --profile alerts up -d                                   # alert inbox: http://localhost:8025
docker compose exec -d spark bash /opt/kloudkart/jobs/run_stream.sh     # the streaming job (creates its tables)
docker compose exec -d spark bash -c 'python3 /opt/kloudkart/jobs/freshness_monitor.py >> /opt/kloudkart/checkpoints/logs/monitor.log 2>&1'
python3 event_generator.py --cohort cohort_1 --out ./landing            # the feed, on the host
```

Then query it (password loaded from `.env` into this shell only, never typed):

```bash
set -a; . ./.env; set +a
psql -c "select * from kk.scoreboard_today"      # or: docker compose exec db psql -U kloudkart -d kloudkart
psql -c "select * from kk.cart_watch"            # the improvement
```

Prove it (needs `pip install "psycopg[binary]"` on the host, or run inside the Spark container):

```bash
python3 tools/reconcile.py --landing ./landing --out evidence/reconcile_mine.md
python3 event_generator.py --replay ./landing --out ./landing   # last month's re-upload; then reconcile again
```

Stretch, the same job reading a queue instead of the folder (`decisions/STRETCH-folder-to-queue.md`):

```bash
docker compose --profile kafka up -d
docker compose exec redpanda rpk topic create shopper-events -p 3
docker compose exec -d -e KK_SOURCE=kafka -e KK_STREAM_NAME=kafka_v1 spark bash /opt/kloudkart/jobs/run_stream.sh
python3 event_generator.py --cohort cohort_1 --sink kafka --bootstrap localhost:19092 --minutes 10
python3 tools/topic_to_files.py --out /tmp/topic_dump      # an independent copy of the topic as files
python3 tools/reconcile.py --landing /tmp/topic_dump --out evidence/reconcile_kafka_mine.md
```

## What is where

| Path | What |
|---|---|
| `data_findings.md` | Deliverable 1: every problem in the feed, reconciled and ranked |
| `jobs/stream_events.py`, `jobs/kk_parse.py`, `jobs/kk_rules.py`, `jobs/kk_sink.py`, `jobs/run_stream.sh` | Deliverable 2: the streaming job |
| `jobs/sql/` | Deliverable 2: SQL for every table it writes (`001`), views (`002`, `003`), the per-batch write (`010`), and the drill-2 rehearsal (`011`, `020`) |
| `decisions/ADR-001` … `ADR-003` | Deliverable 3: writing to PostgreSQL (with the 5-second cadence), duplicate safety, late data |
| `latency_report.md` | Deliverable 3: measured landed-to-queryable time |
| `load_test_report.md`, `decisions/ADR-004-is-spark-justified.md` | Deliverable 4 |
| `jobs/freshness_monitor.py`, `freshness_alert.md` | Deliverable 5 |
| `runbook.md`, `postmortem.md` | Deliverable 6 (drill rehearsals: `evidence/drill1_rehearsal_timeline.txt`, `evidence/drill2_rehearsal.md`) |
| `client_memo.md` | Deliverable 7 |
| `improvement.md`, `jobs/sql/003_cart_watch.sql` | Deliverable 8 |
| `decisions/STRETCH-folder-to-queue.md` | Stretch: the queue swap and its dated recommendation |
| `jobs/simple_poller.py` | The simpler, non-Spark design, built for the load-test comparison |
| `tools/` | Profiler, reconciliation, latency probe, load test, topic dump (run on the host) |
| `evidence/` | Outputs of the real runs: reconciliations, latency CSVs, alert emails, load-test results |

`event_generator.py`, `docker-compose.yml`, `spark/Dockerfile` and `.env.example` are the
lab's provided files, unchanged.

## No passwords anywhere

The only place a password exists is `.env`, which `.gitignore` excludes. Containers get it as
environment variables from Compose. The code connects with an empty connection string, and
psycopg reads `PGHOST`/`PGUSER`/`PGPASSWORD` itself. No password appears in code, SQL, reports,
logs or evidence. To check: `git grep -i -E "password\s*=\s*\S"` finds only the empty
placeholders in `.env.example`.
