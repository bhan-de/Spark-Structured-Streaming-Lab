# Runbook: Kloud Kart live shopper numbers

For whoever is on call. You do not need to have read the code. Every command is run from the
project folder (the one holding `docker-compose.yml`) on the machine that runs the containers.
Commands that need the database read its password from `.env` into your shell first. **Never
type the password on a command line, and never paste it anywhere.**

```bash
set -a; . ./.env; set +a        # loads PGHOST, PGUSER, PGPASSWORD... into this shell only
```

## 1. What is running, in one paragraph

The storefront drops a CSV file into `landing/` every few seconds. A Spark streaming job
(`jobs/stream_events.py`) picks up each new file within about 5 seconds and applies it to
PostgreSQL in **one transaction per batch**. That transaction writes the events to `kk.events`,
updates the scoreboard in `kk.scoreboard`, keeps bad lines in `kk.quarantine` and logs each
file in `kk.file_log`. Spark remembers which files it has done in `checkpoints/events_v1/`. A
separate process (`jobs/freshness_monitor.py`) emails the on-call inbox when landed files stop
becoming queryable within 30 seconds.

**Every write is duplicate-safe.** An event already in the database is refused by its
`event_id`, and the scoreboard only moves by events that were new. Re-running anything in this
runbook cannot double a number. The worst a mistake here can do is make the numbers late.

## 2. Start

```bash
docker compose up -d                                   # database + Spark container
docker compose --profile alerts up -d                  # mail catcher (alerts inbox), UI on :8025
docker compose exec -d spark bash /opt/kloudkart/jobs/run_stream.sh
docker compose exec -d spark python3 /opt/kloudkart/jobs/freshness_monitor.py
```

The job creates its tables itself on first start. Within 30 seconds you should see a
`query_started` line in the job log:

```bash
tail -n 3 checkpoints/logs/events_v1.jsonl
```

`events_v1` is the stream's name (`KK_STREAM_NAME`). After a checkpoint switch-over (section 7)
the log is named after the new stream, for example `events_v2.jsonl`. Every command below that
names `events_v1` means "the stream that is running now".

## 3. Check: healthy, stuck, or dead?

| Check | Command | Healthy |
|---|---|---|
| Job process alive | `docker compose exec spark pgrep -f stream_events.py` | prints a process id |
| Monitor alive | `docker compose exec spark pgrep -f freshness_monitor.py` | prints a process id |
| Batches committing | `tail -n 5 checkpoints/logs/events_v1.jsonl` | `batch_committed` lines, newest under ~10 s old while the feed runs |
| Freshness right now | `psql -c "select * from kk.freshness"` | `last_file_latency_s` under 30 |
| Files waiting | `ls landing \| wc -l` vs `psql -tc "select count(distinct source_file) from kk.file_log"` | equal, or a handful apart |

- **Healthy:** new `batch_committed` lines keep appearing, and latency is under 30 s.
- **Stuck:** the process is alive, but no new `batch_committed` line appears for over a minute
  while files are landing. Look at the end of `checkpoints/logs/events_v1.driver.log` for an
  error or a very long batch.
- **Dead:** `pgrep` prints nothing. The last lines of `events_v1.driver.log` say why.
  `query_failed` lines in the `.jsonl` carry the error.

## 4. Stop

- **Clean stop:** `touch checkpoints/STOP_events_v1`. Within ~2 s the job stops its query and
  exits, logging `query_stopped`. A batch that was in flight is rolled back and redone on the next
  start. Use this before any planned change.
- **Hard stop:** `docker compose exec spark pkill -f stream_events.py`. This is safe, just less
  tidy: a half-written batch is rolled back and redone on restart (section 6).

## 5. The freshness alert fired ("STALE_NUMBERS")

**Who acts:** the on-call engineer for the pipeline. **Who is told:** Nana's analyst, if it is
not resolved in 15 minutes during a promotion (the scoreboard is lagging, not wrong).

First response, in order:

1. **Is the job alive?** (section 3). If it is dead, **start it** (section 2, third line). It
   resumes from its checkpoint and applies every waiting file exactly once. The alert clears by
   itself 30 seconds after the backlog is gone.
2. **Alive but slow?** Read the last `batch_committed` lines. A growing `total_s` with growing
   `files` means it is falling behind the feed. Check the feed rate
   (`ls landing | wc -l` twice, a minute apart). Above the load-tested limit in
   `load_test_report.md`, the machine is too small for today's traffic: tell Nana's analyst that
   the numbers will lag but stay correct, and keep the job running.
3. **Alive, not slow, but the alert stays?** Look for a file that never got applied:
   `psql -c "select * from kk.file_latency order by landed_at desc limit 5"` and compare with
   `ls -t landing | head`. A file that is in `landing/` but never appears in `kk.file_log` was
   read while incomplete or empty. Run the **sweep** (section 8). It is safe to run at any time.
4. **"FEED_SILENT"** is a different alert: no file has landed for 5 minutes. The pipeline is
   fine; the storefront's feed has stopped. Tell the web team.

Do **not** delete the checkpoint to make the alert go away. It is never the fix for a freshness
alert.

## 6. Drill 1: the job was killed mid-batch

What happened: the transaction for the batch in flight was never committed, so PostgreSQL threw
it away completely. Spark had written that batch's file list to `checkpoints/events_v1/offsets/`
but not to `commits/`. On restart, Spark replays exactly that batch.

1. Confirm it is dead: `docker compose exec spark pgrep -f stream_events.py` prints nothing.
2. Note the time and the last committed batch: `tail -n 2 checkpoints/logs/events_v1.jsonl`.
3. Note the batch that was in flight: `ls checkpoints/events_v1/offsets | sort -n | tail -1`
   against `ls checkpoints/events_v1/commits | sort -n | tail -1`. The offsets number is one
   higher when a batch was in flight.
4. **Do not touch the checkpoint.** Start the job (section 2, third line).
5. Watch for `batch_committed` with the in-flight batch id. If the crash came *after* the database
   commit but before Spark's, you will instead see `batch_skipped_already_applied` for it. Both
   are correct.
6. When the generator has stopped (or at any quiet moment), prove it:
   ```bash
   python3 tools/reconcile.py --landing ./landing --out evidence/reconcile_drill1.md
   ```
   Every line must say `yes`, ending in **PASS**. This compares the files themselves, re-read
   by an independent script, with the events, the scoreboard (every cell), revenue and
   quarantine.

## 7. Drill 2: a scoreboard change the checkpoint can't absorb

Nana asks for a different scoreboard: for example, per device as well as per category, or
15-minute windows. Here is the rule for the checkpoint:

| Kind of change | Old checkpoint |
|---|---|
| Only the SQL in `jobs/sql/010_apply_batch.sql` changes (the scoreboard lives in PostgreSQL) | **Keep it.** Spark's query is the same. |
| The Spark query itself changes: a new grouping or stateful step in `kk_parse.py` / `stream_events.py`, a different source or schema | **Retire it, never reuse it.** Start the new query under a **new name** (`KK_STREAM_NAME=events_v2`), which gives it a new checkpoint folder. |

Either way, **history is rebuilt from `kk.events`, not from the files**. `kk.events` holds every
event exactly once.

Steps (the "ship it deliberately" procedure):

1. Write the new table and its rebuild as one SQL file. It goes in `jobs/sql/`, for example
   `020_scoreboard_v2.sql`: `CREATE TABLE kk.scoreboard_v2 …`, plus the `INSERT … SELECT … FROM kk.events GROUP BY …`
   that fills it from history.
2. Change `010_apply_batch.sql` so its `board` step writes `kk.scoreboard_v2` with the new grouping.
   If the Spark query changed too, make that change.
3. **Stop the job cleanly:** `touch checkpoints/STOP_events_v1`, and wait for `query_stopped` in the log.
4. Rebuild, in one transaction, while nothing writes:
   `psql -v ON_ERROR_STOP=1 -1 -f jobs/sql/020_scoreboard_v2.sql`. The new table now matches
   `kk.events` exactly, up to the last committed batch.
5. Start the new job. If only the SQL changed: section 2 as usual. If the Spark query changed:
   `docker compose exec -d -e KK_STREAM_NAME=events_v2 spark bash /opt/kloudkart/jobs/run_stream.sh`.
   A new checkpoint starts with no memory of which files were done, so it re-reads every file in
   `landing/`. **That is safe:** every event already in `kk.events` is refused, so the new
   scoreboard moves only for events that are truly new. Expect one large first batch.
6. Prove the switch-over: `python3 tools/reconcile.py --landing ./landing --board kk.scoreboard_v2 --by-device --out evidence/reconcile_drill2.md`
   (the reconciliation regroups the files the new way). Also check that `kk.scoreboard_v2`
   equals a `GROUP BY` over `kk.events`.
7. Point the views at the new table and keep the old one for a day as a fallback. Then move
   `checkpoints/events_v1` to `checkpoints/retired/` (keep it, do not delete it, for a week).

**Rehearsed on 19 Dec 2026 (run 3, live feed running; Spark container 2 CPU / 4 GB):** a
per-device scoreboard, with a new checkpoint (`events_v2`), as if the Spark query had changed.
The job was down for **7 seconds** (clean stop 23:26:39, rebuild of 56 cells from 10,943 events
in one transaction 23:26:45, new query 23:26:46), so the freshness alert did not fire. The new
checkpoint's first batch re-read all 144 files: 11,060 rows refused as already stored, 349 new
rows (files that landed during the stop) inserted. At the end of the feed, the per-device
scoreboard matched the files and `kk.events` in every cell (31,158 events, revenue to the
pesewa), and the old scoreboard stayed frozen at 10,943. Evidence:
`evidence/drill2_rehearsal.md`.

### When is it safe to delete a checkpoint?

- **Safe for the numbers, always:** our writes are duplicate-safe, so a lost checkpoint costs
  time (re-reading `landing/`), never correctness. That is the guarantee, and
  `evidence/reconcile_*.md` proves it.
- **Still don't, unless the query changed.** Deleting it while the job runs corrupts the run.
  Deleting it to "fix" an alert hides the real problem. Move a retired checkpoint aside; don't
  delete it until the new one has run cleanly for a day.

## 8. Sweep: apply any file that was missed

If a file was read while still being written, or a file was otherwise skipped:

```bash
docker compose exec -e KK_STREAM_NAME=sweep_$(date +%Y%m%d%H%M) -e KK_AVAILABLE_NOW=1 \
    spark bash /opt/kloudkart/jobs/run_stream.sh
```

It reads every file in `landing/` once with its own new checkpoint, applies only rows that
aren't there yet, and exits. It is safe beside the running job.

## 9. Re-upload of an afternoon's files (last month's outage)

Nothing to do. Re-uploaded files get new names, so Spark reads them. Every event in them is
already in `kk.events`, so the database refuses it and the scoreboard does not move. The job
log shows these batches with `inserted: 0`. If you want proof, run the reconciliation (section 6, step 6).

## 10. Escalation

| Symptom | Owner | First action |
|---|---|---|
| STALE_NUMBERS | pipeline on-call | Section 5 |
| FEED_SILENT | web team (storefront feed) | Confirm with them; nothing to fix in the pipeline |
| Reconciliation FAIL | pipeline owner | Stop the job (section 4). Keep `landing/` and the checkpoint as they are. Open a post-mortem (`postmortem.md` template) |
| Database down | platform/IT | Restart the `db` container; the job fails and needs a restart (section 2) once the database is back |
