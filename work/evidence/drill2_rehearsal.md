# Drill 2 rehearsal: a scoreboard change the checkpoint can't absorb (run 3, 19 Dec 2026)

**Change asked:** the scoreboard per device as well as per category. Treated as the hard case: as
if the Spark query itself had changed, so the old checkpoint was retired and a new query
(`events_v2`, new checkpoint folder) was started. Followed `runbook.md` section 7 step by step.

**Setup:** live feed `cohort_1` running (one file every ~3 s); Spark container pinned to 2 CPU /
4 GB on a 4-vCPU Xeon 2.3 GHz host with 15 GB RAM; PostgreSQL 16 in its own container.

## Timeline (UTC)

| Time | Step | Evidence |
|---|---|---|
| 23:26:39 | Clean stop requested (`STOP_events_v1`) | `drill2_rehearsal_timeline.txt` |
| 23:26:41 | `query_stopped`: last batch 49 committed, 10,943 events stored | same |
| 23:26:45 | `jobs/sql/020_scoreboard_v2.sql` in one transaction: new table rebuilt from `kk.events` (56 cells, total 10,943 = `kk.events` = old scoreboard), Nana's view repointed, switch-over row written | same, `kk.switchovers` |
| 23:26:46 | New query `events_v2` started with the per-device SQL (`011_apply_batch_by_device.sql`) | same |
| ~23:26:50 | First batch: re-read all 144 landed files, 11,471 rows. **11,060 refused as already stored**, 349 new rows inserted (files that landed during the stop), 62 bad lines matched the quarantine | job log |
| 23:27:26 | Old checkpoint moved to `checkpoints/retired/events_v1` (kept, not deleted) | timeline |
| 23:39:40 | Feed ended (400 files) | |
| 23:40:30 | Reconciliation with the per-device grouping: **PASS** | `reconcile_drill2_rehearsal.md` |

## Results

- **Downtime: 7 seconds.** Files that landed during the switch-over waited at most **19.4 s**
  before they were queryable (`latency_run3.csv`), still inside the 30 s target, so the
  freshness alert correctly stayed quiet.
- **Nothing counted twice.** The new checkpoint re-read every file. Every event already stored
  was refused by its key, so the new scoreboard only moved for the 349 truly new rows.
- **Every cell matches.** At the end, `kk.scoreboard_v2` matched the files and a `GROUP BY` over
  `kk.events` in every (day, category, device, type) cell, revenue to the pesewa: 31,158 events,
  880 purchases. `drill2_after_state.txt` has the totals.
- **The old table is a clean fallback.** `kk.scoreboard` stayed frozen at 10,943 events, the
  number recorded in `kk.switchovers` at the rebuild.
- **Nana's view did not change shape.** `kk.scoreboard_today` still shows one row per category;
  it now sums the per-device table.
- Steady-state latency in the rest of run 3 (319 files outside the two planned stops): median
  3.1 s, 95th percentile 5.2 s, max 8.2 s.

## What the real drill should watch for

- The first batch after a new checkpoint is large (every landed file). With a full day of files
  (~29,000 at 3 s each) it would be much bigger than the 144 here. `KK_MAX_FILES` (500) splits it
  into batches, so the catch-up is a few minutes of stale numbers, not a failure. Clearing old
  files from `landing/` into an archive each night keeps this small.
- If the rebuild SQL fails, its single transaction rolls back and the old scoreboard is
  untouched: restart the old job under its old name and checkpoint.
