# Alert repeat test (run 3, 2026-12-19)

**Question:** while the numbers stay stale, does the alert keep reminding the on-call person,
and does it send one clear "resolved" when the numbers catch up, without flooding the inbox?

**Setup:** Spark container pinned to 2 CPU / 4 GB (4-vCPU Xeon 2.3 GHz host, 15 GB RAM). Live
feed `cohort_1` running (one file every ~3 s). The freshness monitor ran with its normal settings
(limit 30 s, check every 10 s, 2 bad checks to fire, 3 good checks to clear) except the reminder
interval, shortened from 15 minutes to **60 s** (`KK_REMIND_S=60`) so the test fits in three minutes.

**What was done:** the job was stopped cleanly at 23:22:40 and restarted at 23:25:30. Files kept
landing the whole time.

| Time (UTC) | State | Message (from `kk.alert_log` and the alerts inbox) |
|---|---|---|
| 23:19:40 | FIRING `FEED_SILENT` | no file has landed for over 300 s: the storefront feed has stopped (owner: web team) |
| 23:19:50 | RESOLVED `FEED_SILENT` | files are landing again |
| 23:22:40 | (job stopped) | |
| **23:23:31** | **FIRING** `STALE_NUMBERS` | oldest file not yet queryable has waited 49 s (limit 30 s); 17 files waiting |
| **23:24:31** | **REMINDER** | waited 109 s; 37 files waiting |
| **23:25:31** | **REMINDER** | waited 169 s; 57 files waiting |
| 23:25:30 | (job restarted) | |
| **23:26:11** | **RESOLVED** | every landed file is queryable again (lag 0 s) |

The first two rows were not planned. The monitor was started a few seconds before the feed, so
it saw an empty landing folder and correctly reported the feed itself as silent, then cleared as
soon as the first file landed. That is the second alert (`FEED_SILENT`) working on a real run.

## Result

- **Fired** 51 s after the stop (the oldest waiting file was 49 s old; the 30 s limit plus two
  confirming checks 10 s apart).
- **Reminded** once a minute while stale, each reminder with the growing wait and backlog, so
  the reader can see it getting worse rather than a copy of the first email.
- **Cleared** 41 s after the restart: three good checks in a row, then one RESOLVED.
- **Four emails** for about three minutes of stale numbers. With the normal 15-minute reminder,
  the same outage would send exactly two (FIRING and RESOLVED).
- The drill-2 switch-over seven seconds later (stop at 23:26:39, new query at 23:26:46) did **not**
  fire: no file waited past 30 s. A planned, short stop does not page anyone.

Every email carries the first-response steps from the runbook (see one reminder in
`alert_emails_run3.json`).

**Raw evidence:** `alert_log_run3.txt` (the table), `alert_emails_run3.json` (the inbox, as the
mail catcher's API returns it), `alert_reminder_timeline.txt` (stop and restart times).
