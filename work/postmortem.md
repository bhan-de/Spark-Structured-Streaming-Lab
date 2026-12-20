# Post-mortem: Drill 1, streaming job killed mid-batch (19 Dec 2026)

*Blameless: it describes what the system allowed to happen, not who did what. Times are Ghana
time (UTC+0, so the same as the UTC in the logs).*

> **Status: rehearsal.** This is the drill I ran myself, unannounced to the job, during a live
> 20-minute feed, using only `runbook.md`. The instructor's own drills will be run against the
> same runbook. If the real Drill 1 differs, this file will be rewritten from its logs, with the
> same headings. Everything below is taken from real logs and real query output.

## Summary

At 21:31:33 the streaming job died in the middle of writing micro-batch 63. Its database
transaction had already inserted the batch's events and updated the scoreboard, but had not
committed. For **65 seconds** no new shopper events became queryable, while the feed kept
landing a file every ~3 s (20 files waited). The freshness alert emailed the on-call **30 s**
after the job died. The job was restarted from the runbook at 21:32:38. It replayed batch 63
and caught up on the waiting files within 13 s, and the alert resolved at 21:33:13.

Nana's numbers were **late for about one minute and never wrong.** The reconciliation against
the feed afterwards matched exactly: 31,158 events, every scoreboard cell, and revenue to the
pesewa.

## Timeline

| Time (UTC) | What happened | Evidence |
|---|---|---|
| 21:31:20 | Last good batch (62) commits: 2 files, 186 new events | `checkpoints/logs/events_v1.jsonl` |
| 21:31:25 | Fault armed: the job is told to die at its next batch's `file_log` step, after events and scoreboard were written inside the open transaction | `evidence/drill1_rehearsal_timeline.txt` |
| 21:31:2x | Batch 63 starts (1 file, 67 rows); events inserted and scoreboard moved, **uncommitted**; process killed (`os._exit`, like `kill -9`) | `events_v1.driver.log` line 112 "FAULT INJECTION at step file_log" |
| 21:31:33 | Job confirmed dead (`pgrep` empty). Checkpoint: `offsets/63` exists, `commits/62` is the last commit, so batch 63 was in flight | timeline file |
| 21:31:33 | PostgreSQL has rolled the transaction back. Query: `select count(*) from kk.processed_batches where batch_id = 63` gives **0** | timeline / psql |
| **21:32:03** | **Detected:** freshness alert FIRING email: "oldest file not yet queryable has waited 41s (limit 30s); 14 file(s) waiting" | `evidence/alert_emails_run2.json`, `evidence/alert_log_run2.txt` |
| 21:32:38 | On-call follows runbook section 6 steps 1–4: confirm dead, note offsets/commits, leave the checkpoint alone, start the job | timeline |
| 21:32:45 | `query_started`, same `query_id` (same checkpoint), new `run_id` | `events_v1.jsonl` |
| 21:32:49 | **Batch 63 replayed**: the same 1 file, 67 rows, all 67 inserted (the first attempt had left nothing behind) | `events_v1.jsonl` |
| 21:32:51 | Batch 64 catches up: the 29 files that landed meanwhile, 2,255 new events | `events_v1.jsonl` |
| **21:33:13** | **Alert RESOLVED** email: "every landed file is queryable again (lag 3s)" | alert evidence |
| 21:46 | Feed ends. Reconciliation: **PASS** on all 11 checks | `evidence/reconcile_run2_after_drill1.md` |

**Time to detect:** 30 s (death to email). **Time to recover:** 65 s (death to restart) + 13 s
(catch-up) = **78 s** of stale numbers. The worst file waited 87 s (`evidence/latency_run2.csv`).

## What was in flight, and what happened to it

Batch 63: one file of 67 data rows. When the job died, its transaction had
inserted the 67 events and added them to the scoreboard, but had not committed. PostgreSQL
discarded all of it. Spark had recorded the batch's file list in `offsets/63` but not
`commits/63`, so on restart it ran batch 63 again with **exactly the same file**. The second
attempt inserted all 67 events and moved the scoreboard once. The batch sentinel never came
into play: the first attempt had not committed its claim either.

A second rehearsal covered the other dangerous moment, a death **after** the database commit
but before Spark's own commit (21:50, batch 247). On restart Spark replayed batch 247, the
sentinel found it already applied, and the job logged `batch_skipped_already_applied`: nothing
was counted twice (`evidence/reconcile_after_commit_crash.md`, PASS).

## Impact

- **What Nana could have seen:** a scoreboard that stopped moving for about a minute during a
  normal feed. No number was ever wrong, doubled or missing.
- **Rows affected:** 67 events in the in-flight batch, plus ~2,250 that landed during the outage.
  All were applied exactly once.
- **Time to detect:** 30 s. **Time to recover:** 78 s of stale numbers in total.

## How it was detected

The freshness monitor, running as its own process, saw landed files waiting longer than 30 s
on two checks in a row and emailed. The job itself said nothing: it was dead. The alert was loud
enough: one email, with the first-response steps inside.

## Contributing factors

- The job is a single process with no supervisor, so nothing restarts it automatically. A
  person has to.
- The detection delay is by design: 30 s threshold + 2 × 10 s confirmation. That avoids paging
  for one slow batch, and costs up to ~20 s of extra staleness before anyone knows.

## What went well

- The runbook steps worked as written, cold. The offsets/commits comparison identified the
  in-flight batch in one command.
- One transaction per batch made the crash a non-event for correctness. Nothing needed
  cleaning up by hand.
- The alert fired once and resolved once.

## What went badly, or where the runbook was unclear

- Restart took 35 s of human time after the email. A supervisor (`restart: unless-stopped`
  style, or a loop in `run_stream.sh`) would remove the human from the common case.
- The runbook's clean-stop wording said the job "finishes the batch it is on". It doesn't: it
  interrupts it (safely). Corrected in `runbook.md` section 4.

## Actions

| Action | Type | Owner | Status |
|---|---|---|---|
| Add an automatic restart (wrap `run_stream.sh` in a retry loop with back-off, or a supervisor) | recover | pipeline owner  | open |
| Keep the reconciliation as a daily routine, not only after incidents (it also catches F-14 partial files) | detect | pipeline owner | open; command in runbook section 6 |
| Correct the clean-stop wording in the runbook | runbook | data engineer | done (`runbook.md` §4) |
| Re-run this drill on the lab machine with the instructor's timing, and replace this rehearsal with that record | runbook | | open |
