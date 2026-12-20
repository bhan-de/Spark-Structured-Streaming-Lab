# Freshness alert: the system tells Nana's team when the numbers stop being fresh

## The problem it solves

Nana asked to hear it from the system, not from a shopper, when the live numbers stop being
fresh. Without an alert, a dead or lagging job looks exactly like a quiet afternoon: the
scoreboard simply stops moving. During a flash sale, that is the moment the numbers matter most.

## What I built

`jobs/freshness_monitor.py` is a small watcher that runs **beside** the job, so it keeps
watching when the job has died. The rules:

- **What it measures:** every 10 s, the age of the **oldest landed file that is not yet
  queryable**. That is the brief's own "landed-to-queryable", seen from outside the job.
- **When it fires:** the lag is over **30 s** on **2** checks in a row.
- **How often it repeats:** a **reminder every 15 minutes** while the problem lasts. Never an
  email a minute.
- **When it clears:** **3** good checks in a row (30 s). A "RESOLVED" email follows.
- **Where it goes:** an email to the on-call inbox (the Mailpit container in this lab, web UI on
  port 8025), a row in `kk.alert_log`, and a line in `checkpoints/logs/monitor.log`. No password
  is involved anywhere.
- **A second, different alert:** **FEED_SILENT**, when no file has landed for 5 minutes. That
  is the storefront's problem, not the pipeline's, so it names the web team.

Each STALE_NUMBERS email carries the first-response steps from the runbook.

### Why these rules (alternatives rejected)

- **Alert from inside the job:** when the job is dead or stuck, the case that matters most,
  nothing runs. Hence a separate watcher.
- **"No commit for 30 s":** fires every quiet night and misses a job that keeps committing small
  batches while falling behind. "Oldest waiting file" has neither problem.
- **Fire on the first bad check and repeat every check:** a flash sale running 40 s behind for an
  hour would send 360 emails, and the on-call would mute it. Hence confirm twice, remind every
  15 minutes, clear after three good checks.
- **A full monitoring stack (metrics database, dashboards, pager):** no budget, and one more
  thing to run. Email meets the brief.

Known limits: a breach shorter than about 20 s is never reported, and if the monitor itself dies
nothing alerts (the runbook's health check includes it). It survives job death, database
restarts (it reconnects) and mail being down (it logs and keeps watching).

### Shown firing and clearing on a real run (run 2, 19 Dec 2026, Spark container 2 CPU / 4 GB)

| Time (UTC) | What happened | Evidence |
|---|---|---|
| 21:31:25 | Drill 1 rehearsal: the job is told to crash in the middle of a batch's transaction | `evidence/drill1_rehearsal_timeline.txt` |
| 21:31:33 | Job dead; files keep landing every 3 s | same |
| **21:32:03** | **FIRING** email: "oldest file not yet queryable has waited 41s (limit 30s); 14 file(s) waiting" | `evidence/alert_emails_run2.json`, `evidence/alert_log_run2.txt` |
| 21:32:38 | On-call follows runbook section 6 and restarts the job | timeline |
| **21:33:13** | **RESOLVED** email: "every landed file is queryable again (lag 3s)" | same |

The alert took **30 s** from the job's death to the email, and cleared 35 s after the restart.
Exactly **one** FIRING and **one** RESOLVED email were sent for the incident. A reconciliation
afterwards passed on every check (`evidence/reconcile_run2_after_drill1.md`).

The repeat behaviour was checked separately with the reminder interval shortened for the test.
See `evidence/alert_reminder_test.md`.

### Who acts on it, and what they do first

- **Who:** the pipeline on-call (in a team this size, the data engineer who owns the
  pipeline). If the alert is still open after 15 minutes during a promotion, they tell Nana's
  analyst that the scoreboard is lagging but not wrong.
- **First thing they do:** check whether the job is alive
  (`docker compose exec spark pgrep -f stream_events.py`). Dead: restart it (runbook section 2).
  It resumes from its checkpoint and applies every waiting file exactly once. Alive: read its
  last batch lines to tell "slow" from "stuck" (runbook section 5).

## What it is worth to Nana

- During the fashion sale that decides the trial, a stalled scoreboard is found in **about 30
  seconds**, not when a manager asks why the numbers stopped. Last month's missed signal (carts
  without checkouts) was exactly a "nobody looked in time" failure.
- One email per incident and one reminder per quarter-hour means the alert is still believed on
  the day it matters.
- "Stale" is never "wrong": the email says so, which means nobody makes a panicked decision from
  a scoreboard that is merely late.

## What it cost

- About 150 lines of Python, one table (`kk.alert_log`), and one more process in the runbook's
  start-up steps.
- A negligible share of the 2 pinned CPUs: one folder listing and one indexed query every 10 s.
- One known gap, stated in the runbook: it can't see a file that was applied only partly (a file
  read while still being written, data_findings F-14). The daily reconciliation covers that.
