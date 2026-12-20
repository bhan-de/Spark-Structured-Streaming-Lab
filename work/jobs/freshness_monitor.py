"""
freshness_monitor.py - tell a person when the numbers stop being fresh.

Runs as its own process beside the streaming job (so it keeps watching when
the job is dead or stuck), inside the Spark container, which already sees the
landing folder and the database:

    docker compose exec -d spark python3 /opt/kloudkart/jobs/freshness_monitor.py

Every CHECK_S seconds it measures the FRESHNESS LAG: the age of the oldest
landed file whose rows are not queryable yet (no row in kk.file_log). When
everything landed is queryable the lag is 0, whatever the feed is doing.

Alert rules (defended in freshness_alert.md):
  * FIRING   when the lag is over THRESHOLD_S (30 s) on CONFIRM consecutive
             checks (2 x 10 s): one slow batch does not page anyone.
  * REMINDER every REMIND_S (15 min) while it stays bad: a flash sale does not
             produce an email a minute.
  * RESOLVED after CLEAR consecutive good checks (3 x 10 s).
  * FEED_SILENT (a separate alert, for the web team) when no file has landed
             for SILENT_S (5 min): the pipeline cannot be fresher than its feed.
Each state change is emailed (SMTP to the Mailpit container: no password
involved), written to kk.alert_log and printed to the log.
"""
import os
import smtplib
import time
from email.message import EmailMessage
from pathlib import Path

import psycopg

LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
THRESHOLD_S = float(os.environ.get("KK_FRESHNESS_THRESHOLD_S", 30))
CHECK_S = float(os.environ.get("KK_CHECK_S", 10))
CONFIRM = int(os.environ.get("KK_CONFIRM", 2))
CLEAR = int(os.environ.get("KK_CLEAR", 3))
REMIND_S = float(os.environ.get("KK_REMIND_S", 900))
SILENT_S = float(os.environ.get("KK_SILENT_S", 300))
SMTP_HOST = os.environ.get("KK_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("KK_SMTP_PORT", 1025))
MAIL_TO = os.environ.get("KK_ALERT_TO", "ops-oncall@kloudkart.example")
MAIL_FROM = "kloudkart-pipeline@kloudkart.example"
LOOKBACK_S = 6 * 3600          # only files landed in the last 6 h are checked

RUNBOOK = ("First response (runbook.md, 'Freshness alert'):\n"
           "  1. Is the job running?  docker compose exec spark pgrep -f stream_events.py\n"
           "  2. Last batches:        tail checkpoints/logs/<stream name>.jsonl (events_v1 unless switched)\n"
           "  3. Dead -> restart it (runbook 'Start'). Alive but slow -> check the\n"
           "     feed rate and CPU (runbook 'Slow, not dead'). Nothing is lost while\n"
           "     it is stale: files wait in the landing folder and are applied\n"
           "     exactly once when the job catches up.\n")


def measure(cx):
    """Return (lag_s, pending_files, newest_landed_age_s)."""
    now = time.time()
    landed = {}
    for p in LANDING.glob("events_*.csv"):
        try:
            m = p.stat().st_mtime
        except FileNotFoundError:
            continue
        if now - m <= LOOKBACK_S:
            landed[p.name] = m
    if not landed:
        return 0.0, 0, None
    done = {r[0] for r in cx.execute(
        "SELECT source_file FROM kk.file_log WHERE landed_at > now() - make_interval(secs => %s)",
        (LOOKBACK_S + 60,)).fetchall()}
    waiting = [m for name, m in landed.items() if name not in done]
    lag = max((now - m for m in waiting), default=0.0)
    return lag, len(waiting), now - max(landed.values())


def notify(cx, alert, state, lag, detail):
    subject = f"[{state}] Kloud Kart live numbers: {alert}"
    body = f"{subject}\n\n{detail}\n\n" + (RUNBOOK if alert == "STALE_NUMBERS" else "")
    cx.execute("INSERT INTO kk.alert_log (alert, state, lag_s, detail) VALUES (%s, %s, %s, %s)",
               (alert, state, round(lag, 1), detail))
    print(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), subject, "|", detail, flush=True)
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = subject, MAIL_FROM, MAIL_TO
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=5) as s:
            s.send_message(msg)
    except OSError as e:                  # mail down must not kill the monitor
        print("email failed:", e, flush=True)


def main():
    state = {"STALE_NUMBERS": False, "FEED_SILENT": False}
    st = {"bad": 0, "good": 0, "last_sent": 0.0}
    print(f"monitor up: threshold {THRESHOLD_S}s, check every {CHECK_S}s, "
          f"confirm {CONFIRM}, clear {CLEAR}, remind {REMIND_S}s", flush=True)
    cx = None
    while True:
        try:
            if cx is None or cx.closed:
                cx = psycopg.connect("", autocommit=True)
            check(cx, state, st)
        except psycopg.Error as e:            # database restarting: retry next check
            print("database unavailable, retrying:", str(e).strip()[:200], flush=True)
            cx = None
        time.sleep(CHECK_S)


def check(cx, state, st):
    lag, waiting, newest_age = measure(cx)
    now = time.time()
    # ---- stale numbers
    if lag > THRESHOLD_S:
        st["bad"], st["good"] = st["bad"] + 1, 0
    else:
        st["good"], st["bad"] = st["good"] + 1, 0
    detail = (f"oldest file not yet queryable has waited {lag:.0f}s "
              f"(limit {THRESHOLD_S:.0f}s); {waiting} file(s) waiting")
    if not state["STALE_NUMBERS"] and st["bad"] >= CONFIRM:
        state["STALE_NUMBERS"], st["last_sent"] = True, now
        notify(cx, "STALE_NUMBERS", "FIRING", lag, detail)
    elif state["STALE_NUMBERS"] and st["bad"] and now - st["last_sent"] >= REMIND_S:
        st["last_sent"] = now
        notify(cx, "STALE_NUMBERS", "REMINDER", lag, detail)
    elif state["STALE_NUMBERS"] and st["good"] >= CLEAR:
        state["STALE_NUMBERS"] = False
        notify(cx, "STALE_NUMBERS", "RESOLVED", lag,
               f"every landed file is queryable again (lag {lag:.0f}s)")
    # ---- silent feed
    silent = newest_age is None or newest_age > SILENT_S
    if silent and not state["FEED_SILENT"]:
        state["FEED_SILENT"] = True
        notify(cx, "FEED_SILENT", "FIRING", 0,
               "no file has landed for over %ds: the storefront feed has stopped "
               "(owner: web team). Live numbers cannot be fresher than the feed." % SILENT_S)
    elif not silent and state["FEED_SILENT"]:
        state["FEED_SILENT"] = False
        notify(cx, "FEED_SILENT", "RESOLVED", 0, "files are landing again")


if __name__ == "__main__":
    main()
