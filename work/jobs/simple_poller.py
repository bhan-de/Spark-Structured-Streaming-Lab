"""
simple_poller.py - the simpler design, built so it gets a fair hearing (ADR-004).

No Spark. One Python process lists the landing folder every POLL seconds, reads
each new file with the csv module, applies the same cleaning rules as
kk_parse.py, and hands the rows to the very same kk_sink.apply_batch, so it
writes through the same SQL, with the same key, sentinel and scoreboard. Only
the engine differs, which is exactly what the load test needs to compare.

    docker compose exec -d spark bash -c \
      'python3 /opt/kloudkart/jobs/simple_poller.py >> /opt/kloudkart/checkpoints/logs/poller.log 2>&1'

It remembers which files it has applied in kk.file_log (stream_id 'poller'),
so a restart carries on where it stopped. Stop: touch checkpoints/STOP_poller.
"""
import csv
import datetime as dt
import os
import re
import resource
import sys
import time
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kk_rules as kk_parse  # noqa: E402  (rule tables only; no Spark here)
import kk_sink   # noqa: E402

LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
CHECKPOINTS = Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"))
POLL = float(os.environ.get("KK_POLL_S", 5))
STREAM_ID = "poller"
STOP_FILE = CHECKPOINTS / "STOP_poller"
NAME_RE = re.compile(r"^events_(\d+)_(\d{8}T\d{6})\.csv$")
EID_RE = re.compile(r"^e-[0-9a-f]{13}$")
PRICE_RE = re.compile(r"^\d+(\.\d{1,2})?$")
UTC = dt.timezone.utc


def file_order(name):
    m = NAME_RE.match(name)
    return f"{m.group(2)}_{m.group(1)}" if m else name


def parse_time(t):
    t = t.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S+00:00", "%d/%m/%Y %H:%M"):
        try:
            return dt.datetime.strptime(t, fmt).replace(tzinfo=UTC)
        except ValueError:
            pass
    if re.fullmatch(r"\d{13}", t):
        return dt.datetime.fromtimestamp(int(t) / 1000, UTC)
    return None


def ts_txt(d):
    return d.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


def blank(x):
    return None if x is None or x == "" else x


def parse_file(path, order_base):
    """Same rules as kk_parse.parse, in plain Python. Returns (events, bad, landed)."""
    landed = dt.datetime.fromtimestamp(path.stat().st_mtime, UTC)
    events, bad = [], []
    fo = file_order(path.name)
    with path.open(newline="") as fh:
        for i, line in enumerate(fh.read().splitlines()):
            if line.startswith("event_id,") or line.strip() == "":
                continue
            f = next(csv.reader([line]))
            f = (f + [""] * 13)[:13] if len(f) <= 13 else f
            eid, t, sid, cust, pid, cat, et, qty, price, cur, dev, city, ab = f[:13]
            ts = parse_time(t)
            etype = kk_parse.EVENT_TYPES.get(et.strip().lower())
            key = re.sub(r"\s+", " ", cat.replace("&", "and").strip().lower())
            catn = kk_parse.CATEGORIES.get(key)
            late = (landed - ts).total_seconds() if ts else None
            reason = None
            if not cur or not dev or not city:
                reason = "truncated_row"
            elif not EID_RE.match(eid.strip()):
                reason = "bad_event_id"
            elif ts is None:
                reason = "bad_event_time"
            elif late < -kk_parse.FUTURE_SLACK_SECONDS:
                reason = "event_time_in_future"
            elif etype is None:
                reason = "unknown_event_type"
            elif catn is None:
                reason = "unknown_category"
            if reason:
                bad.append({"raw_line": line, "reason": reason, "source_file": path.name,
                            "landed_at": ts_txt(landed)})
                continue
            price, cur = price.strip(), cur.strip()
            ok = bool(PRICE_RE.match(price))
            unit = (f"{int(float(price)) / 100:.2f}" if ok and cur == "GHp"
                    else price if ok and cur == "GHS" else None)
            try:
                q = int(qty)
            except ValueError:
                q = None
            q = q if q and q > 0 else None
            try:
                p = int(pid.strip())
            except ValueError:
                p = None
            flags = [x for x, on in (
                ("price_unparseable", unit is None),
                ("price_converted_from_pesewas", ok and cur == "GHp"),
                ("quantity_invalid", q is None),
                ("product_id_missing", p is None),
                ("session_id_missing", sid == ""),
                ("category_respelt", cat != catn),
                ("late_after_close", late > kk_parse.LATE_CLOSE_SECONDS)) if on]
            events.append({
                "event_id": eid.strip(), "event_time": ts_txt(ts), "event_type": etype,
                "category_norm": catn, "category_exact": cat == catn, "product_id": p,
                "session_id": blank(sid), "customer_id": blank(cust), "quantity": q,
                "unit_price_ghs": unit, "device": blank(dev), "city": blank(city),
                "ab_variant": blank(ab), "event_type_raw": et, "category_raw": cat,
                "price_raw": price, "currency_raw": cur, "dq_flags": ",".join(flags),
                "late_after_close": late > kk_parse.LATE_CLOSE_SECONDS,
                "lateness_s": int(late), "source_file": path.name,
                "landed_at": ts_txt(landed), "file_order": fo, "row_order": order_base + i})
    return events, bad, ts_txt(landed)


def log(**kw):
    kw["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    kw["peak_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    print(kw, flush=True)


def main():
    kk_sink.ensure_schema()
    with psycopg.connect("", autocommit=True) as cx:
        done = {r[0] for r in cx.execute(
            "SELECT source_file FROM kk.file_log WHERE stream_id = %s", (STREAM_ID,))}
        batch_id = cx.execute("SELECT coalesce(max(batch_id), -1) + 1 FROM kk.processed_batches "
                              "WHERE stream_id = %s", (STREAM_ID,)).fetchone()[0]
    log(event="poller_started", poll_s=POLL, already_done=len(done))
    while not STOP_FILE.exists():
        t0 = time.time()
        new = sorted((p for p in LANDING.glob("events_*.csv") if p.name not in done),
                     key=lambda p: file_order(p.name))
        if new:
            events, bad, files = [], [], {}
            for n, p in enumerate(new):
                e, b, landed = parse_file(p, n * 1_000_000)
                events += e
                bad += b
                files[p.name] = landed
            res = kk_sink.apply_batch(STREAM_ID, batch_id, events, bad, files)
            done.update(files)
            log(event="batch_committed", batch_id=batch_id, files=len(files),
                rows=len(events) + len(bad), result=res, total_s=round(time.time() - t0, 3))
            batch_id += 1
        time.sleep(max(0.0, POLL - (time.time() - t0)))
    STOP_FILE.unlink()
    log(event="poller_stopped")


if __name__ == "__main__":
    main()
