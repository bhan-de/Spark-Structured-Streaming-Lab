#!/usr/bin/env python3
"""
profile_feed.py - read every file the feed wrote and account for every line.

Plain Python (standard library only), run on the host, never touches the
database. It is the independent "second opinion" the pipeline is checked
against: if this script and PostgreSQL disagree, one of them is wrong.

    python3 tools/profile_feed.py --landing ./landing --out evidence/profile_normal

Writes <out>.md (human-readable) and <out>.json (numbers for other tools).
"""
from __future__ import annotations

import argparse
import collections
import csv
import datetime as dt
import json
import re
from pathlib import Path

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

# The same rules the Spark job applies (jobs/kk_rules.py holds the Spark side).
EVENT_TYPES = {"view": "view", "page_view": "view", "product_view": "view",
               "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
               "addtocart": "add_to_cart",
               "purchase": "purchase", "checkout": "purchase"}
CATEGORIES = {"phones and accessories": "Phones and Accessories",
              "appliances": "Appliances", "fashion": "Fashion",
              "groceries": "Groceries"}
EVENT_ID_RE = re.compile(r"^e-[0-9a-f]{13}$")
PRICE_RE = re.compile(r"^\d+(\.\d{1,2})?$")
LATE_CLOSE = dt.timedelta(hours=48)      # see ADR-003
FUTURE_SLACK = dt.timedelta(minutes=5)


def parse_time(t: str):
    """Return (utc datetime or None, format name)."""
    t = t.strip()
    for fmt, name in (("%Y-%m-%d %H:%M:%S", "iso_space"),
                      ("%Y-%m-%dT%H:%M:%S+00:00", "iso_t_offset"),
                      ("%d/%m/%Y %H:%M", "ddmmyyyy_hhmm")):
        try:
            return dt.datetime.strptime(t, fmt), name
        except ValueError:
            pass
    if re.fullmatch(r"\d{13}", t):
        return dt.datetime.fromtimestamp(int(t) / 1000, dt.timezone.utc).replace(tzinfo=None), "epoch_millis"
    return None, "unparseable"


def norm_category(c: str):
    k = re.sub(r"\s+", " ", c.strip().lower().replace("&", "and"))
    return CATEGORIES.get(k)


def file_order(p: Path) -> str:
    """The storefront's own order: name stamp, then sequence (as the pipeline)."""
    m = re.match(r"^events_(\d+)_(\d{8}T\d{6})\.csv$", p.name)
    return f"{m.group(2)}_{m.group(1)}" if m else p.name


def profile(landing: Path) -> dict:
    # Read in the order the storefront WROTE the files, which is also the order
    # the pipeline uses to decide which copy of a repeated event_id wins.
    files = sorted(landing.glob("events_*.csv"), key=file_order)
    c = collections.Counter()               # line-level reconciliation
    f = collections.Counter()               # field-level findings on accepted rows
    variants = collections.defaultdict(collections.Counter)
    q_reasons = collections.Counter()
    first_seen: dict[str, tuple] = {}       # event_id -> (payload, file, row)
    product_prices = collections.defaultdict(collections.Counter)
    product_cats = collections.defaultdict(collections.Counter)
    bad_price_rows = []
    lateness = []
    per_type = collections.Counter()
    purchases = {"units": 0, "revenue": 0.0, "unpriced": 0, "qty_unknown": 0}
    days = collections.defaultdict(collections.Counter)
    file_rows = []
    seqs = []
    board_rows = []
    q_lines = set()                         # distinct bad lines (what kk.quarantine keys on)

    for p in files:
        landed = dt.datetime.fromtimestamp(p.stat().st_mtime, dt.timezone.utc).replace(tzinfo=None)
        seqs.append(int(p.name.split("_")[1]))
        raw = p.read_bytes()
        c["files"] += 1
        c["bytes"] += len(raw)
        if b"\r\n" in raw:
            c["files_crlf"] += 1
        lines = raw.decode("utf-8").splitlines()
        has_header = bool(lines) and lines[0].startswith("event_id,")
        c["files_with_header" if has_header else "files_without_header"] += 1
        width = None
        n_data = 0
        for i, line in enumerate(lines):
            c["lines"] += 1
            if line.strip() == "":
                c["blank_lines"] += 1
                continue
            row = next(csv.reader([line]))
            if i == 0 and has_header:
                c["header_lines"] += 1
                width = len(row)
                if width == 13:
                    c["files_extra_column"] += 1
                continue
            n_data += 1
            c["data_lines"] += 1
            # ---- row-level checks: anything here sends the row to quarantine
            reason = None
            if len(row) < 12:
                reason = "truncated_row"
            elif len(row) > 13:
                reason = "too_many_fields"
            else:
                eid, t, sid, cust, pid, cat, et, qty, price, cur, dev, city = row[:12]
                ts, tfmt = parse_time(t)
                etn = EVENT_TYPES.get(et.strip().lower())
                catn = norm_category(cat)
                if not EVENT_ID_RE.match(eid.strip()):
                    reason = "bad_event_id"
                elif ts is None:
                    reason = "bad_event_time"
                elif ts > landed + FUTURE_SLACK:
                    reason = "event_time_in_future"
                elif etn is None:
                    reason = "unknown_event_type"
                elif catn is None:
                    reason = "unknown_category"
            if reason:
                q_reasons[reason] += 1
                c["quarantined"] += 1
                q_lines.add(line)
                if reason == "bad_event_time":
                    variants["bad_event_time_values"][t] += 1
                continue
            c["accepted"] += 1
            if len(row) == 13:
                c["rows_with_ab_variant"] += 1
            payload = tuple(x.strip() for x in row[1:12])
            # ---- duplicates: event_id is the business key (ADR-002)
            if eid in first_seen:
                f[f"dup_rows_typed_{etn}"] += 1
                if first_seen[eid][0] == payload:
                    c["dup_exact"] += 1
                    if first_seen[eid][1] == p.name:
                        c["dup_exact_same_file"] += 1
                    else:
                        c["dup_exact_other_file"] += 1
                else:
                    c["dup_id_reused_other_payload"] += 1
                    if first_seen[eid][1] == p.name:
                        c["dup_reused_same_file"] += 1
                continue
            first_seen[eid] = (payload, p.name, i)
            c["unique_events"] += 1
            per_type[etn] += 1
            # ---- field-level findings, on unique accepted events
            variants["event_type"][et] += 1
            variants["time_format"][tfmt] += 1
            if cat != catn:
                variants["category_variant"][cat] += 1
            if city.endswith(", Greater Accra"):
                f["city_with_region_suffix"] += 1
            variants["city"][city] += 1
            variants["device"][dev] += 1
            if sid.strip() == "":
                f["session_blank"] += 1
            if cust.strip() == "":
                f["customer_blank"] += 1
            if pid.strip() == "":
                f["product_blank"] += 1
            # quantity
            try:
                qn = int(qty)
            except ValueError:
                qn = None
            if qn is None or qn <= 0:
                f["quantity_invalid"] += 1
                variants["quantity_invalid"][qty] += 1
                if etn == "view":
                    f["quantity_invalid_on_view"] += 1
                qn = None
            elif etn == "view" and qn != 1:
                f["view_quantity_not_1"] += 1
            # price
            pr = None
            if cur == "GHp" and PRICE_RE.match(price):
                pr = round(int(float(price)) / 100, 2)
                f["price_in_pesewas"] += 1
            elif cur == "GHS" and PRICE_RE.match(price):
                pr = float(price)
            else:
                f["price_unparseable"] += 1
                variants["price_unparseable"][price] += 1
                bad_price_rows.append((pid, price))
            variants["currency"][cur] += 1
            if pr is not None and pid.strip():
                product_prices[pid][pr] += 1
            if pid.strip():
                product_cats[pid][catn] += 1
            # time
            late = (landed - ts).total_seconds()
            lateness.append(late)
            if ts.date() != landed.date():
                f["event_day_differs_from_landing_day"] += 1
                if etn == "purchase":
                    f["purchase_day_differs_from_landing_day"] += 1
            if landed - ts > LATE_CLOSE:
                f["late_beyond_close"] += 1
            days[ts.date().isoformat()][etn] += 1
            board_rows.append((ts.date().isoformat(), catn, cat == catn,
                               int(pid) if pid.strip().isdigit() else None, etn,
                               qn, pr, landed - ts > LATE_CLOSE, dev))
            if etn == "purchase":
                if qn is None:
                    purchases["qty_unknown"] += 1
                else:
                    purchases["units"] += qn
                if pr is None:
                    purchases["unpriced"] += 1
                elif qn is not None:
                    purchases["revenue"] += pr * qn
        file_rows.append({"file": p.name, "landed": landed.isoformat(), "rows": n_data,
                          "header": has_header, "width": width})

    # ---- catalogue facts derived from the feed itself
    known = {pid for pid, cnt in product_prices.items() if sum(cnt.values()) >= 5}
    unknown_ids = {pid for pid in product_cats if pid not in known}
    f["product_unrecognised_events"] = sum(sum(product_cats[p].values()) for p in unknown_ids)
    f["products_known"] = len(known)
    f["products_unrecognised_ids"] = len(unknown_ids)
    f["products_with_more_than_one_price"] = sum(1 for p in known if len(product_prices[p]) > 1)
    f["products_with_more_than_one_category"] = sum(1 for p in product_cats if len(product_cats[p]) > 1)
    # do the unparseable prices that *look* like money match the product's price?
    looks_money = [(pid, v) for pid, v in bad_price_rows
                   if re.fullmatch(r"(GHS )?[\d,]+\.\d\d", v)]
    matches = 0
    for pid, v in looks_money:
        val = float(v.replace("GHS ", "").replace(",", ""))
        if pid in product_prices and val in product_prices[pid]:
            matches += 1
    f["price_lookalikes"] = len(looks_money)
    f["price_lookalikes_matching_product_price"] = matches

    # ---- the scoreboard as the pipeline should show it: variant-spelt
    # categories corrected from the product's exactly-spelt category (F-03)
    learned = collections.defaultdict(collections.Counter)
    for d, catn, exact, pid, etn, qn, pr, late, dev in board_rows:
        if exact and pid is not None:
            learned[pid][catn] += 1
    board = collections.Counter()
    board_device = collections.Counter()      # for a per-device scoreboard (drill 2)
    revenue = collections.defaultdict(float)
    corrected = 0
    for d, catn, exact, pid, etn, qn, pr, late, dev in board_rows:
        final = catn
        if not exact and pid in learned:
            final = sorted(learned[pid].items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
            if final != catn:
                corrected += 1
        if late:
            continue
        board[f"{d}|{final}|{etn}"] += 1
        board_device[f"{d}|{final}|{dev}|{etn}"] += 1
        if etn == "purchase" and qn is not None and pr is not None:
            revenue[f"{d}|{final}"] += qn * pr
    c["quarantined_distinct"] = len(q_lines)
    f["category_variant_events"] = sum(1 for b in board_rows if not b[2])
    f["category_variant_wrong_category"] = corrected

    lateness.sort()
    def pct(q):
        return round(lateness[min(len(lateness) - 1, int(q * len(lateness)))], 1) if lateness else None
    late_stats = {"p50_s": pct(0.50), "p95_s": pct(0.95), "p99_s": pct(0.99),
                  "max_s": round(lateness[-1], 1) if lateness else None,
                  "over_30s": sum(1 for x in lateness if x > 30),
                  "over_2min": sum(1 for x in lateness if x > 120),
                  "over_1h": sum(1 for x in lateness if x > 3600),
                  "negative": sum(1 for x in lateness if x < 0)}
    span = 0.0
    if len(file_rows) > 1:
        t0 = dt.datetime.fromisoformat(file_rows[0]["landed"])
        t1 = dt.datetime.fromisoformat(file_rows[-1]["landed"])
        span = (t1 - t0).total_seconds()
    seq_gaps = [s for s in range(min(seqs), max(seqs) + 1) if s not in set(seqs)] if seqs else []
    return {"counts": dict(c), "quarantine": dict(q_reasons), "findings": dict(f),
            "per_type": dict(per_type), "purchases": purchases, "lateness": late_stats,
            "days": {k: dict(v) for k, v in sorted(days.items())},
            "board": dict(sorted(board.items())),
            "board_device": dict(sorted(board_device.items())),
            "purchase_revenue": {k: round(v, 2) for k, v in sorted(revenue.items())},
            "variants": {k: dict(v.most_common(30)) for k, v in variants.items()},
            "span_seconds": span, "seq_first": min(seqs) if seqs else None,
            "seq_last": max(seqs) if seqs else None, "seq_gaps": seq_gaps[:20],
            "rows_per_file": {"min": min(r["rows"] for r in file_rows),
                              "max": max(r["rows"] for r in file_rows)} if file_rows else {},
            "events_per_second": round(c["data_lines"] / span, 2) if span else None}


def to_markdown(r: dict, landing: Path) -> str:
    c, q, f = r["counts"], r["quarantine"], r["findings"]
    out = [f"# Feed profile: `{landing}`", "",
           "Generated by `tools/profile_feed.py` (standard-library Python on the host).", "",
           "## Line reconciliation (every line accounted for)", "", "| Step | Lines |", "|---|---:|"]
    rows = [("Physical lines in all files", c.get("lines", 0)),
            ("- header lines", c.get("header_lines", 0)),
            ("- blank lines", c.get("blank_lines", 0)),
            ("= data lines", c.get("data_lines", 0))]
    rows += [(f"- quarantined: {k}", v) for k, v in sorted(q.items())]
    rows += [("= accepted rows", c.get("accepted", 0)),
             ("- exact duplicates (same id, same content)", c.get("dup_exact", 0)),
             ("- re-sent id with different content", c.get("dup_id_reused_other_payload", 0)),
             ("= unique events", c.get("unique_events", 0))]
    rows += [(f"  of which {k}", v) for k, v in sorted(r["per_type"].items())]
    out += [f"| {a} | {b:,} |" for a, b in rows]
    out += ["", "## Everything else, as JSON", "", "```json",
            json.dumps({k: v for k, v in r.items()}, indent=1, default=str), "```"]
    return "\n".join(out) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True, help="path without extension")
    a = ap.parse_args()
    r = profile(a.landing)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.with_suffix(".json").write_text(json.dumps(r, indent=1, default=str))
    a.out.with_suffix(".md").write_text(to_markdown(r, a.landing))
    c = r["counts"]
    print(f"files {c.get('files')}  lines {c.get('lines')}  data {c.get('data_lines')}  "
          f"quarantined {c.get('quarantined', 0)}  unique {c.get('unique_events')}")


if __name__ == "__main__":
    main()
