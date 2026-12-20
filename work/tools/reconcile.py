#!/usr/bin/env python3
"""
reconcile.py - prove, from the files themselves, that PostgreSQL holds exactly
the right numbers: nothing lost, nothing counted twice.

It re-reads every file in the landing folder with tools/profile_feed.py (plain
Python, independent of Spark) and compares the result with the database:

  1. unique events            files vs kk.events
  2. per event type           files vs kk.events
  3. the scoreboard           files vs kk.scoreboard, every (day, category, type)
  4. scoreboard vs raw        kk.scoreboard vs a fresh GROUP BY over kk.events
  5. purchase revenue per day files vs kk.scoreboard
  6. bad rows                 quarantined lines in files vs kk.quarantine
  7. every file applied       files vs kk.file_log

Run on the host after loading .env into the environment (no password is typed
or printed):
    set -a; . ./.env; set +a
    python3 tools/reconcile.py --landing ./landing --out evidence/reconcile_<label>.md
Exit code 0 only if every check passes.
"""
import argparse
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import profile_feed  # noqa: E402



def q(cur, sql, *args):
    cur.execute(sql, args)
    return cur.fetchall()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--label", default="")
    ap.add_argument("--board", default="kk.scoreboard",
                    help="scoreboard table to check (drill 2: kk.scoreboard_v2)")
    ap.add_argument("--by-device", action="store_true",
                    help="the scoreboard is per (day, category, device, type)")
    a = ap.parse_args()

    prof = profile_feed.profile(a.landing)
    BOARD_TABLE = a.board
    dims = "event_date, category, device, event_type" if a.by_device else "event_date, category, event_type"
    expected_board = prof["board_device"] if a.by_device else prof["board"]
    c = prof["counts"]
    checks = []

    def check(name, expected, actual):
        checks.append((name, expected, actual, expected == actual))

    with psycopg.connect("") as cx, cx.cursor() as cur:
        n_events = q(cur, "SELECT count(*) FROM kk.events")[0][0]
        check("unique events", c.get("unique_events", 0), n_events)
        per_type = dict(q(cur, "SELECT event_type, count(*) FROM kk.events GROUP BY 1"))
        for t in ("view", "add_to_cart", "purchase"):
            check(f"events: {t}", prof["per_type"].get(t, 0), per_type.get(t, 0))

        sel = dims.replace("event_date", "event_date::text")
        board_db = {"|".join(map(str, r[:-1])): r[-1] for r in q(
            cur, f"SELECT {sel}, events FROM {BOARD_TABLE}")}
        keys = sorted(set(board_db) | set(expected_board))
        diff = [(k, expected_board.get(k, 0), board_db.get(k, 0)) for k in keys
                if expected_board.get(k, 0) != board_db.get(k, 0)]
        check(f"{BOARD_TABLE} cells that differ from the files", 0, len(diff))
        check(f"{BOARD_TABLE} total", sum(expected_board.values()), sum(board_db.values()))

        inconsistent = q(cur, f"""
            SELECT count(*) FROM (
              SELECT {dims}, count(*) AS n
                FROM kk.events WHERE NOT late_after_close GROUP BY {dims}) e
            FULL JOIN {BOARD_TABLE} s USING ({dims})
            WHERE coalesce(e.n, 0) <> coalesce(s.events, 0)""")[0][0]
        check(f"{BOARD_TABLE} cells that differ from kk.events", 0, inconsistent)

        rev_db = {f"{d}|{cat}": float(r) for d, cat, r in q(
            cur, f"SELECT event_date::text, category, sum(revenue_ghs) FROM {BOARD_TABLE} "
                 "WHERE event_type = 'purchase' GROUP BY 1, 2")}
        rev_bad = [k for k in set(rev_db) | set(prof["purchase_revenue"])
                   if abs(rev_db.get(k, 0) - prof["purchase_revenue"].get(k, 0)) > 0.005]
        check("purchase revenue cells that differ (GHS)", 0, len(rev_bad))

        # Each distinct bad line is kept once (times_seen only counts sightings, and
        # a new checkpoint re-reading old files sights them again by design).
        q_lines = q(cur, "SELECT count(*) FROM kk.quarantine")[0][0]
        check("distinct quarantined lines", c.get("quarantined_distinct", 0), q_lines)

        files_db = q(cur, "SELECT count(DISTINCT source_file) FROM kk.file_log")[0][0]
        check("files applied", c.get("files", 0), files_db)
        rows_db = q(cur, "SELECT coalesce(sum(data_rows), 0) FROM kk.file_latency")[0][0]
        check("data lines applied", c.get("data_lines", 0), rows_db)

    ok = all(x[3] for x in checks)
    lines = [f"# Reconciliation {a.label}".rstrip(), "",
             f"Landing folder: `{a.landing}` - {c.get('files', 0)} files, "
             f"{c.get('lines', 0):,} lines. Files re-read by `tools/profile_feed.py`; "
             "database read by `tools/reconcile.py`.", "",
             "| Check | From the files | In PostgreSQL | Match |", "|---|---:|---:|:---:|"]
    lines += [f"| {n} | {e:,} | {v:,} | {'yes' if m else '**NO**'} |" for n, e, v, m in checks]
    if diff:
        lines += ["", "Scoreboard cells that differ:", ""] + [f"- {k}: files {e}, db {v}" for k, e, v in diff[:50]]
    lines += ["", f"**Result: {'PASS - nothing lost, nothing counted twice' if ok else 'FAIL'}**", ""]
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text("\n".join(lines))
    print("\n".join(lines))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
