#!/usr/bin/env python3
"""
latency_probe.py - measure landed-to-queryable from the outside.

For every new file in the landing folder it records when the file landed (its
modification time) and then asks PostgreSQL, every POLL seconds, whether that
file's rows are queryable yet (a row in kk.file_log only exists once the batch
holding the file has COMMITted). The difference is the latency a person
querying the database actually experiences. It does not trust the pipeline's
own clock.

    set -a; . ./.env; set +a
    python3 tools/latency_probe.py --landing ./landing --csv evidence/latency_<label>.csv \
        --label normal --seconds 1260

Output CSV: label, file, landed_at, visible_at, latency_s.
"""
import argparse
import csv
import time
from pathlib import Path

import psycopg

POLL = 0.25


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", type=Path, required=True)
    ap.add_argument("--csv", type=Path, required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--seconds", type=float, required=True, help="how long to watch")
    a = ap.parse_args()

    known = {p.name for p in a.landing.glob("events_*.csv")}   # ignore files already there
    pending = {}                                               # name -> landed (epoch s)
    a.csv.parent.mkdir(parents=True, exist_ok=True)
    new_file = not a.csv.exists()
    end = time.time() + a.seconds
    with psycopg.connect("", autocommit=True) as cx, a.csv.open("a", newline="") as fh:
        w = csv.writer(fh)
        if new_file:
            w.writerow(["label", "file", "landed_at", "visible_at", "latency_s"])
        while time.time() < end or pending:
            for p in a.landing.glob("events_*.csv"):
                if p.name not in known:
                    known.add(p.name)
                    pending[p.name] = p.stat().st_mtime
            if pending:
                rows = cx.execute("SELECT source_file FROM kk.file_log WHERE source_file = ANY(%s)",
                                  (list(pending),)).fetchall()
                now = time.time()
                for (name,) in rows:
                    landed = pending.pop(name)
                    w.writerow([a.label, name, f"{landed:.3f}", f"{now:.3f}", f"{now - landed:.3f}"])
                fh.flush()
            if time.time() > end + 600:            # give up on stragglers after 10 min
                break
            time.sleep(POLL)


if __name__ == "__main__":
    main()
