#!/usr/bin/env python3
"""
load_test.py - the repeatable load test behind load_test_report.md and ADR-004.

For each step it starts from a clean slate, runs the generator at a target rate
for a fixed time, and measures what a person querying the database would see:

  asked rate   -> what --rate requested
  achieved     -> what the generator says it delivered (its own last line)
  latency      -> landed-to-queryable per file, measured from outside by
                  tools/latency_probe.py (median, p95, worst)
  backlog      -> files landed but not yet queryable, sampled every 5 s
  CPU / memory -> `docker stats` of the Spark container (pinned 2 CPU / 4 GB)

    set -a; . ./.env; set +a
    python3 tools/load_test.py --engine spark  --rates 50,100,200f,400 --minutes 3 --out evidence/load_spark.csv
    python3 tools/load_test.py --engine poller --rates 50,100,200f       --minutes 3 --out evidence/load_poller.csv

A rate ending in "f" adds --flash-sale (bigger batches, same pacing). Each step
uses its own cohort name (load_<rate>) so its events are new, not duplicates.

WARNING: every step DROPS schema kk and empties landing/ and the engine's
checkpoint. Run it only on a test environment, never beside the live job.
"""
import argparse
import csv
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "landing"
CKPT = ROOT / "checkpoints"
PY = sys.executable


def sh(cmd, check=True, **kw):
    return subprocess.run(cmd, shell=True, cwd=ROOT, check=check, text=True,
                          capture_output=True, **kw)


def engine_running(engine):
    pat = "stream_events.py" if engine == "spark" else "simple_poller.py"
    return sh(f"docker compose exec -T spark pgrep -f {pat}", check=False).returncode == 0


def stop_engine(engine):
    pat = "stream_events.py" if engine == "spark" else "simple_poller.py"
    sh(f"docker compose exec -T spark pkill -f {pat}", check=False)
    for _ in range(30):
        if not engine_running(engine):
            return
        time.sleep(1)


def reset():
    with psycopg.connect("", autocommit=True) as cx:
        cx.execute("DROP SCHEMA IF EXISTS kk CASCADE")
    for p in LANDING.glob("events_*.csv"):
        p.unlink()
    sh(f"rm -rf {CKPT / 'events_v1'} {CKPT / 'STOP_events_v1'} {CKPT / 'STOP_poller'}")


def start_engine(engine):
    # pass job settings under test (e.g. KK_MAX_FILES) from this shell into the container
    env = " ".join(f"-e {k}={os.environ[k]}" for k in ("KK_MAX_FILES", "KK_TRIGGER")
                   if os.environ.get(k))
    if engine == "spark":
        sh(f"docker compose exec -d {env} spark bash /opt/kloudkart/jobs/run_stream.sh")
        marker = "query_started"
        log = CKPT / "logs" / "events_v1.jsonl"
    else:
        sh("docker compose exec -d spark bash -c 'python3 /opt/kloudkart/jobs/simple_poller.py "
           ">> /opt/kloudkart/checkpoints/logs/poller.log 2>&1'")
        marker = "poller_started"
        log = CKPT / "logs" / "poller.log"
    before = log.read_text().count(marker) if log.exists() else 0
    for _ in range(120):
        if log.exists() and log.read_text().count(marker) > before:
            time.sleep(3)
            return
        time.sleep(1)
    raise RuntimeError("engine did not start")


def docker_stats():
    out = sh("docker stats --no-stream --format '{{.CPUPerc}}|{{.MemUsage}}' work-spark-1",
             check=False).stdout.strip()
    try:
        cpu, mem = out.split("|")
        used = mem.split("/")[0].strip()
        val = float(re.sub(r"[^\d.]", "", used))
        mb = val * (1024 if "GiB" in used else 1 if "MiB" in used else 1 / 1024)
        return float(cpu.strip("%")), mb
    except ValueError:
        return None, None


def backlog(cx):
    landed = {p.name for p in LANDING.glob("events_*.csv")}
    done = {r[0] for r in cx.execute("SELECT source_file FROM kk.file_log")}
    return len(landed - done)


def run_step(engine, rate_s, minutes, label):
    flash = rate_s.endswith("f")
    rate = float(rate_s.rstrip("f"))
    reset()
    start_engine(engine)
    probe_csv = ROOT / "evidence" / "load_probe" / f"{label}.csv"
    probe_csv.parent.mkdir(parents=True, exist_ok=True)
    if probe_csv.exists():
        probe_csv.unlink()
    probe = subprocess.Popen([PY, str(ROOT / "tools" / "latency_probe.py"), "--landing", str(LANDING),
                              "--csv", str(probe_csv), "--label", label,
                              "--seconds", str(minutes * 60 + 5)])
    gen_cmd = ["python3", "-I", str(ROOT / "event_generator.py"),
               "--cohort", f"load_{rate_s}", "--out", str(LANDING), "--rate", str(rate),
               "--minutes", str(minutes)] + (["--flash-sale"] if flash else [])
    # The generator's output goes to a file, not a pipe: at high rates it prints
    # more than a pipe buffer holds, and a full pipe would freeze it (found the hard way).
    gen_log = ROOT / "evidence" / "load_probe" / f"{label}.generator.log"
    gen_fh = gen_log.open("w")
    gen = subprocess.Popen(gen_cmd, stdout=gen_fh, stderr=subprocess.STDOUT, text=True)
    cpus, mems, backlogs = [], [], []
    with psycopg.connect("", autocommit=True) as cx:
        while gen.poll() is None:
            c, m = docker_stats()
            if c is not None:
                cpus.append(c)
                mems.append(m)
            backlogs.append(backlog(cx))
            time.sleep(5)
        gen_fh.close()
        gen_out = gen_log.read_text()
        # let the engine drain, at most 3 minutes
        drain_start = time.time()
        while backlog(cx) and time.time() - drain_start < 180:
            time.sleep(2)
        drained_s = round(time.time() - drain_start, 1)
        left = backlog(cx)
    probe.wait(timeout=900)
    m = re.search(r"achieved ([\d,]+) events/s", gen_out)
    achieved = float(m.group(1).replace(",", "")) if m else None
    rows = re.search(r"(\d+) file\(s\), (\d+) row\(s\)", gen_out)
    lat = sorted(float(r["latency_s"]) for r in csv.DictReader(probe_csv.open()))
    res = {"engine": engine, "step": rate_s, "asked_eps": rate, "flash_sale": flash,
           "achieved_eps": achieved, "files": int(rows.group(1)) if rows else None,
           "rows": int(rows.group(2)) if rows else None, "minutes": minutes,
           "lat_median_s": round(statistics.median(lat), 2) if lat else None,
           "lat_p95_s": round(lat[int(0.95 * (len(lat) - 1))], 2) if lat else None,
           "lat_max_s": round(lat[-1], 2) if lat else None,
           "files_measured": len(lat), "max_backlog_files": max(backlogs) if backlogs else None,
           "drain_s": drained_s, "never_applied": left,
           "cpu_pct_median": round(statistics.median(cpus), 1) if cpus else None,
           "cpu_pct_max": round(max(cpus), 1) if cpus else None,
           "mem_mb_max": round(max(mems)) if mems else None,
           "container": "2 CPU / 4 GB (Spark container limits)",
           "max_files_per_trigger": os.environ.get("KK_MAX_FILES", "500") if engine == "spark" else "n/a"}
    res["fresh_under_30s"] = bool(lat) and res["lat_p95_s"] <= 30 and left == 0
    stop_engine(engine)
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["spark", "poller"], required=True)
    ap.add_argument("--rates", required=True, help="comma list, e.g. 50,100,200f")
    ap.add_argument("--minutes", type=float, default=3)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--stop-after-break", action="store_true",
                    help="stop at the first step whose p95 exceeds 30 s")
    a = ap.parse_args()
    for e in ("spark", "poller"):
        stop_engine(e)
    new = not a.out.exists()
    with a.out.open("a", newline="") as fh:
        w = None
        for r in a.rates.split(","):
            res = run_step(a.engine, r, a.minutes, f"{a.engine}_{r}")
            print(res, flush=True)
            if w is None:
                w = csv.DictWriter(fh, fieldnames=list(res))
                if new:
                    w.writeheader()
            w.writerow(res)
            fh.flush()
            if a.stop_after_break and not res["fresh_under_30s"]:
                break


if __name__ == "__main__":
    main()
