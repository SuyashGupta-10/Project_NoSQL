#!/usr/bin/env python3
"""Controller: pick a pipeline, run full ETL, load results into the DB.

  python3 run_etl.py --pipeline mapreduce --input NASA_access_log_Jul95 \
         --batch-size 100000 --mode hadoop --db mysql

--mode local  : simulates Hadoop Streaming (map | sort | reduce) -> quick demo/test
--mode hadoop : real `hadoop jar $HADOOP_STREAMING ...` (set HADOOP_STREAMING env)
"""
import argparse
import datetime
import glob
import gzip
import os
import shutil
import subprocess
import sys
import time
import uuid

from etl_db import DB

HERE = os.path.dirname(os.path.abspath(__file__))
MR_SCRIPT = os.path.join(HERE, "mr", "mr_jobs.py")
QUERIES = ["q1", "q2", "q3"]


def split_into_batches(srcs, batch_size, outdir, limit=0):
    """Cut raw input(s) into batch_0001.log, batch_0002.log ... (N records each).
    Lines are copied verbatim - no cleaning. limit>0 = only first N lines per file (demo)."""
    os.makedirs(outdir, exist_ok=True)
    bid, n, out = 0, 0, None
    for src in srcs:
        opener = gzip.open if src.endswith(".gz") else open
        with opener(src, "rb") as f:
            for i, raw in enumerate(f):
                if limit and i >= limit:
                    break
                if not raw.strip():
                    continue
                if n == 0:
                    if out:
                        out.close()
                    bid += 1
                    out = open(os.path.join(outdir, "batch_%04d.log" % bid), "wb")
                out.write(raw if raw.endswith(b"\n") else raw + b"\n")
                n = (n + 1) % batch_size
    if out:
        out.close()
    return bid


def run_local(q, batch_dir, tmp):
    mapped = os.path.join(tmp, q + ".map")
    with open(mapped, "wb") as mo:
        for bf in sorted(glob.glob(os.path.join(batch_dir, "batch_*.log"))):
            env = dict(os.environ, mapreduce_map_input_file=bf)
            with open(bf, "rb") as fin:
                subprocess.run([sys.executable, MR_SCRIPT, "map", q],
                               stdin=fin, stdout=mo, env=env, check=True)
    with open(mapped, "rb") as f:
        lines = f.read().splitlines(True)
    lines.sort(key=lambda l: l.split(b"\t", 1)[0])   # stable, by key only
    srt = b"".join(lines)
    red = subprocess.run([sys.executable, MR_SCRIPT, "reduce", q],
                         input=srt, capture_output=True, check=True).stdout
    return red.decode("latin-1").splitlines()


def run_hadoop(q, batch_dir, run_id):
    jar = os.environ["HADOOP_STREAMING"]
    HADOOP, HDFS = shutil.which("hadoop"), shutil.which("hdfs")
    hdfs_in, hdfs_out = "/etl/%s/in" % run_id, "/etl/%s/out_%s" % (run_id, q)
    if q == "q1":  # upload batches once
        subprocess.run([HDFS, "dfs", "-mkdir", "-p", hdfs_in], check=True)
        subprocess.run([HDFS, "dfs", "-put", "-f"] +
                       glob.glob(os.path.join(batch_dir, "batch_*.log")) + [hdfs_in], check=True)
    py = "python" if sys.platform == "win32" else "python3"
    subprocess.run([HADOOP, "jar", jar,
                    "-D", "mapreduce.job.reduces=1",
                    "-files", MR_SCRIPT,
                    "-mapper", "%s mr_jobs.py map %s" % (py, q),
                    "-reducer", "%s mr_jobs.py reduce %s" % (py, q),
                    "-input", hdfs_in, "-output", hdfs_out], check=True)
    out = subprocess.run([HDFS, "dfs", "-cat", hdfs_out + "/part-*"],
                         capture_output=True, check=True).stdout
    return out.decode("latin-1").splitlines()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pipeline", required=True, choices=["pig", "mapreduce", "mongodb", "hive"])
    ap.add_argument("--input", required=True, nargs="+")
    ap.add_argument("--limit", type=int, default=0, help="demo: only first N lines of each input file")
    ap.add_argument("--batch-size", type=int, default=100000)
    ap.add_argument("--mode", choices=["local", "hadoop"], default="local")
    ap.add_argument("--db", choices=["mysql", "sqlite", "none"], default="mysql")
    ap.add_argument("--db-path", default="results.db")
    ap.add_argument("--workdir", default="work")
    a = ap.parse_args()

    if a.pipeline != "mapreduce":
        sys.exit("Pipeline '%s' not implemented yet (Phase 1: mapreduce only)." % a.pipeline)

    run_id = datetime.datetime.now().strftime("%Y%m%d%H%M%S-") + uuid.uuid4().hex[:6]
    work = os.path.join(a.workdir, run_id)
    batch_dir = os.path.join(work, "batches")
    db = DB(a.db, a.db_path) if a.db != "none" else None

    t0 = time.time()                         # ---- runtime starts: reading input
    started = datetime.datetime.now().isoformat(timespec="seconds")
    nb = split_into_batches(a.input, a.batch_size, batch_dir, a.limit)
    results = {}
    for q in QUERIES:
        print("[%s] running %s ..." % (a.pipeline, q), flush=True)
        results[q] = (run_hadoop(q, batch_dir, run_id) if a.mode == "hadoop"
                      else run_local(q, batch_dir, work))

    # ---- parse meta (from q1 job output) and result rows
    total = malformed = 0
    batch_rows, q1 = [], []
    for ln in results["q1"]:
        p = ln.split("\t")
        if p[0] == "T":
            total = int(p[1])
        elif p[0] == "M":
            malformed = int(p[1])
        elif p[0].startswith("B|"):
            batch_rows.append((run_id, int(p[0][2:]), int(p[1])))
        elif p[0] == "D":
            q1.append(p[1:])
    last_batch = max(b[1] for b in batch_rows)
    nonempty = len([b for b in batch_rows if b[2] > 0])
    avg = total / nonempty

    if db is None:
        runtime = time.time() - t0
        print("\n===== RESULTS (no DB) =====")
        print("pipeline=mapreduce records=%d malformed=%d batches=%d batch_size=%d avg_batch_size=%.2f runtime=%.2fs"
              % (total, malformed, nonempty, a.batch_size, avg, runtime))
        print("batch sizes:", sorted((b[1], b[2]) for b in batch_rows))
        print("\n-- Q1 daily traffic: date status requests bytes")
        for r in sorted(q1)[:100000]: print("\t".join(r))
        print("\n-- Q2 top 20 resources: path requests bytes distinct_hosts")
        for l in results["q2"]: print(l)
        print("\n-- Q3 hourly errors: date hour errors total rate distinct_error_hosts")
        for l in results["q3"][:100000]: print(l)
        return
    now = datetime.datetime.now().isoformat(timespec="seconds")
    base = (run_id, "mapreduce", last_batch, now)
    db.insert("runs", [(run_id, "mapreduce", started, None, a.batch_size, nonempty,
                        total, avg, malformed)])
    db.insert("batches", sorted(batch_rows, key=lambda r: r[1]))
    db.insert("q1_daily_traffic", [base + (d, int(s), int(c), int(b)) for d, s, c, b in q1])
    db.insert("q2_top_resources", [base + (p[0], int(p[1]), int(p[2]), int(p[3]))
                                   for p in (l.split("\t") for l in results["q2"])])
    db.insert("q3_hourly_errors", [base + (p[0], int(p[1]), int(p[2]), int(p[3]),
                                           float(p[4]), int(p[5]))
                                   for p in (l.split("\t") for l in results["q3"])])
    db.commit()
    runtime = time.time() - t0               # ---- runtime ends: results written
    db.execute("UPDATE runs SET runtime_sec=? WHERE run_id=?", (runtime, run_id))
    db.commit()
    print("DONE run_id=%s runtime=%.2fs records=%d malformed=%d batches=%d"
          % (run_id, runtime, total, malformed, nonempty))
    print("Report: python3 report.py --db %s --run-id %s" % (a.db, run_id))


if __name__ == "__main__":
    main()
