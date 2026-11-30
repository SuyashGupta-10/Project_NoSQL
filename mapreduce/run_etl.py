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
    ap.add_argument("--db", choices=["postgres", "none"], default="postgres")
    ap.add_argument("--workdir", default="work")
    a = ap.parse_args()

    if a.pipeline != "mapreduce":
        sys.exit("Pipeline '%s' not implemented here (MapReduce only)." % a.pipeline)

    now_utc = lambda: datetime.datetime.now(datetime.timezone.utc)
    run_id = "mapreduce-%s-%s" % (datetime.datetime.now().strftime("%Y%m%d-%H%M%S"), uuid.uuid4().hex[:4])
    work = os.path.join(a.workdir, run_id)
    batch_dir = os.path.join(work, "batches")

    t0 = time.time()                         # ---- runtime starts: reading input
    started = now_utc()
    b_start = now_utc()
    nb = split_into_batches(a.input, a.batch_size, batch_dir, a.limit)
    results, qtime = {}, {}
    for q in QUERIES:
        print("[mapreduce] running %s ..." % q, flush=True)
        tq = time.time()
        results[q] = (run_hadoop(q, batch_dir, run_id) if a.mode == "hadoop"
                      else run_local(q, batch_dir, work))
        qtime[q] = (time.time() - tq, now_utc())
    b_end = now_utc()

    # ---- parse meta counters (emitted by the q1 job) and q1 rows
    total, rec, mal, q1 = 0, {}, {}, []
    for ln in results["q1"]:
        p = ln.split("\t")
        if p[0] == "T":
            total = int(p[1])
        elif p[0].startswith("M|"):
            mal[int(p[0][2:])] = int(p[1])
        elif p[0].startswith("B|"):
            rec[int(p[0][2:])] = int(p[1])
        elif p[0] == "D":
            q1.append(p[1:])
    malformed = sum(mal.values())
    nonempty = len([b for b in rec if rec[b] > 0])
    avg = total / nonempty
    last_batch = max(rec)
    q2 = [l.split("\t") for l in results["q2"]]
    q3 = [l.split("\t") for l in results["q3"]]

    if a.db == "none":
        runtime = time.time() - t0
        print("\n===== RESULTS (no DB) =====")
        print("pipeline=mapreduce records=%d malformed=%d batches=%d batch_size=%d avg_batch_size=%.2f runtime=%.2fs"
              % (total, malformed, nonempty, a.batch_size, avg, runtime))
        print("batch sizes:", sorted(rec.items()))
        print("\n-- Q1 daily traffic: date status requests bytes")
        for r in sorted(q1): print("\t".join(r))
        print("\n-- Q2 top 20 resources: path requests bytes distinct_hosts")
        for r in q2: print("\t".join(r))
        print("\n-- Q3 hourly errors: date hour errors total rate distinct_error_hosts")
        for r in q3: print("\t".join(r))
        return

    from etl_db import connect
    conn = connect()
    cur = conn.cursor()
    exe = now_utc()
    cur.execute("INSERT INTO etl_run (run_id,pipeline,batch_size,input_files,started_at,total_records,"
                "valid_records,malformed_records,num_batches,avg_batch_size,status) "
                "VALUES (%s,'mapreduce',%s,%s,%s,%s,%s,%s,%s,%s,'running')",
                (run_id, a.batch_size, [os.path.basename(i) for i in a.input], started,
                 total, total - malformed, malformed, nonempty, round(avg, 3)))
    # per-batch: MapReduce processes all batches inside one job, so per-batch time is not
    # measured separately; the batch row carries the whole parse window and its share.
    share = (time.time() - t0) / nonempty
    cur.executemany("INSERT INTO etl_batch VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                    [(run_id, b, rec[b], rec[b] - mal.get(b, 0), mal.get(b, 0),
                      b_start, b_end, round(share, 3)) for b in sorted(rec) if rec[b] > 0])
    base = (run_id, "mapreduce", last_batch)
    cur.executemany("INSERT INTO q1_daily_traffic VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                    [base + (qtime["q1"][1], d, int(s_), int(c), int(b)) for d, s_, c, b in q1])
    cur.executemany("INSERT INTO q2_top_resources VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    [base + (qtime["q2"][1], i + 1, r[0], int(r[1]), int(r[2]), int(r[3]))
                     for i, r in enumerate(q2)])
    cur.executemany("INSERT INTO q3_hourly_errors VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    [base + (qtime["q3"][1], r[0], int(r[1]), int(r[2]), int(r[3]),
                             float(r[4]), int(r[5])) for r in q3])
    rows = {"q1_daily_traffic": len(q1), "q2_top_resources": len(q2), "q3_hourly_errors": len(q3)}
    qn = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}
    cur.executemany("INSERT INTO query_execution VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    [(run_id, qn[q], "mapreduce", last_batch, qtime[q][1],
                      round(qtime[q][0], 3), rows[qn[q]]) for q in QUERIES])
    runtime = time.time() - t0               # ---- runtime ends: results written
    cur.execute("UPDATE etl_run SET finished_at=%s, runtime_seconds=%s, status='succeeded' WHERE run_id=%s",
                (now_utc(), round(runtime, 3), run_id))
    conn.commit()                            # one transaction: all or nothing
    print("DONE run_id=%s runtime=%.2fs records=%d malformed=%d batches=%d"
          % (run_id, runtime, total, malformed, nonempty))
    print("Report: python3 report.py --run-id %s" % run_id)


if __name__ == "__main__":
    main()
