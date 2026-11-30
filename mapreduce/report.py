#!/usr/bin/env python3
"""Reporting module: reads results + metadata back from the relational DB."""
import argparse

from etl_db import DB


def show(title, header, rows):
    print("\n== %s ==" % title)
    print(" | ".join(header))
    for r in rows:
        print(" | ".join(str(x) for x in r))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", choices=["mysql", "sqlite"], default="mysql")
    ap.add_argument("--db-path", default="results.db")
    ap.add_argument("--run-id", help="default: latest run")
    ap.add_argument("--limit", type=int, default=30, help="max rows shown for q1/q3")
    a = ap.parse_args()
    db = DB(a.db, a.db_path)

    rid = a.run_id or db.execute(
        "SELECT run_id FROM runs ORDER BY started_at DESC, run_id DESC LIMIT 1").fetchone()[0]
    m = db.execute("SELECT pipeline, started_at, runtime_sec, batch_size, num_batches,"
                   " total_records, avg_batch_size, malformed_count FROM runs WHERE run_id=?",
                   (rid,)).fetchone()
    print("RUN %s" % rid)
    print("pipeline=%s  started=%s  runtime=%.2fs" % (m[0], m[1], m[2]))
    print("batch_size=%s  batches=%s  total_records=%s  avg_batch_size=%.2f  malformed=%s"
          % (m[3], m[4], m[5], m[6], m[7]))
    bs = db.execute("SELECT batch_id, batch_records FROM batches WHERE run_id=? ORDER BY batch_id",
                    (rid,)).fetchall()
    show("Batches", ["batch_id", "records"], bs[:10] + ([("...", "...")] if len(bs) > 10 else []))

    q = "(run_id=?)"
    show("Q1 Daily Traffic Summary", ["log_date", "status_code", "request_count", "total_bytes"],
         db.execute("SELECT log_date,status_code,request_count,total_bytes FROM q1_daily_traffic"
                    " WHERE run_id=? ORDER BY log_date,status_code LIMIT %d" % a.limit, (rid,)).fetchall())
    show("Q2 Top 20 Resources", ["resource_path", "request_count", "total_bytes", "distinct_host_count"],
         db.execute("SELECT resource_path,request_count,total_bytes,distinct_host_count FROM q2_top_resources"
                    " WHERE run_id=? ORDER BY request_count DESC, resource_path", (rid,)).fetchall())
    show("Q3 Hourly Error Analysis", ["log_date", "log_hour", "error_request_count",
                                      "total_request_count", "error_rate", "distinct_error_hosts"],
         db.execute("SELECT log_date,log_hour,error_request_count,total_request_count,error_rate,"
                    "distinct_error_hosts FROM q3_hourly_errors WHERE run_id=?"
                    " ORDER BY log_date,log_hour LIMIT %d" % a.limit, (rid,)).fetchall())


if __name__ == "__main__":
    main()
