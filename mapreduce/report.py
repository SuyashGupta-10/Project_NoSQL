#!/usr/bin/env python3
"""Report: reads ONLY from PostgreSQL. python3 report.py [--run-id ID] [--all] """
import argparse

from etl_db import connect


def show(title, header, rows):
    print("\n== %s ==" % title)
    print(" | ".join(header))
    for r in rows:
        print(" | ".join(str(x) for x in r))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id")
    ap.add_argument("--all", action="store_true", help="show all rows (default: first 30 for q1/q3)")
    a = ap.parse_args()
    cur = connect(apply_schema=False).cursor()
    lim = "" if a.all else " LIMIT 30"
    if not a.run_id:
        cur.execute("SELECT run_id FROM etl_run WHERE status='succeeded' ORDER BY started_at DESC LIMIT 1")
        a.run_id = cur.fetchone()[0]
    cur.execute("SELECT pipeline, started_at, runtime_seconds, batch_size, num_batches, total_records,"
                " malformed_records, avg_batch_size FROM etl_run WHERE run_id=%s", (a.run_id,))
    m = cur.fetchone()
    print("RUN %s" % a.run_id)
    print("pipeline=%s  started=%s  runtime=%ss" % m[:3])
    print("batch_size=%s  batches=%s  total_records=%s  malformed=%s  avg_batch_size=%s" % m[3:])
    cur.execute("SELECT batch_id, record_count, valid_count, malformed_count FROM etl_batch "
                "WHERE run_id=%s ORDER BY batch_id", (a.run_id,))
    show("Batches", ["batch_id", "records", "valid", "malformed"], cur.fetchall())
    cur.execute("SELECT query_name, batch_id, runtime_seconds, row_count FROM query_execution "
                "WHERE run_id=%s ORDER BY query_name", (a.run_id,))
    show("Query runtimes", ["query", "batch_id", "runtime_s", "rows"], cur.fetchall())
    cur.execute("SELECT log_date,status_code,request_count,total_bytes FROM q1_daily_traffic "
                "WHERE run_id=%%s ORDER BY log_date,status_code%s" % lim, (a.run_id,))
    show("Q1 Daily Traffic Summary", ["log_date", "status", "requests", "bytes"], cur.fetchall())
    cur.execute("SELECT rank,resource_path,request_count,total_bytes,distinct_host_count FROM "
                "q2_top_resources WHERE run_id=%s ORDER BY rank", (a.run_id,))
    show("Q2 Top 20 Resources", ["rank", "path", "requests", "bytes", "distinct_hosts"], cur.fetchall())
    cur.execute("SELECT log_date,log_hour,error_request_count,total_request_count,error_rate,"
                "distinct_error_hosts FROM q3_hourly_errors WHERE run_id=%%s ORDER BY log_date,log_hour%s"
                % lim, (a.run_id,))
    show("Q3 Hourly Error Analysis", ["date", "hour", "errors", "total", "error_rate", "err_hosts"], cur.fetchall())


if __name__ == "__main__":
    main()
