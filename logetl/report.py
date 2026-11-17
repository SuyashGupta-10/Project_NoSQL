"""
Reporting module - reads ONLY from PostgreSQL (never from the engines) and prints:
  * run metadata: pipeline, runtime, batch size, number of batches, average batch size,
    record / malformed counts
  * per-batch statistics (batch id, size, malformed, duration)
  * per-query execution metadata (query name, pipeline, batch id, executed at, runtime, rows)
  * the result tables of Q1, Q2, Q3
"""
from __future__ import annotations

from . import db
from .spec import QUERIES


def table(headers: list[str], rows: list[tuple], title: str | None = None) -> str:
    cells = [[_fmt(v) for v in r] for r in rows]
    widths = [max([len(h)] + [len(c[i]) for c in cells]) for i, h in enumerate(headers)]
    numeric = [all(isinstance(r[i], (int, float)) or r[i] is None for r in rows) and rows for i in range(len(headers))]
    def line(vals):
        return "| " + " | ".join(v.rjust(w) if numeric[i] else v.ljust(w)
                                 for i, (v, w) in enumerate(zip(vals, widths))) + " |"
    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    out = [f"\n{title}"] if title else []
    out += [sep, line(headers), sep, *map(line, cells), sep]
    return "\n".join(out)


def _fmt(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:.6f}"
    if isinstance(v, int):
        return f"{v:,}"
    s = str(v)
    return s if len(s) <= 60 else s[:57] + "..."


def resolve_run(conn, run_id: str | None, pipeline: str | None) -> str:
    if run_id:
        return run_id
    sql = "SELECT run_id FROM etl_run WHERE status='succeeded'"
    params = []
    if pipeline:
        sql += " AND pipeline=%s"
        params.append(pipeline)
    row = conn.execute(sql + " ORDER BY started_at DESC LIMIT 1", params).fetchone()
    if not row:
        raise SystemExit("no successful run found" + (f" for pipeline {pipeline}" if pipeline else ""))
    return row[0]


def list_runs(limit: int = 20) -> str:
    with db.connect() as conn:
        db.ensure_schema(conn)
        rows = conn.execute(
            "SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size::float, "
            "total_records, malformed_records, runtime_seconds::float, started_at::timestamp(0) "
            "FROM etl_run ORDER BY started_at DESC LIMIT %s", (limit,)).fetchall()
    return table(["run_id", "pipeline", "status", "batch_size", "batches", "avg_batch",
                  "records", "malformed", "runtime_s", "started_at (UTC)"], rows, "ETL RUNS")


def render(run_id: str | None = None, pipeline: str | None = None, limit: int | None = 15) -> str:
    with db.connect() as conn:
        rid = resolve_run(conn, run_id, pipeline)
        r = conn.execute(
            "SELECT run_id, pipeline, status, started_at, finished_at, runtime_seconds::float, batch_size, "
            "num_batches, avg_batch_size::float, total_records, valid_records, malformed_records, input_files "
            "FROM etl_run WHERE run_id=%s", (rid,)).fetchone()
        if not r:
            raise SystemExit(f"run {rid} not found")
        out = ["=" * 78, f" ETL RUN REPORT  -  {r[0]}", "=" * 78]
        meta = [
            ("Selected pipeline", r[1]), ("Status", r[2]),
            ("Started (reading input)", r[3]), ("Finished (results committed)", r[4]),
            ("Runtime (seconds)", r[5]),
            ("Batch size (records)", r[6]), ("Number of batches", r[7]),
            ("Average batch size", r[8]),
            ("Total records processed", r[9]), ("Well-formed records", r[10]),
            ("Malformed records", r[11]),
            ("Input files", ", ".join(p.replace("\\", "/").rsplit("/", 1)[-1] for p in r[12])),
        ]
        out.append(table(["metric", "value"], [(k, v if not hasattr(v, "isoformat") else str(v)) for k, v in meta],
                         "RUN METADATA"))

        batches = conn.execute(
            "SELECT batch_id, record_count, valid_count, malformed_count, duration_seconds::float "
            "FROM etl_batch WHERE run_id=%s ORDER BY batch_id", (rid,)).fetchall()
        out.append(table(["batch_id", "batch_size", "valid", "malformed", "duration_s"], batches, "BATCHES"))

        qmeta = conn.execute(
            "SELECT query_name, pipeline, batch_id, executed_at::timestamp(0)::text, runtime_seconds::float, row_count "
            "FROM query_execution WHERE run_id=%s ORDER BY query_name", (rid,)).fetchall()
        out.append(table(["query", "pipeline", "batch_id", "executed_at (UTC)", "runtime_s", "rows"], qmeta,
                         "QUERY EXECUTION"))

        orders = {"q1_daily_traffic": "log_date, status_code",
                  "q2_top_resources": "rank",
                  "q3_hourly_errors": "log_date, log_hour"}
        titles = {"q1_daily_traffic": "QUERY 1 - Daily Traffic Summary",
                  "q2_top_resources": "QUERY 2 - Top 20 Requested Resources",
                  "q3_hourly_errors": "QUERY 3 - Hourly Error Analysis"}
        for name, cols in QUERIES.items():
            cols = (["rank"] if name == "q2_top_resources" else []) + cols
            total = conn.execute(f"SELECT count(*) FROM {name} WHERE run_id=%s", (rid,)).fetchone()[0]
            sql = (f"SELECT {', '.join(c + '::text' if c == 'log_date' else c for c in cols)} "
                   f"FROM {name} WHERE run_id=%s ORDER BY {orders[name]}")
            rows = conn.execute(sql + (f" LIMIT {int(limit)}" if limit else ""), (rid,)).fetchall()
            shown = f"  (showing {len(rows)} of {total} rows; use --all for everything)" if len(rows) < total else ""
            out.append(table(cols, rows, titles[name] + shown))
    return "\n".join(out)
