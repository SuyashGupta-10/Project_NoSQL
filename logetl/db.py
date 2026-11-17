"""PostgreSQL access: schema bootstrap, result loading and metadata."""
from __future__ import annotations

from datetime import datetime

import psycopg

from . import config
from .spec import QUERIES

SCHEMA_FILE = config.PROJECT_ROOT / "sql" / "schema.sql"


def connect() -> psycopg.Connection:
    return psycopg.connect(config.PG_DSN)


def ensure_schema(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    conn.commit()


def insert_run_start(conn, run_id: str, pipeline: str, batch_size: int, input_files: list[str], started_at: datetime):
    conn.execute(
        "INSERT INTO etl_run (run_id, pipeline, batch_size, input_files, started_at, status) "
        "VALUES (%s, %s, %s, %s, %s, 'running')",
        (run_id, pipeline, batch_size, input_files, started_at))
    conn.commit()


def mark_run_failed(conn, run_id: str, message: str):
    conn.rollback()
    conn.execute("UPDATE etl_run SET status='failed', error_message=%s WHERE run_id=%s", (message[:4000], run_id))
    conn.commit()


def load_results(conn, run, batches, query_runs) -> None:
    """
    Writes everything for a successful run in ONE transaction, so a run is either fully
    loaded or not at all. `run`, `batches` and `query_runs` are plain dicts/lists built by
    the controller.
    """
    with conn.transaction():
        conn.execute(
            "UPDATE etl_run SET total_records=%s, valid_records=%s, malformed_records=%s, "
            "num_batches=%s, avg_batch_size=%s WHERE run_id=%s",
            (run["total_records"], run["valid_records"], run["malformed_records"],
             run["num_batches"], run["avg_batch_size"], run["run_id"]))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO etl_batch (run_id, batch_id, record_count, valid_count, malformed_count, "
                "started_at, finished_at, duration_seconds) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                [(run["run_id"], b["batch_id"], b["record_count"], b["valid_count"], b["malformed_count"],
                  b["started_at"], b["finished_at"], b["duration_seconds"]) for b in batches])
            for q in query_runs:
                name = q["query_name"]
                meta = (run["run_id"], run["pipeline"], q["batch_id"], q["executed_at"])
                cur.execute(
                    "INSERT INTO query_execution (run_id, query_name, pipeline, batch_id, executed_at, "
                    "runtime_seconds, row_count) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (run["run_id"], name, run["pipeline"], q["batch_id"], q["executed_at"],
                     q["runtime_seconds"], len(q["rows"])))
                cols = QUERIES[name]
                if name == "q2_top_resources":
                    cols = ["rank", *cols]
                    rows = [(rank, *r) for rank, r in enumerate(q["rows"], start=1)]
                else:
                    rows = q["rows"]
                col_sql = ", ".join(["run_id", "pipeline", "batch_id", "executed_at", *cols])
                ph = ", ".join(["%s"] * (4 + len(cols)))
                cur.executemany(f"INSERT INTO {name} ({col_sql}) VALUES ({ph})", [(*meta, *r) for r in rows])


def mark_run_succeeded(conn, run_id: str, finished_at: datetime, runtime_seconds: float):
    conn.execute(
        "UPDATE etl_run SET status='succeeded', finished_at=%s, runtime_seconds=%s WHERE run_id=%s",
        (finished_at, round(runtime_seconds, 3), run_id))
    conn.commit()
