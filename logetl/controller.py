"""
The orchestrator: runs the complete ETL flow for ONE selected pipeline.

    check engine -> register run -> [ START CLOCK ]
        for each batch:  pipeline.process_batch()          (Extract + Transform in the engine)
        for each query:  pipeline.run_query()              (aggregate in the engine)
        load results + metadata into PostgreSQL, COMMIT
    [ STOP CLOCK ] -> mark run succeeded -> clean engine staging data

Runtime (per the project statement) = from the moment the tool starts reading the input
files until the final aggregated results are committed in PostgreSQL. Engine health checks,
staging cleanup and report rendering are outside the clock.
"""
from __future__ import annotations

import secrets
import time
from datetime import datetime, timezone
from pathlib import Path

from . import db, spec
from .batching import iter_batches
from .pipelines import get_pipeline


def now() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id(pipeline: str) -> str:
    return f"{pipeline}-{datetime.now().strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(2)}"


def run(pipeline_name: str, inputs: list[Path], batch_size: int,
        keep_intermediate: bool = False, log=print) -> str:
    pipeline = get_pipeline(pipeline_name)
    pipeline.check_available()
    for p in inputs:
        if not p.exists():
            raise FileNotFoundError(f"input file not found: {p}")

    conn = db.connect()
    db.ensure_schema(conn)
    run_id = new_run_id(pipeline_name)
    pipeline.begin_run(run_id)
    log(f"run {run_id}: pipeline={pipeline_name} batch_size={batch_size:,} inputs={[p.name for p in inputs]}")

    started_at = now()
    t0 = time.perf_counter()                                     # ---- clock starts: reading input
    db.insert_run_start(conn, run_id, pipeline_name, batch_size, [str(p) for p in inputs], started_at)
    try:
        batches = []
        for batch in iter_batches(inputs, batch_size):
            b_start, bt = now(), time.perf_counter()
            res = pipeline.process_batch(batch)
            if res.record_count != batch.size:
                raise RuntimeError(f"batch {batch.batch_id}: engine saw {res.record_count} records, "
                                   f"controller sent {batch.size}")
            dur = time.perf_counter() - bt
            batches.append({"batch_id": batch.batch_id, "record_count": res.record_count,
                            "valid_count": res.valid_count, "malformed_count": res.malformed_count,
                            "started_at": b_start, "finished_at": now(), "duration_seconds": round(dur, 3)})
            log(f"  batch {batch.batch_id:>3}: {res.record_count:>9,} records "
                f"({res.malformed_count} malformed) in {dur:6.2f}s")

        last_batch = batches[-1]["batch_id"] if batches else 0
        query_runs = []
        for name in spec.QUERIES:
            executed_at, qt = now(), time.perf_counter()
            rows = pipeline.run_query(name)
            dur = time.perf_counter() - qt
            query_runs.append({"query_name": name, "rows": rows, "executed_at": executed_at,
                               "runtime_seconds": round(dur, 3), "batch_id": last_batch})
            log(f"  {name:<17} {len(rows):>5} rows in {dur:6.2f}s")

        total = sum(b["record_count"] for b in batches)
        malformed = sum(b["malformed_count"] for b in batches)
        non_empty = sum(1 for b in batches if b["record_count"] > 0)
        summary = {
            "run_id": run_id, "pipeline": pipeline_name,
            "total_records": total, "valid_records": total - malformed, "malformed_records": malformed,
            "num_batches": non_empty,
            "avg_batch_size": round(total / non_empty, 3) if non_empty else 0,
        }
        db.load_results(conn, summary, batches, query_runs)       # single transaction, committed here
        runtime = time.perf_counter() - t0                       # ---- clock stops: results committed
        finished_at = now()
        db.mark_run_succeeded(conn, run_id, finished_at, runtime)
        log(f"run {run_id} succeeded: {total:,} records, {malformed} malformed, "
            f"{non_empty} batches, runtime {runtime:.2f}s")
    except BaseException as e:
        db.mark_run_failed(conn, run_id, f"{type(e).__name__}: {e}")
        raise
    finally:
        try:
            pipeline.end_run(keep_intermediate)
        finally:
            conn.close()
    return run_id
