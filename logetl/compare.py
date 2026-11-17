"""
Equivalence check between two runs (normally two different pipelines), done in SQL on the
stored results. Two runs are equivalent when:
  * the record / malformed counts and batch statistics match, and
  * every query result table has exactly the same rows (FULL OUTER JOIN on the query key;
    integer columns must be identical, error_rate may differ by at most 1e-12 because it is
    the only floating-point value and engines print doubles differently).
"""
from __future__ import annotations

from . import db
from .report import table

KEYS = {
    "q1_daily_traffic": (["log_date", "status_code"], ["request_count", "total_bytes"]),
    "q2_top_resources": (["rank"], ["resource_path", "request_count", "total_bytes", "distinct_host_count"]),
    "q3_hourly_errors": (["log_date", "log_hour"],
                         ["error_request_count", "total_request_count", "distinct_error_hosts", "error_rate"]),
}
TOLERANCE = 1e-12


def compare(run_a: str, run_b: str) -> tuple[bool, str]:
    out, ok = [], True
    with db.connect() as conn:
        runs = {r[0]: r for r in conn.execute(
            "SELECT run_id, pipeline, total_records, valid_records, malformed_records, num_batches, "
            "avg_batch_size::float, batch_size FROM etl_run WHERE run_id IN (%s, %s)", (run_a, run_b))}
        missing = [r for r in (run_a, run_b) if r not in runs]
        if missing:
            return False, f"unknown run(s): {missing}"
        a, b = runs[run_a], runs[run_b]
        labels = ["pipeline", "total_records", "valid_records", "malformed_records", "num_batches",
                  "avg_batch_size", "batch_size"]
        rows = []
        for i, lab in enumerate(labels, start=1):
            same = a[i] == b[i]
            if lab != "pipeline" and not same:
                ok = False
            rows.append((lab, a[i], b[i], "same" if same else ("-" if lab == "pipeline" else "DIFFERENT")))
        out.append(table(["metric", run_a, run_b, "check"], rows, "RUN METADATA"))

        qrows = []
        for q, (keys, vals) in KEYS.items():
            join = " AND ".join(f"a.{k} = b.{k}" for k in keys)
            diffs = []
            for v in vals:
                if v == "error_rate":
                    diffs.append(f"abs(a.{v} - b.{v}) > {TOLERANCE}")
                else:
                    diffs.append(f"a.{v} IS DISTINCT FROM b.{v}")
            sql = (f"SELECT count(*) FILTER (WHERE a.run_id IS NULL OR b.run_id IS NULL OR {' OR '.join(diffs)}), "
                   f"count(a.run_id), count(b.run_id) "
                   f"FROM (SELECT * FROM {q} WHERE run_id=%s) a FULL OUTER JOIN "
                   f"(SELECT * FROM {q} WHERE run_id=%s) b ON {join}")
            mismatches, na, nb = conn.execute(sql, (run_a, run_b)).fetchone()
            if mismatches:
                ok = False
            qrows.append((q, na, nb, mismatches, "IDENTICAL" if not mismatches else "DIFFERENT"))
        out.append(table(["query", "rows A", "rows B", "mismatching rows", "result"], qrows, "QUERY RESULTS"))
    out.append(f"\nVERDICT: {'EQUIVALENT' if ok else 'NOT EQUIVALENT'}  ({a[1]} vs {b[1]})")
    return ok, "\n".join(out)
