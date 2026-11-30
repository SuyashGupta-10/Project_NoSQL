"""
Field-by-field check of the Hive pipeline's Transform step against the reference reading of
rules R1-R4 (tests/test_spec_and_batching.py::reference_parse).

    python -m logetl run --pipeline hive --batch-size 10 --input tests/fixtures/edge_cases.log --keep-intermediate --no-report
    python scripts/check_hive_parse.py <run_id> --batch-size 10 --input tests/fixtures/edge_cases.log

For every input record it checks: batch id, byte offset inside the batch file, valid/malformed,
and for valid records all nine fields of spec.PARSED_FIELDS. Exit code 0 = no differences.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from logetl import config, spec                               # noqa: E402
from logetl.batching import iter_batches                      # noqa: E402
from logetl.pipelines.hive import HivePipeline, hive_db_name  # noqa: E402
from test_spec_and_batching import reference_parse            # noqa: E402


def expected(inputs: list[Path], batch_size: int) -> dict:
    out = {}
    for batch in iter_batches(inputs, batch_size):
        offset = 0
        for raw in batch.lines:
            rec = reference_parse(raw.decode("latin-1"))
            out[(batch.batch_id, offset)] = (
                None if rec is None else tuple(str(rec[f]) for f in spec.PARSED_FIELDS))
            offset += len(raw) + 1          # the pipeline uploads line + b"\n"
    return out


def actual(run_id: str) -> dict:
    p = HivePipeline()
    p.base, p.db = f"{config.HDFS_ROOT}/{run_id}", hive_db_name(run_id)
    out_dir = f"{p.base}/out/parsed_export"
    p._beeline("export_parsed.hql", DB=p.db, OUT_DIR=out_dir)
    text = p._hdfs("-cat", f"{out_dir}/[0-9]*").stdout.decode("utf-8")
    out = {}
    for line in text.split("\n"):
        if not line:
            continue
        batch_id, offset, valid, *fields = line.split("\t")
        out[(int(batch_id), int(offset))] = tuple(fields) if valid == "true" else None
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("run_id", help="a hive run executed with --keep-intermediate")
    ap.add_argument("--batch-size", type=int, required=True)
    ap.add_argument("--input", type=Path, nargs="+", default=[ROOT / "tests" / "fixtures" / "edge_cases.log"])
    args = ap.parse_args()

    exp, act = expected(args.input, args.batch_size), actual(args.run_id)
    diffs = []
    for key in sorted(exp.keys() | act.keys()):
        if key not in act:
            diffs.append(f"{key}: missing in Hive")
        elif key not in exp:
            diffs.append(f"{key}: extra row in Hive")
        elif exp[key] != act[key]:
            if exp[key] is None or act[key] is None:
                diffs.append(f"{key}: expected {'malformed' if exp[key] is None else 'valid'}, "
                             f"Hive says {'malformed' if act[key] is None else 'valid'}")
            else:
                for name, e, a in zip(spec.PARSED_FIELDS, exp[key], act[key]):
                    if e != a:
                        diffs.append(f"{key} {name}: expected {e!r}, Hive {a!r}")
    malformed = sum(v is None for v in exp.values())
    print(f"{len(exp)} records ({malformed} malformed) checked field by field: {len(diffs)} differences")
    for d in diffs[:50]:
        print("  " + d)
    return 0 if not diffs else 1


if __name__ == "__main__":
    sys.exit(main())
