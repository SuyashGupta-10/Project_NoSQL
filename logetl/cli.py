"""
Command-line interface - the user selects exactly ONE execution pipeline per run.

  python -m logetl                      interactive menu (pick pipeline, batch size, run, report)
  python -m logetl run --pipeline mongodb --batch-size 500000 [--input FILE ...]
  python -m logetl report [--run-id ID | --pipeline NAME] [--all]
  python -m logetl runs
  python -m logetl compare RUN_A RUN_B
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import config, controller, report
from .compare import compare
from .pipelines import IMPLEMENTED, PipelineUnavailable
from .spec import PIPELINES

LABELS = {"pig": "Apache Pig", "mapreduce": "Hadoop MapReduce", "mongodb": "MongoDB", "hive": "Apache Hive"}


def _run_and_report(pipeline: str, inputs: list[Path], batch_size: int, keep: bool) -> int:
    try:
        run_id = controller.run(pipeline, inputs, batch_size, keep_intermediate=keep)
    except PipelineUnavailable as e:
        print(f"\n[!] {e}", file=sys.stderr)
        return 2
    # the report is rendered after the run, outside the measured runtime
    print(report.render(run_id=run_id))
    return 0


def interactive() -> int:
    print("\nNASA HTTP log ETL - multi-pipeline tool")
    print("Select ONE execution pipeline:")
    for i, p in enumerate(PIPELINES, start=1):
        status = "" if p in IMPLEMENTED else "   (Phase 2 - not implemented yet)"
        print(f"  {i}. {LABELS[p]}{status}")
    choice = input("pipeline [1-4]: ").strip()
    if choice not in {"1", "2", "3", "4"}:
        print("invalid choice")
        return 2
    pipeline = PIPELINES[int(choice) - 1]
    bs = input(f"batch size in records [{config.DEFAULT_BATCH_SIZE}]: ").strip()
    batch_size = int(bs.replace(",", "").replace("_", "")) if bs else config.DEFAULT_BATCH_SIZE
    return _run_and_report(pipeline, config.DEFAULT_INPUTS, batch_size, keep=False)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="logetl", description="Multi-pipeline ETL and reporting for NASA HTTP logs")
    sub = ap.add_subparsers(dest="cmd")

    r = sub.add_parser("run", help="execute the full ETL with one pipeline, then print the report")
    r.add_argument("--pipeline", required=True, choices=PIPELINES)
    r.add_argument("--batch-size", type=int, default=config.DEFAULT_BATCH_SIZE,
                   help=f"input records per batch (default {config.DEFAULT_BATCH_SIZE})")
    r.add_argument("--input", type=Path, nargs="+", default=config.DEFAULT_INPUTS,
                   help="raw NASA log files (plain or .gz); default: data/NASA_access_log_{Jul95,Aug95}")
    r.add_argument("--keep-intermediate", action="store_true",
                   help="keep staging data in the engine (Mongo collections / HDFS dirs) for inspection")
    r.add_argument("--no-report", action="store_true")

    rep = sub.add_parser("report", help="print the report of a stored run (default: latest successful)")
    rep.add_argument("--run-id")
    rep.add_argument("--pipeline", choices=PIPELINES)
    rep.add_argument("--all", action="store_true", help="print every result row")

    sub.add_parser("runs", help="list stored runs")

    c = sub.add_parser("compare", help="check that two runs produced identical results")
    c.add_argument("run_a")
    c.add_argument("run_b")

    args = ap.parse_args(argv)
    if args.cmd is None:
        return interactive()
    if args.cmd == "run":
        if args.no_report:
            try:
                controller.run(args.pipeline, args.input, args.batch_size, args.keep_intermediate)
            except PipelineUnavailable as e:
                print(f"[!] {e}", file=sys.stderr)
                return 2
            return 0
        return _run_and_report(args.pipeline, args.input, args.batch_size, args.keep_intermediate)
    if args.cmd == "report":
        print(report.render(args.run_id, args.pipeline, limit=None if args.all else 15))
        return 0
    if args.cmd == "runs":
        print(report.list_runs())
        return 0
    if args.cmd == "compare":
        ok, text = compare(args.run_a, args.run_b)
        print(text)
        return 0 if ok else 1
    return 2
