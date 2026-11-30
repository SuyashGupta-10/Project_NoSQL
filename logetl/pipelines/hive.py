"""
Hive pipeline - all parsing and aggregation run as HiveQL (compiled to MapReduce jobs on the
shared YARN cluster).  Destination in the repo: logetl/pipelines/hive.py

HDFS layout for a run (HDFS_ROOT/{run_id}):
    staging/batch_00001.log      raw batch uploaded by the controller (moved by LOAD DATA)
    raw/batch_id=1/              external table raw_lines, one partition per batch
    db/parsed_logs/batch_id=1/   managed ORC table parsed_logs, one partition per batch
    db/batch_counts/batch_id=1/  records/valid/malformed of a batch (written by the parse job)
    out/q1 | q2 | q3             query outputs (tab-separated, same format as the MR jobs)

Per batch:  hdfs dfs -put (raw bytes via stdin)  ->  beeline -f parse_batch.hql   (1 MR job + a fetch)
Queries:    beeline -f q1|q2|q3 .hql  ->  hdfs dfs -cat results

The HiveQL lives in hive/hql/*.hql (mounted into the logetl-hive container).  The regexes come from
spec.py at run time as --hivevar values; the .hql files never contain a hard-coded pattern.
"""
from __future__ import annotations

import hashlib
import re
import subprocess

from .. import config, spec
from ..batching import Batch
from .base import BatchResult, Pipeline, PipelineUnavailable

HIVE_CONTAINER = config.HIVE_CONTAINER
HIVE_JDBC_URL = config.HIVE_JDBC_URL
HIVE_HQL_DIR = config.HIVE_HQL_DIR_IN_CONTAINER

QUERY_SCRIPTS = {
    "q1_daily_traffic": ("q1_daily_traffic.hql", "q1"),
    "q2_top_resources": ("q2_top_resources.hql", "q2"),
    "q3_hourly_errors": ("q3_hourly_errors.hql", "q3"),
}
COUNTS_RE = re.compile(r"LOGETL_COUNTS\s+(\d+)\s+(\d+)\s+(\d+)")
REGEX_MD5_RE = re.compile(r"LOGETL_REGEX_MD5\s+([0-9a-f]{32})\s+([0-9a-f]{32})\s+([0-9a-f]{32})")

# parse_batch.hql rewrites a matching line into exactly this many capture groups.
LINE_GROUPS = 11
assert re.compile(spec.LINE_REGEX).groups == LINE_GROUPS, "parse_batch.hql assumes 11 capture groups"


# --------------------------------------------------------------------------------------------
# Regex transport  (the Hive counterpart of the base64 -D properties used by mapreduce.py)
# --------------------------------------------------------------------------------------------
def java_pattern(regex: str) -> str:
    """The spec regex as Java must compile it: with the inline UNIX_LINES flag (?d), exactly like
    the MapReduce job's Pattern.UNIX_LINES.  Without it Java treats U+0085 (byte 0x85, present in
    the dataset after latin-1 decoding) as a line terminator for '$'."""
    return "(?d)" + regex


def hive_literal(s: str) -> str:
    """Escape s so that, placed between single quotes in HiveQL, Hive's string unescaping yields s
    again.  Every backslash is doubled (Hive would otherwise turn e.g. \\t into a TAB and drop the
    backslash of \\[ ), and single quotes are escaped."""
    for bad in (";", "${"):
        if bad in s:  # beeline statement splitting / hivevar substitution would alter the text
            raise ValueError(f"pattern contains {bad!r}, which cannot be passed safely to beeline")
    return s.replace("\\", "\\\\").replace("'", "\\'")


PATTERNS = {
    "LINE_RE": java_pattern(spec.LINE_REGEX),
    "REQ_RE": java_pattern(spec.REQUEST_REGEX),
    "PROTO_RE": java_pattern(spec.PROTOCOL_REGEX),
}
SPEC_VARS = {name: hive_literal(p) for name, p in PATTERNS.items()} | {
    "ERR_MIN": str(spec.ERROR_STATUS_MIN),
    "ERR_MAX": str(spec.ERROR_STATUS_MAX),
    "TOP_N": str(spec.TOP_N),
}
EXPECTED_MD5 = tuple(hashlib.md5(PATTERNS[k].encode("utf-8")).hexdigest()
                     for k in ("LINE_RE", "REQ_RE", "PROTO_RE"))


def hive_db_name(run_id: str) -> str:
    return "etl_" + re.sub(r"[^a-z0-9_]", "_", run_id.lower())


# --------------------------------------------------------------------------------------------
# Result parsing (output files are written by INSERT OVERWRITE DIRECTORY ... FIELDS TERMINATED BY '\t')
# --------------------------------------------------------------------------------------------
def parse_rows(query_name: str, text: str) -> list[tuple]:
    rows = [line.split("\t") for line in text.splitlines() if line]
    if query_name == "q1_daily_traffic":
        return [(d, int(s), int(n), int(b)) for d, s, n, b in rows]
    if query_name == "q2_top_resources":
        rows.sort(key=lambda r: int(r[0]))  # by rank, as computed by Hive
        return [(p, int(n), int(b), int(h)) for _rank, p, n, b, h in rows]
    if query_name == "q3_hourly_errors":
        return [(d, int(h), int(e), int(t), float(r), int(x)) for d, h, e, t, r, x in rows]
    raise ValueError(query_name)


def parse_counts(beeline_stdout: str) -> BatchResult:
    m = COUNTS_RE.search(beeline_stdout)
    if not m:
        raise RuntimeError(f"parse_batch.hql returned no counts:\n{beeline_stdout[-2000:]}")
    return BatchResult(*map(int, m.groups()))


class HivePipeline(Pipeline):
    name = "hive"

    # ---- process helpers (same conventions as MapReducePipeline._exec) -----------------------
    def _exec(self, container: str, args: list[str], stdin: bytes | None = None,
              check: bool = True) -> subprocess.CompletedProcess:
        interactive = ["-i"] if stdin is not None else []
        cmd = ["docker", "exec", *interactive, container, *args]
        # stdin is always explicit: either the payload or DEVNULL (an inherited stdin can block docker exec)
        if stdin is None:
            p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True)
        else:
            p = subprocess.run(cmd, input=stdin, capture_output=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"command failed ({p.returncode}): {' '.join(args[:6])} ...\n"
                               f"{p.stderr.decode('utf-8', 'replace')[-3000:]}")
        return p

    def _hdfs(self, *args: str, stdin: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess:
        return self._exec(config.HADOOP_CLIENT_CONTAINER, ["hdfs", "dfs", *args], stdin=stdin, check=check)

    def _beeline(self, script: str | None = None, sql: str | None = None,
                 check: bool = True, **hivevars: str) -> str:
        args = ["beeline", "-u", HIVE_JDBC_URL, "--silent=true", "--showHeader=false",
                "--outputformat=tsv2"]
        for k, v in {**SPEC_VARS, **hivevars}.items():
            args += ["--hivevar", f"{k}={v}"]
        args += ["-f", f"{HIVE_HQL_DIR}/{script}"] if script else ["-e", sql]
        p = self._exec(HIVE_CONTAINER, args, check=check)
        return p.stdout.decode("utf-8", "replace")

    # ---- Pipeline contract --------------------------------------------------------------------
    def check_available(self) -> None:
        try:
            p = self._exec(HIVE_CONTAINER, ["beeline", "-u", HIVE_JDBC_URL, "--silent=true", "-e", "select 1"],
                           check=False)
        except FileNotFoundError as e:
            raise PipelineUnavailable("docker CLI not found") from e
        if p.returncode != 0:
            raise PipelineUnavailable(
                f"HiveServer2 not reachable (is the {HIVE_CONTAINER} container running? `docker compose up -d`, "
                "then give HiveServer2 about a minute to start): " + p.stderr.decode(errors="replace")[-500:])
        p = self._hdfs("-ls", "/", check=False)
        if p.returncode != 0:
            raise PipelineUnavailable("HDFS not reachable (is the namenode running and out of safe mode?): "
                                      + p.stderr.decode(errors="replace")[-500:])

    def begin_run(self, run_id: str) -> None:
        self.base = f"{config.HDFS_ROOT}/{run_id}"
        self.db = hive_db_name(run_id)
        self._hdfs("-rm", "-r", "-f", "-skipTrash", self.base)
        self._hdfs("-mkdir", "-p", f"{self.base}/staging", f"{self.base}/raw", f"{self.base}/db",
                   f"{self.base}/out", "/user/hive/warehouse", "/tmp/hive")
        # (HS2 writes as user 'hive'; fine because the cluster runs with dfs.permissions.enabled=false)
        out = self._beeline("setup_run.hql", DB=self.db, BASE=self.base)
        m = REGEX_MD5_RE.search(out)
        if not m or m.groups() != EXPECTED_MD5:
            raise RuntimeError("Hive did not receive the spec regexes unchanged "
                               f"(expected md5 {EXPECTED_MD5}, got {m.groups() if m else out[-1000:]})")

    def process_batch(self, batch: Batch) -> BatchResult:
        name = f"batch_{batch.batch_id:05d}"
        staged = f"{self.base}/staging/{name}.log"
        # Extract: stream the raw bytes (one record per line) into HDFS - no parsing here
        payload = b"".join(line + b"\n" for line in batch.lines)
        self._hdfs("-put", "-f", "-", staged, stdin=payload)
        # Load into the raw_lines partition + Transform (HiveQL), counts come back on stdout
        out = self._beeline("parse_batch.hql", DB=self.db, BATCH=str(batch.batch_id), STAGED_FILE=staged)
        return parse_counts(out)

    def run_query(self, query_name: str) -> list[tuple]:
        script, short = QUERY_SCRIPTS[query_name]
        out_dir = f"{self.base}/out/{short}"
        self._beeline(script, DB=self.db, OUT_DIR=out_dir)
        text = self._hdfs("-cat", f"{out_dir}/[0-9]*").stdout.decode("utf-8")
        return parse_rows(query_name, text)

    def end_run(self, keep_intermediate: bool = False) -> None:
        if keep_intermediate:
            return
        self._beeline("drop_run.hql", check=False, DB=self.db)
        self._hdfs("-rm", "-r", "-f", "-skipTrash", self.base, check=False)
