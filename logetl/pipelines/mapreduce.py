"""
MapReduce pipeline - all parsing and aggregation run as Java MapReduce jobs on YARN.

HDFS layout for a run:
    /etl/{run_id}/raw/batch_00001.log      raw lines of batch 1 (streamed from the controller)
    /etl/{run_id}/parsed/batch_00001/      ParseJob output for batch 1 (tagged TSV)
    /etl/{run_id}/out/q1 | q2 | q3         query job outputs

Per batch:  hdfs dfs -put (raw bytes via stdin)  ->  hadoop jar ... parse   (map-only job)
Queries:    hadoop jar ... q1|q2|q3  over /etl/{run_id}/parsed/*  ->  hdfs dfs -cat results

The controller runs on the host; the Hadoop client commands run inside the namenode container
via `docker exec`, where the jar is mounted at /jobs.
"""
from __future__ import annotations

import base64
import re
import subprocess

from .. import config, spec
from ..batching import Batch
from .base import BatchResult, Pipeline, PipelineUnavailable

QUERY_JOBS = {"q1_daily_traffic": "q1", "q2_top_resources": "q2", "q3_hourly_errors": "q3"}
COUNTERS_RE = re.compile(r"LOGETL_COUNTERS records=(\d+) valid=(\d+) malformed=(\d+)")


def _b64(s: str) -> str:
    return base64.b64encode(s.encode("utf-8")).decode("ascii")


# The spec regexes travel to the Java code through the job configuration (see LogParser.java).
SPEC_PROPS = [
    "-D", f"logetl.regex.line.b64={_b64(spec.LINE_REGEX)}",
    "-D", f"logetl.regex.request.b64={_b64(spec.REQUEST_REGEX)}",
    "-D", f"logetl.regex.protocol.b64={_b64(spec.PROTOCOL_REGEX)}",
]


# Client-side tuning only (does not change what is computed): the job client polls YARN for
# completion every 5 s by default, which adds up to 5 s of idle wait to every job.
ENGINE_PROPS = [
    "-D", "mapreduce.client.completion.pollinterval=500",
    "-D", "mapreduce.client.progressmonitor.pollinterval=500",
]


class MapReducePipeline(Pipeline):
    name = "mapreduce"

    def _exec(self, args: list[str], stdin: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess:
        interactive = ["-i"] if stdin is not None else []
        cmd = ["docker", "exec", *interactive, config.HADOOP_CLIENT_CONTAINER, *args]
        # stdin is always explicit: either the batch payload or DEVNULL (an inherited stdin can block docker exec)
        if stdin is None:
            p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True)
        else:
            p = subprocess.run(cmd, input=stdin, capture_output=True)
        if check and p.returncode != 0:
            raise RuntimeError(f"command failed ({p.returncode}): {' '.join(args[:6])} ...\n"
                               f"{p.stderr.decode('utf-8', 'replace')[-3000:]}")
        return p

    def _hadoop_jar(self, job: str, src: str, dst: str, extra: list[str] = ()) -> str:
        p = self._exec(["hadoop", "jar", config.MR_JAR_IN_CONTAINER, *SPEC_PROPS, *ENGINE_PROPS, *extra, job, src, dst])
        return p.stdout.decode("utf-8", "replace")

    def check_available(self) -> None:
        if not config.MR_JAR_LOCAL.exists():
            raise PipelineUnavailable(f"{config.MR_JAR_LOCAL} not found - build it with mapreduce/build.ps1")
        try:
            p = self._exec(["hdfs", "dfs", "-ls", "/"], check=False)
        except FileNotFoundError as e:
            raise PipelineUnavailable("docker CLI not found") from e
        if p.returncode != 0:
            raise PipelineUnavailable("Hadoop cluster not reachable (is 'docker compose up -d' running "
                                      f"and HDFS out of safe mode?): {p.stderr.decode(errors='replace')[-500:]}")

    def begin_run(self, run_id: str) -> None:
        self.base = f"{config.HDFS_ROOT}/{run_id}"
        self._exec(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", self.base])
        self._exec(["hdfs", "dfs", "-mkdir", "-p", f"{self.base}/raw", f"{self.base}/parsed", f"{self.base}/out"])

    def process_batch(self, batch: Batch) -> BatchResult:
        name = f"batch_{batch.batch_id:05d}"
        raw_path = f"{self.base}/raw/{name}.log"
        # Extract: stream the raw bytes (one record per line) into HDFS - no parsing here
        payload = b"".join(line + b"\n" for line in batch.lines)
        self._exec(["hdfs", "dfs", "-put", "-f", "-", raw_path], stdin=payload)
        # Transform: map-only ParseJob for this batch
        out = self._hadoop_jar("parse", raw_path, f"{self.base}/parsed/{name}",
                               ["-D", f"logetl.batch.id={batch.batch_id}"])
        m = COUNTERS_RE.search(out)
        if not m:
            raise RuntimeError(f"ParseJob for batch {batch.batch_id} returned no counters:\n{out[-2000:]}")
        records, valid, malformed = map(int, m.groups())
        return BatchResult(records, valid, malformed)

    def run_query(self, query_name: str) -> list[tuple]:
        job = QUERY_JOBS[query_name]
        out_dir = f"{self.base}/out/{job}"
        self._hadoop_jar(job, f"{self.base}/parsed/*", out_dir)
        text = self._exec(["hdfs", "dfs", "-cat", f"{out_dir}/part-r-*"]).stdout.decode("utf-8")
        rows = [line.split("\t") for line in text.splitlines() if line]
        if query_name == "q1_daily_traffic":
            return [(d, int(s), int(n), int(b)) for d, s, n, b in rows]
        if query_name == "q2_top_resources":
            rows.sort(key=lambda r: int(r[0]))           # by rank
            return [(p, int(n), int(b), int(h)) for _rank, p, n, b, h in rows]
        if query_name == "q3_hourly_errors":
            return [(d, int(h), int(e), int(t), float(r), int(x)) for d, h, e, t, r, x in rows]
        raise ValueError(query_name)

    def end_run(self, keep_intermediate: bool = False) -> None:
        if not keep_intermediate:
            self._exec(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", self.base], check=False)
