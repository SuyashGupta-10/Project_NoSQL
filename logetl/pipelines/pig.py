"""
Apache Pig pipeline - all parsing and aggregation run as Pig Latin scripts on YARN.

HDFS layout for a run (mirrors the MapReduce layout):
    /etl/{run_id}/raw/batch_00001.log       raw lines of batch 1 (streamed from the controller)
    /etl/{run_id}/parsed/batch_00001/       parse.pig output for batch 1 (prefixed TSV)
    /etl/{run_id}/out/q1 | q2 | q3          query script outputs

Per batch:
    1. hdfs dfs -put (raw bytes via stdin)        -> /etl/{run_id}/raw/batch_N.log
    2. pig -x mapreduce -param_file /tmp/p.params parse.pig  -> /etl/{run_id}/parsed/batch_N/

Queries (after all batches):
    pig -x mapreduce -param_file /tmp/p.params q1_daily_traffic.pig
    pig -x mapreduce -param_file /tmp/p.params q2_top_resources.pig
    pig -x mapreduce -param_file /tmp/p.params q3_hourly_errors.pig

The Pig scripts run on the same YARN cluster as MapReduce (logetl-namenode container).
Pig scripts are mounted into the container at /pig/scripts via the docker-compose volume.

Params (including spec regexes) are written to a temporary param file inside the container
to avoid any shell-quoting issues with the regex special characters
(e.g. [ ] ( ) | $ ^ which appear in LINE_REGEX / REQUEST_REGEX / PROTOCOL_REGEX).

Output TSV format from parse.pig:
    V  batch_id  host  timestamp  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes_transferred
    M  batch_id  raw_line
"""
from __future__ import annotations

import re
import subprocess

from .. import config, spec
from ..batching import Batch
from .base import BatchResult, Pipeline, PipelineUnavailable

# Pig scripts are mounted at this path inside the namenode container.
_PIG_SCRIPTS_IN_CONTAINER = "/pig/scripts"

# Temporary param file written inside the container before each Pig run.
_PIG_PARAM_FILE = "/tmp/logetl_pig.params"

# Regex to match valid (V) and malformed (M) output lines from parse.pig.
_V_LINE_RE = re.compile(r"^V\t")
_M_LINE_RE = re.compile(r"^M\t")


class PigPipeline(Pipeline):
    """Apache Pig pipeline that runs Pig Latin scripts on YARN."""

    name = "pig"

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _exec(self, args: list[str], stdin: bytes | None = None,
              check: bool = True) -> subprocess.CompletedProcess:
        """Run a command inside the namenode container via docker exec."""
        interactive = ["-i"] if stdin is not None else []
        cmd = ["docker", "exec", *interactive, config.HADOOP_CLIENT_CONTAINER, *args]
        if stdin is None:
            p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True)
        else:
            p = subprocess.run(cmd, input=stdin, capture_output=True)
        if check and p.returncode != 0:
            raise RuntimeError(
                f"command failed ({p.returncode}): {' '.join(args[:6])} ...\n"
                f"{p.stderr.decode('utf-8', 'replace')[-3000:]}"
            )
        return p

    def _write_param_file(self, params: dict[str, str]) -> None:
        """
        Write a Pig parameter file inside the container at _PIG_PARAM_FILE.

        Using a param file (pig -param_file) instead of -param k=v on the command line
        avoids any shell-quoting issues with the regex special characters
        (e.g. [ ] ( ) | $ ^ which appear in LINE_REGEX / REQUEST_REGEX / PROTOCOL_REGEX).

        Each line in the file has the form:  KEY=VALUE
        Values may contain any characters; Pig reads the file directly without shell expansion.
        """
        lines = "".join(f"{k}={v}\n" for k, v in params.items())
        # Write the file by piping its content via stdin into 'cat >' inside the container.
        self._exec(
            ["bash", "-c", f"cat > {_PIG_PARAM_FILE}"],
            stdin=lines.encode("utf-8"),
        )

    def _run_pig_script(self, script_name: str, params: dict[str, str]) -> str:
        """
        Write a param file then execute a Pig script on YARN.
        Returns the combined stdout+stderr output.
        """
        self._write_param_file(params)

        script_path = f"{_PIG_SCRIPTS_IN_CONTAINER}/{script_name}"
        # -x mapreduce  = run on YARN (not Pig local mode)
        # -param_file   = safe way to pass regex params (no shell quoting issues)
        cmd = [
            "pig",
            "-x", "mapreduce",
            "-param_file", _PIG_PARAM_FILE,
            "-f", script_path,
        ]
        p = self._exec(cmd)
        return p.stdout.decode("utf-8", "replace") + p.stderr.decode("utf-8", "replace")

    def _spec_params(self) -> dict[str, str]:
        """The three spec regexes as Pig params.
        Escaped with 4 backslashes so that Pig's parameter file reader and
        Pig Latin's string literal parser leave the regex intact for Java.
        """
        return {
            "LINE_REGEX": spec.LINE_REGEX.replace("\\", "\\\\\\\\"),
            "REQUEST_REGEX": spec.REQUEST_REGEX.replace("\\", "\\\\\\\\"),
            "PROTOCOL_REGEX": spec.PROTOCOL_REGEX.replace("\\", "\\\\\\\\"),
        }

    def _count_valid_malformed(self, parsed_hdfs_dir: str) -> tuple[int, int]:
        """
        Count V/M prefix lines in the parse.pig output by cat-ing the HDFS part files.
        Returns (valid_count, malformed_count).
        """
        p = self._exec(
            ["hdfs", "dfs", "-cat", f"{parsed_hdfs_dir}/part-*"],
            check=False,
        )
        text = p.stdout.decode("utf-8", "replace")
        valid = sum(1 for line in text.splitlines() if _V_LINE_RE.match(line))
        malformed = sum(1 for line in text.splitlines() if _M_LINE_RE.match(line))
        return valid, malformed

    # ------------------------------------------------------------------
    # Pipeline interface
    # ------------------------------------------------------------------

    def check_available(self) -> None:
        """Check that (a) docker is reachable, (b) HDFS is up, (c) Pig is installed."""
        # (a) docker / HDFS
        try:
            p = self._exec(["hdfs", "dfs", "-ls", "/"], check=False)
        except FileNotFoundError as e:
            raise PipelineUnavailable("docker CLI not found") from e
        if p.returncode != 0:
            raise PipelineUnavailable(
                "Hadoop cluster not reachable (is 'docker compose up -d' running "
                f"and HDFS out of safe mode?): {p.stderr.decode(errors='replace')[-500:]}"
            )
        # (b) Pig binary present in the container (use `command -v` since `which` is absent in apache/hadoop:3)
        p2 = self._exec(["bash", "-c", "command -v pig"], check=False)
        if p2.returncode != 0:
            raise PipelineUnavailable(
                "Apache Pig is not installed in the namenode container. "
                "Run:  powershell -ExecutionPolicy Bypass -File pig/install_pig.ps1"
            )
        # Ensure MapReduce JobHistoryServer is running (used by Pig client)
        self._exec(["bash", "-c", "pgrep -f JobHistoryServer > /dev/null || mapred --daemon start historyserver"], check=False)
        # (c) Pig scripts directory is mounted in the container
        p3 = self._exec(["ls", _PIG_SCRIPTS_IN_CONTAINER], check=False)
        if p3.returncode != 0:
            raise PipelineUnavailable(
                f"Pig scripts not found at {_PIG_SCRIPTS_IN_CONTAINER} inside the container. "
                "Make sure the docker-compose namenode service has the pig/scripts volume mount."
            )

    def begin_run(self, run_id: str) -> None:
        """Create the HDFS directory tree for this run."""
        self._run_id = run_id
        self._base = f"{config.HDFS_ROOT}/{run_id}"
        # check=False: safe even when the directory doesn't exist yet (e.g. very first run).
        self._exec(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", self._base], check=False)
        self._exec([
            "hdfs", "dfs", "-mkdir", "-p",
            f"{self._base}/raw",
            f"{self._base}/parsed",
            f"{self._base}/out",
        ])

    def process_batch(self, batch: Batch) -> BatchResult:
        """
        Extract + Transform one batch using parse.pig on YARN.

        1. Stream the raw bytes into HDFS (identical to MapReduce Extract step).
        2. Run parse.pig on YARN to parse and clean the records.
        3. Count V/M output lines to determine valid/malformed counts.
        """
        name = f"batch_{batch.batch_id:05d}"
        raw_path = f"{self._base}/raw/{name}.log"
        parsed_path = f"{self._base}/parsed/{name}"

        # ---- Extract: put raw bytes (latin-1 encoded lines) into HDFS ----
        # Same as MapReduce: each line + \n, unmodified.
        payload = b"".join(line + b"\n" for line in batch.lines)
        self._exec(["hdfs", "dfs", "-put", "-f", "-", raw_path], stdin=payload)

        # ---- Transform: run parse.pig ----
        params = {
            **self._spec_params(),
            "INPUT": raw_path,
            "OUTPUT": parsed_path,
            "BATCH_ID": str(batch.batch_id),
        }
        self._run_pig_script("parse.pig", params)

        # ---- Count valid / malformed from output ----
        valid, malformed = self._count_valid_malformed(parsed_path)
        total = valid + malformed

        return BatchResult(total, valid, malformed)

    def run_query(self, query_name: str) -> list[tuple]:
        """
        Run a query Pig script over all parsed batches (glob /etl/{run_id}/parsed/*).
        Read the TSV result from HDFS and convert to the column types that spec.QUERIES expects.
        """
        script_map = {
            "q1_daily_traffic": "q1_daily_traffic.pig",
            "q2_top_resources": "q2_top_resources.pig",
            "q3_hourly_errors": "q3_hourly_errors.pig",
        }
        if query_name not in script_map:
            raise ValueError(f"Unknown query: {query_name}")

        out_dir = f"{self._base}/out/{query_name}"
        params = {
            "INPUT": f"{self._base}/parsed/*",
            "OUTPUT": out_dir,
        }
        self._run_pig_script(script_map[query_name], params)

        # Read results from HDFS
        p = self._exec(["hdfs", "dfs", "-cat", f"{out_dir}/part-*"])
        text = p.stdout.decode("utf-8", "replace")
        rows = [line.split("\t") for line in text.splitlines() if line.strip()]

        # Parse into the tuple types that the controller + loader expect.
        # Column order must match spec.QUERIES[query_name].
        if query_name == "q1_daily_traffic":
            # output: log_date, status_code, request_count, total_bytes
            return [(r[0], int(r[1]), int(r[2]), int(r[3])) for r in rows if len(r) >= 4]

        if query_name == "q2_top_resources":
            # output: resource_path, request_count, total_bytes, distinct_host_count (already ordered by Pig LIMIT 20)
            result = [
                (r[0], int(r[1]), int(r[2]), int(r[3]))
                for r in rows if len(r) >= 4
            ]
            result.sort(key=lambda r: (-r[1], r[0]))
            return result

        if query_name == "q3_hourly_errors":
            # output: log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts
            return [
                (r[0], int(r[1]), int(r[2]), int(r[3]), float(r[4]), int(r[5]))
                for r in rows if len(r) >= 6
            ]

        raise ValueError(query_name)

    def end_run(self, keep_intermediate: bool = False) -> None:
        """Remove all HDFS staging data for this run (unless --keep-intermediate is set)."""
        if not keep_intermediate:
            self._exec(
                ["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", self._base],
                check=False,
            )
