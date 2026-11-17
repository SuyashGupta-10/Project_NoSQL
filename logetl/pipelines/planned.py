"""Placeholders for the Phase 2 pipelines so the interface already lists all four choices."""
from .base import Pipeline, PipelineUnavailable

PLAN = {
    "pig": "Phase 2: Pig Latin script per batch (REGEX_EXTRACT_ALL with spec.LINE_REGEX) "
           "storing parsed batches on HDFS, then GROUP/COUNT/DISTINCT scripts for Q1-Q3, "
           "running on the same YARN cluster.",
    "hive": "Phase 2: external table over each raw batch (RegexSerDe / regexp_extract with "
            "spec.LINE_REGEX), INSERT INTO a parsed table partitioned by batch_id, then "
            "HiveQL GROUP BY queries for Q1-Q3 on the same Hadoop cluster.",
}


class PlannedPipeline(Pipeline):
    def __init__(self, name: str):
        self.name = name

    def check_available(self) -> None:
        raise PipelineUnavailable(f"The {self.name} pipeline is not implemented yet. {PLAN[self.name]}")

    def begin_run(self, run_id):
        raise NotImplementedError

    def process_batch(self, batch):
        raise NotImplementedError

    def run_query(self, query_name):
        raise NotImplementedError
