"""Placeholder for the Phase 2 Hive pipeline (Pig is now implemented in pig.py)."""
from .base import Pipeline, PipelineUnavailable

PLAN = {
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
