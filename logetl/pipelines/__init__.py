from .base import Pipeline, PipelineUnavailable, BatchResult


class _StandaloneMapReduce(Pipeline):
    """The MapReduce pipeline (Melvin Infant A) is a standalone Hadoop Streaming runner in mapreduce/."""
    name = "mapreduce"

    def check_available(self) -> None:
        raise PipelineUnavailable(
            "The MapReduce pipeline runs with its own runner (Hadoop Streaming):\n"
            "  python mapreduce/run_etl.py --pipeline mapreduce --input data/NASA_access_log_Jul95 "
            "data/NASA_access_log_Aug95 --batch-size 500000 --mode hadoop --db postgres\n"
            "See mapreduce/README.md.")

    def begin_run(self, run_id):
        raise NotImplementedError

    def process_batch(self, batch):
        raise NotImplementedError

    def run_query(self, query_name):
        raise NotImplementedError


def get_pipeline(name: str) -> Pipeline:
    """Factory: the only place that maps a pipeline name to an implementation."""
    if name == "mongodb":
        from .mongodb import MongoPipeline
        return MongoPipeline()
    if name == "mapreduce":
        return _StandaloneMapReduce()
    if name == "pig":
        from .pig import PigPipeline
        return PigPipeline()
    if name == "hive":
        from .hive import HivePipeline
        return HivePipeline()
    raise ValueError(f"unknown pipeline {name!r}")


IMPLEMENTED = {"mongodb", "mapreduce", "pig", "hive"}

__all__ = ["Pipeline", "PipelineUnavailable", "BatchResult", "get_pipeline", "IMPLEMENTED"]
