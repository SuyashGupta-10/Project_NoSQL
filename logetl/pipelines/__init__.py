from .base import Pipeline, PipelineUnavailable, BatchResult


def get_pipeline(name: str) -> Pipeline:
    """Factory: the only place that maps a pipeline name to an implementation."""
    if name == "mongodb":
        from .mongodb import MongoPipeline
        return MongoPipeline()
    if name == "mapreduce":
        from .mapreduce import MapReducePipeline
        return MapReducePipeline()
    if name in ("pig", "hive"):
        from .planned import PlannedPipeline
        return PlannedPipeline(name)
    raise ValueError(f"unknown pipeline {name!r}")


IMPLEMENTED = {"mongodb", "mapreduce"}

__all__ = ["Pipeline", "PipelineUnavailable", "BatchResult", "get_pipeline", "IMPLEMENTED"]
