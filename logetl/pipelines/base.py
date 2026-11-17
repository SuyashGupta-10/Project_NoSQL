"""
The contract every execution pipeline implements.

The controller drives all pipelines through exactly these calls, in this order, which is
what makes the backends interchangeable:

    check_available()                 is the engine reachable?            (not timed)
    begin_run(run_id)                 prepare empty staging area          (not timed)
    process_batch(batch)  x N         Extract + Transform one batch       (timed)
    run_query(name)       x 3         aggregate over all parsed batches   (timed)
    end_run(keep)                     drop staging data                   (not timed)

A pipeline must do the parsing/cleaning/aggregation inside its own engine. It only returns
small results (counts for a batch, final result rows for a query) to the controller.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

from ..batching import Batch


@dataclass
class BatchResult:
    record_count: int       # records the engine saw in this batch (must equal batch.size)
    valid_count: int
    malformed_count: int


class PipelineUnavailable(RuntimeError):
    pass


class Pipeline(ABC):
    name: str = ""

    @abstractmethod
    def check_available(self) -> None:
        """Raise PipelineUnavailable with a helpful message if the engine cannot be used."""

    @abstractmethod
    def begin_run(self, run_id: str) -> None: ...

    @abstractmethod
    def process_batch(self, batch: Batch) -> BatchResult: ...

    @abstractmethod
    def run_query(self, query_name: str) -> list[tuple]:
        """Return result rows as tuples in the column order of spec.QUERIES[query_name]."""

    def end_run(self, keep_intermediate: bool = False) -> None:
        pass
