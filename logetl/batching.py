"""
Batching - splits the raw input into batches of N input log records.

What the controller does here is *framing only*: it reads raw bytes and groups whole lines.
It never parses, cleans, filters or converts a record; every line (including malformed and
truncated ones) is handed to the selected pipeline exactly as it appears in the file.

Rules (spec):
  * batch size  = number of input log records (lines) per batch
  * batch ids   start at 1 and increase by 1
  * the input files are treated as ONE logical stream in the order given, so a batch may
    span the Jul95 -> Aug95 boundary; batch counts are therefore ceil(total / batch_size)
  * the last batch may be smaller and is still a valid batch
  * lines are framed per file: a final line without '\\n' (Jul95 ends with the truncated
    record "alyssa.p") is a record of its own and is never glued to the next file's first line
"""
from __future__ import annotations

import gzip
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator


@dataclass
class Batch:
    batch_id: int
    lines: list[bytes]          # raw lines, without the trailing b"\n"

    @property
    def size(self) -> int:
        return len(self.lines)


def _open(path: Path):
    # Decompression is the only transformation the project statement allows outside the pipeline.
    return gzip.open(path, "rb") if path.suffix == ".gz" else open(path, "rb")


def iter_records(paths: list[Path]) -> Iterator[bytes]:
    for path in paths:
        with _open(path) as fh:
            for raw in fh:
                yield raw[:-1] if raw.endswith(b"\n") else raw


def iter_batches(paths: list[Path], batch_size: int) -> Iterator[Batch]:
    if batch_size <= 0:
        raise ValueError("batch size must be a positive number of records")
    batch_id, buf = 1, []
    for line in iter_records(paths):
        buf.append(line)
        if len(buf) == batch_size:
            yield Batch(batch_id, buf)
            batch_id, buf = batch_id + 1, []
    if buf:                                  # final, possibly smaller, batch
        yield Batch(batch_id, buf)
