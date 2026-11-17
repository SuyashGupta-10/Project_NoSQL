"""
MongoDB pipeline - all parsing and aggregation run inside mongod as aggregation pipelines.

Per batch (Extract + Transform):
  1. insert the batch's raw lines, unmodified, into the staging collection `raw_lines`
     ({batch_id, line_no, raw})
  2. one aggregation over that batch:
       $regexFind(spec.LINE_REGEX)  -> captures, or null => malformed
       $regexFind(spec.REQUEST_REGEX / PROTOCOL_REGEX) on the request string
       month name -> number, "-" -> 0, string -> int/long conversions
       $merge into `parsed_logs`  (well-formed docs: valid=true + the 9 fields;
                                   malformed docs: valid=false + raw line, kept for auditing)
  3. count valid / malformed for the batch inside MongoDB, then delete the batch's raw lines

Queries (over every parsed batch): $match valid -> $group (two-level $group for the
distinct-host counts, which avoids building large $addToSet arrays) -> $sort [-> $limit].
"""
from __future__ import annotations

from pymongo import ASCENDING, MongoClient
from pymongo.errors import PyMongoError

from .. import config, spec
from ..batching import Batch
from .base import BatchResult, Pipeline, PipelineUnavailable

INSERT_CHUNK = 20_000
MONTH_NUMBERS = [f"{i:02d}" for i in range(1, 13)]


def _cap(i: int):
    """i-th capture group (0-based) of the line regex."""
    return {"$arrayElemAt": ["$m.captures", i]}


def parse_stage(batch_id: int) -> list[dict]:
    """The Transform step as a MongoDB aggregation pipeline (rules R1-R4 of spec.py)."""
    is_error_free = {"$ne": ["$m", None]}
    request = _cap(8)
    return [
        {"$match": {"batch_id": batch_id}},
        {"$project": {
            "_id": 0, "batch_id": 1, "line_no": 1, "raw": 1,
            "m": {"$regexFind": {"input": "$raw", "regex": spec.LINE_REGEX}},
        }},
        {"$project": {
            "batch_id": 1, "line_no": 1, "raw": 1,
            "valid": is_error_free,
            "host": _cap(0), "day": _cap(1), "mon": _cap(2), "year": _cap(3),
            "hh": _cap(4), "mi": _cap(5), "ss": _cap(6), "zone": _cap(7),
            "request": request, "status": _cap(9), "bytes": _cap(10),
        }},
        {"$addFields": {
            "mm": {"$arrayElemAt": [MONTH_NUMBERS, {"$indexOfArray": [spec.MONTHS, "$mon"]}]},
            "req": {"$regexFind": {"input": "$request", "regex": spec.REQUEST_REGEX}},
            "proto": {"$regexFind": {"input": "$request", "regex": spec.PROTOCOL_REGEX}},
        }},
        {"$addFields": {"log_date": {"$concat": ["$year", "-", "$mm", "-", "$day"]}}},
        {"$replaceWith": {"$cond": [
            "$valid",
            {   # well-formed record: the 9 structured fields of spec.PARSED_FIELDS
                "batch_id": "$batch_id", "line_no": "$line_no", "valid": True,
                "host": "$host",
                "timestamp": {"$concat": ["$log_date", " ", "$hh", ":", "$mi", ":", "$ss", " ", "$zone"]},
                "log_date": "$log_date",
                "log_hour": {"$toInt": "$hh"},
                "http_method": {"$ifNull": [{"$arrayElemAt": ["$req.captures", 0]}, ""]},
                "resource_path": {"$ifNull": [{"$arrayElemAt": ["$req.captures", 1]}, ""]},
                "protocol_version": {"$ifNull": [{"$arrayElemAt": ["$proto.captures", 0]}, ""]},
                "status_code": {"$toInt": "$status"},
                "bytes_transferred": {"$cond": [{"$eq": ["$bytes", "-"]}, {"$toLong": 0}, {"$toLong": "$bytes"}]},
            },
            {   # malformed record: counted and kept, never silently dropped
                "batch_id": "$batch_id", "line_no": "$line_no", "valid": False, "raw": "$raw",
            },
        ]}},
        {"$merge": {"into": "parsed_logs", "whenMatched": "fail", "whenNotMatched": "insert"}},
    ]


IS_ERROR = {"$and": [{"$gte": ["$status_code", spec.ERROR_STATUS_MIN]},
                     {"$lte": ["$status_code", spec.ERROR_STATUS_MAX]}]}

QUERY_PIPELINES = {
    "q1_daily_traffic": [
        {"$match": {"valid": True}},
        {"$group": {"_id": {"d": "$log_date", "s": "$status_code"},
                    "request_count": {"$sum": 1},
                    "total_bytes": {"$sum": "$bytes_transferred"}}},
        {"$sort": {"_id.d": 1, "_id.s": 1}},
    ],
    "q2_top_resources": [
        {"$match": {"valid": True}},
        # level 1: one group per (path, host)  -> number of level-1 groups per path = distinct hosts
        {"$group": {"_id": {"p": "$resource_path", "h": "$host"},
                    "n": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
        {"$group": {"_id": "$_id.p",
                    "request_count": {"$sum": "$n"},
                    "total_bytes": {"$sum": "$b"},
                    "distinct_host_count": {"$sum": 1}}},
        {"$sort": {"request_count": -1, "_id": 1}},      # tie-break on path (binary order)
        {"$limit": spec.TOP_N},
    ],
    "q3_hourly_errors": [
        {"$match": {"valid": True}},
        {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "host": "$host"},
                    "total": {"$sum": 1},
                    "errors": {"$sum": {"$cond": [IS_ERROR, 1, 0]}}}},
        {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                    "total_request_count": {"$sum": "$total"},
                    "error_request_count": {"$sum": "$errors"},
                    "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$errors", 0]}, 1, 0]}}}},
        {"$addFields": {"error_rate": {"$divide": ["$error_request_count", "$total_request_count"]}}},
        {"$sort": {"_id.d": 1, "_id.h": 1}},
    ],
}


class MongoPipeline(Pipeline):
    name = "mongodb"

    def __init__(self):
        self.client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=5000)
        self.db = self.client[config.MONGO_DB]

    def check_available(self) -> None:
        try:
            self.client.admin.command("ping")
        except PyMongoError as e:
            raise PipelineUnavailable(f"MongoDB not reachable at {config.MONGO_URI}: {e}. "
                                      "Start it with 'docker compose up -d'.") from e

    def begin_run(self, run_id: str) -> None:
        self.run_id = run_id
        self.db.raw_lines.drop()
        self.db.parsed_logs.drop()
        self.db.raw_lines.create_index([("batch_id", ASCENDING)])

    def process_batch(self, batch: Batch) -> BatchResult:
        # Extract: load raw lines unmodified (latin-1 keeps every byte as one character)
        docs = [{"batch_id": batch.batch_id, "line_no": i, "raw": line.decode("latin-1")}
                for i, line in enumerate(batch.lines, start=1)]
        for i in range(0, len(docs), INSERT_CHUNK):
            self.db.raw_lines.insert_many(docs[i:i + INSERT_CHUNK], ordered=False)
        # Transform: parse inside MongoDB
        self.db.raw_lines.aggregate(parse_stage(batch.batch_id), allowDiskUse=True)
        counts = {d["_id"]: d["n"] for d in self.db.parsed_logs.aggregate([
            {"$match": {"batch_id": batch.batch_id}},
            {"$group": {"_id": "$valid", "n": {"$sum": 1}}},
        ])}
        self.db.raw_lines.delete_many({"batch_id": batch.batch_id})
        valid, malformed = counts.get(True, 0), counts.get(False, 0)
        return BatchResult(valid + malformed, valid, malformed)

    def run_query(self, query_name: str) -> list[tuple]:
        docs = self.db.parsed_logs.aggregate(QUERY_PIPELINES[query_name], allowDiskUse=True)
        if query_name == "q1_daily_traffic":
            return [(d["_id"]["d"], d["_id"]["s"], d["request_count"], d["total_bytes"]) for d in docs]
        if query_name == "q2_top_resources":
            return [(d["_id"], d["request_count"], d["total_bytes"], d["distinct_host_count"]) for d in docs]
        if query_name == "q3_hourly_errors":
            return [(d["_id"]["d"], d["_id"]["h"], d["error_request_count"], d["total_request_count"],
                     d["error_rate"], d["distinct_error_hosts"]) for d in docs]
        raise ValueError(query_name)

    def end_run(self, keep_intermediate: bool = False) -> None:
        if not keep_intermediate:
            self.db.raw_lines.drop()
            self.db.parsed_logs.drop()
