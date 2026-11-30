#!/usr/bin/env python3
"""Hadoop-Streaming mapper/reducer for the 3 mandatory queries.

Usage (streaming style):  python3 mr_jobs.py map|reduce q1|q2|q3

Parsing rules (must be identical in every pipeline):
  * blank line            -> ignored (not a record)
  * regex mismatch        -> malformed (counted, reported, never dropped silently)
  * request with < 2 tokens -> VALID record, empty method/path (team rule R4)
  * bytes '-'             -> 0
  * protocol missing      -> '' (empty)
  * error request         -> status in 400..599
"""
import os
import re
import sys

MONTHS = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
     "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}

# Regexes copied verbatim from the team spec (logetl/spec.py): ASCII-only classes.
LINE_RE = re.compile(
    r'^([^ \t]+) [^ \t]+ [^ \t]+ \[([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/'
    r'([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-][0-9]{4})\] "([^\n]*)" '
    r'([0-9]{3}) ([0-9]+|-)[ \t]*$')
REQUEST_RE = re.compile(r'^[ \t]*([^ \t]+)[ \t]+([^ \t]+)')
PROTOCOL_RE = re.compile(r'^[ \t]*[^ \t]+[ \t]+[^ \t]+[^\n]*[ \t](HTTP/[^ \t]*)[ \t]*$')


def parse_line(line):
    """Return dict of structured fields or None if malformed (R2).
    One-token / odd requests are still valid records with empty method/path (R4)."""
    m = LINE_RE.match(line)
    if not m:
        return None
    host, dd, mon, yyyy, hh, _mi, _ss, _tz, req, status, nbytes = m.groups()
    rm = REQUEST_RE.match(req)
    pm = PROTOCOL_RE.match(req)
    return {
        "host": host,
        "log_date": "%s-%02d-%s" % (yyyy, MONTHS[mon], dd),
        "log_hour": int(hh),
        "method": rm.group(1) if rm else "",
        "path": rm.group(2) if rm else "",
        "protocol": pm.group(1) if pm else "",
        "status": int(status),
        "bytes": 0 if nbytes == "-" else int(nbytes),
    }


def batch_id_of_input():
    """Batch file name looks like batch_0007.log -> 7."""
    f = (os.environ.get("mapreduce_map_input_file")
         or os.environ.get("map_input_file") or "")
    m = re.search(r"batch_(\d+)", f)
    return int(m.group(1)) if m else 0


def read_lines():
    for raw in sys.stdin.buffer:
        yield raw.decode("latin-1").rstrip("\r\n")


# ------------------------------ MAPPERS ------------------------------
def mapper(q):
    bid = batch_id_of_input()
    for line in read_lines():
        if not line.strip():
            continue
        r = parse_line(line)
        if q == "q1":  # meta counters are emitted by q1 only
            print("T\t1")
            print("B|%d\t1" % bid)
            if r is None:
                print("M|%d\t1" % bid)
                continue
            print("D|%s|%d\t%d" % (r["log_date"], r["status"], r["bytes"]))
        elif r is None:
            continue
        elif q == "q2":
            print("%s\t%s|%d" % (r["path"], r["host"], r["bytes"]))
        elif q == "q3":
            print("%s|%d\t%s|%d" % (r["log_date"], r["log_hour"],
                                    r["host"], r["status"]))


# ------------------------------ REDUCERS -----------------------------
def groups():
    cur, vals = None, []
    for line in read_lines():
        k, _, v = line.partition("\t")
        if k != cur and cur is not None:
            yield cur, vals
            vals = []
        cur = k
        vals.append(v)
    if cur is not None:
        yield cur, vals


def reducer(q):
    if q == "q1":
        for k, vals in groups():
            if k.startswith("D|"):
                _, d, s = k.split("|")
                print("D\t%s\t%s\t%d\t%d" % (d, s, len(vals), sum(int(v) for v in vals)))
            else:  # T, M, B|id -> simple counts
                print("%s\t%d" % (k, sum(int(v) for v in vals)))
    elif q == "q2":
        rows = []
        for path, vals in groups():
            hosts, tot = set(), 0
            for v in vals:
                h, _, b = v.rpartition("|")
                hosts.add(h)
                tot += int(b)
            rows.append((path, len(vals), tot, len(hosts)))
        rows.sort(key=lambda r: (-r[1], r[0]))  # tie-break: path ascending
        for r in rows[:20]:
            print("%s\t%d\t%d\t%d" % r)
    elif q == "q3":
        for k, vals in groups():
            d, h = k.split("|")
            total, err, ehosts = len(vals), 0, set()
            for v in vals:
                host, _, st = v.rpartition("|")
                if 400 <= int(st) <= 599:
                    err += 1
                    ehosts.add(host)
            print("%s\t%s\t%d\t%d\t%.6f\t%d" % (d, h, err, total, err / total, len(ehosts)))


if __name__ == "__main__":
    mode, query = sys.argv[1], sys.argv[2]
    (mapper if mode == "map" else reducer)(query)
