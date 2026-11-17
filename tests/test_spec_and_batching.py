"""
Unit tests for the canonical parsing rules (spec.py) and for batch framing.

`reference_parse` is a plain-Python reading of rules R1-R4. It is NOT a pipeline (it is never
used by the tool); it documents the expected behaviour on the tricky lines of the real dataset
so that every engine implementation can be checked against the same expectations.
"""
import re
from pathlib import Path

import pytest

from logetl import spec
from logetl.batching import iter_batches

FIXTURE = Path(__file__).parent / "fixtures" / "edge_cases.log"
LINE = re.compile(spec.LINE_REGEX)
REQ = re.compile(spec.REQUEST_REGEX)
PROTO = re.compile(spec.PROTOCOL_REGEX)


def reference_parse(line: str):
    m = LINE.search(line)
    if not m:
        return None
    host, day, mon, year, hh, mi, ss, zone, req, status, by = m.groups()
    date = f"{year}-{spec.MONTHS.index(mon) + 1:02d}-{day}"
    r, p = REQ.search(req), PROTO.search(req)
    return {
        "host": host, "timestamp": f"{date} {hh}:{mi}:{ss} {zone}", "log_date": date,
        "log_hour": int(hh), "http_method": r.group(1) if r else "", "resource_path": r.group(2) if r else "",
        "protocol_version": p.group(1) if p else "", "status_code": int(status),
        "bytes_transferred": 0 if by == "-" else int(by),
    }


def test_normal_line():
    rec = reference_parse('199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245')
    assert rec == {"host": "199.72.81.55", "timestamp": "1995-07-01 00:00:01 -0400", "log_date": "1995-07-01",
                   "log_hour": 0, "http_method": "GET", "resource_path": "/history/apollo/",
                   "protocol_version": "HTTP/1.0", "status_code": 200, "bytes_transferred": 6245}


@pytest.mark.parametrize("line, method, path, proto, status, nbytes", [
    # bytes '-' -> 0, spaces inside the URL: path = 2nd token, protocol = last token
    ('h - - [01/Jul/1995:10:42:09 -0400] "GET /finger @net.com HTTP/1.0" 404 -', "GET", "/finger", "HTTP/1.0", 404, 0),
    # no protocol (only 2 tokens)
    ('h - - [01/Jul/1995:00:51:31 -0400] "GET /ksc.html" 200 7074', "GET", "/ksc.html", "", 200, 7074),
    # embedded double quote inside the request (greedy capture)
    ('h - - [03/Jul/1995:02:41:15 -0400] "GET /images/" HTTP/1.0" 404 -', "GET", '/images/"', "HTTP/1.0", 404, 0),
    # one-token garbage request: still a well-formed record, method/path empty
    ('h - - [20/Jul/1995:07:34:34 -0400] "1/history/apollo/images/" 400 -', "", "", "", 400, 0),
    # last token is not HTTP/... -> no protocol
    ('h - - [19/Aug/1995:21:17:27 -0400] "GET /shuttle/countdown> The Shuttle launch</a><hr>" 404 -',
     "GET", "/shuttle/countdown>", "", 404, 0),
    # "/HTTP/1.0" glued to the path is not a protocol token
    ('h - - [08/Jul/1995:23:46:35 -0400] "GET /HTTP/1.0" 404 -', "GET", "/HTTP/1.0", "", 404, 0),
    # tab inside the request separates tokens; latin-1 characters are kept as-is
    ('h - - [07/Jul/1995:17:49:26 -0400] "GET /orbiters/\x86b\t\x0c HTTP/1.0" 404 -',
     "GET", "/orbiters/\x86b", "HTTP/1.0", 404, 0),
])
def test_request_rules(line, method, path, proto, status, nbytes):
    rec = reference_parse(line)
    assert (rec["http_method"], rec["resource_path"], rec["protocol_version"],
            rec["status_code"], rec["bytes_transferred"]) == (method, path, proto, status, nbytes)


@pytest.mark.parametrize("line", [
    "alyssa.p",                                                         # truncated record (end of Jul95)
    "",                                                                 # empty line
    'h - - [01/Foo/1995:00:00:01 -0400] "GET / HTTP/1.0" 200 1',       # unknown month
    'h - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 200 12a',     # non-numeric bytes
    'h - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 2000 1',      # 4-digit status
])
def test_malformed(line):
    assert reference_parse(line) is None


def test_whitespace_classes_are_ascii_only():
    # U+0085 / U+00A0 must NOT act as separators (Python's \s would treat them as whitespace)
    rec = reference_parse('h - - [01/Jul/1995:00:00:01 -0400] "GET /a\x85b\xa0c HTTP/1.0" 200 1')
    assert rec["resource_path"] == "/a\x85b\xa0c"


def test_fixture_counts():
    lines = list(iter_batches([FIXTURE], 1000))[0].lines
    parsed = [reference_parse(l.decode("latin-1")) for l in lines]
    assert len(lines) == 63
    assert sum(p is None for p in parsed) == 1          # only the truncated "alyssa.p"


def test_batching_sizes_and_ids():
    batches = list(iter_batches([FIXTURE], 10))
    assert [b.batch_id for b in batches] == [1, 2, 3, 4, 5, 6, 7]
    assert [b.size for b in batches] == [10] * 6 + [3]    # last, smaller batch is still a batch
    assert sum(b.size for b in batches) / len(batches) == 63 / 7


def test_missing_final_newline_is_not_glued_to_next_file(tmp_path):
    a, b = tmp_path / "a.log", tmp_path / "b.log"
    a.write_bytes(b"line1\nalyssa.p")                    # no trailing newline, like Jul95
    b.write_bytes(b"line3\n")
    lines = [l for batch in iter_batches([a, b], 2) for l in batch.lines]
    assert lines == [b"line1", b"alyssa.p", b"line3"]
