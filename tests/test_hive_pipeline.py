"""
Unit tests for the Hive pipeline helpers (no Docker needed).
Run:  python -m pytest tests/test_hive_pipeline.py   or   python -m unittest tests.test_hive_pipeline
"""
import hashlib
import re
import unittest

from logetl import spec
from logetl.pipelines import hive


def hive_unescape(s: str) -> str:
    """Python port of Hive's BaseSemanticAnalyzer.unescapeSQLString (the body between the quotes)."""
    out, i = [], 0
    specials = {"0": "\0", "'": "'", '"': '"', "b": "\b", "n": "\n", "r": "\r",
                "t": "\t", "Z": "\x1a", "\\": "\\", "%": "\\%", "_": "\\_"}
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            if s[i + 1] == "u" and re.fullmatch(r"[0-9a-fA-F]{4}", s[i + 2:i + 6] or ""):
                out.append(chr(int(s[i + 2:i + 6], 16))); i += 6; continue
            if re.fullmatch(r"[0-3][0-7]{2}", s[i + 1:i + 4]):
                out.append(chr(int(s[i + 1:i + 4], 8))); i += 4; continue
            nxt = s[i + 1]
            out.append(specials.get(nxt, nxt)); i += 2; continue
        out.append(c); i += 1
    return "".join(out)


class RegexTransport(unittest.TestCase):
    def test_round_trip_through_hive_literal(self):
        for raw in (spec.LINE_REGEX, spec.REQUEST_REGEX, spec.PROTOCOL_REGEX):
            pattern = hive.java_pattern(raw)
            self.assertEqual(hive_unescape(hive.hive_literal(pattern)), pattern)

    def test_unix_lines_flag(self):
        for name in ("LINE_RE", "REQ_RE", "PROTO_RE"):
            self.assertTrue(hive.PATTERNS[name].startswith("(?d)"))

    def test_naive_literal_would_be_wrong(self):
        # Documents WHY escaping is needed: unescaped, Hive would turn \t into a TAB and drop the \ of \[
        self.assertNotEqual(hive_unescape(spec.LINE_REGEX), spec.LINE_REGEX)

    def test_expected_md5_matches_patterns(self):
        for name, md5 in zip(("LINE_RE", "REQ_RE", "PROTO_RE"), hive.EXPECTED_MD5):
            self.assertEqual(hashlib.md5(hive.PATTERNS[name].encode()).hexdigest(), md5)

    def test_unsafe_characters_rejected(self):
        with self.assertRaises(ValueError):
            hive.hive_literal("a;b")
        with self.assertRaises(ValueError):
            hive.hive_literal("${x}")

    def test_spec_values_passed(self):
        self.assertEqual(hive.SPEC_VARS["ERR_MIN"], "400")
        self.assertEqual(hive.SPEC_VARS["ERR_MAX"], "599")
        self.assertEqual(hive.SPEC_VARS["TOP_N"], "20")


class SingleRegexPassTrick(unittest.TestCase):
    """parse_batch.hql rewrites a line with the 11 groups joined by LF and calls it valid iff
    split() yields 11 parts. Emulate that with Python's re (same portable pattern) on real lines."""

    def emulate(self, line: str):
        parts = re.sub(spec.LINE_REGEX, "\n".join(f"\\{i}" for i in range(1, 12)), line).split("\n")
        return len(parts) == 11, parts

    def test_valid_line(self):
        ok, p = self.emulate('199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245')
        self.assertTrue(ok)
        self.assertEqual(p, ["199.72.81.55", "01", "Jul", "1995", "00", "00", "01", "-0400",
                             "GET /history/apollo/ HTTP/1.0", "200", "6245"])

    def test_empty_request_and_dash_bytes(self):
        ok, p = self.emulate('h - - [01/Jul/1995:00:00:01 -0400] "" 404 -')
        self.assertTrue(ok)
        self.assertEqual((p[8], p[10]), ("", "-"))

    def test_malformed_lines(self):
        for line in ("alyssa.p", "", "x - - [01/Jul/1995:00:00:01 -0400] \"GET /\" 200"):
            self.assertFalse(self.emulate(line)[0], line)


class OutputParsing(unittest.TestCase):
    def test_q1(self):
        self.assertEqual(hive.parse_rows("q1_daily_traffic", "1995-07-01\t200\t10\t1234\n"),
                         [("1995-07-01", 200, 10, 1234)])

    def test_q2_sorted_by_rank_and_empty_path(self):
        text = "2\t/b\t5\t50\t3\n1\t/a\t9\t90\t4\n3\t\t5\t0\t1\n"
        self.assertEqual(hive.parse_rows("q2_top_resources", text),
                         [("/a", 9, 90, 4), ("/b", 5, 50, 3), ("", 5, 0, 1)])

    def test_q3_doubles(self):
        text = "1995-08-01\t0\t3\t2000\t0.0015\t2\n1995-08-01\t1\t1\t9999\t1.0001000100010001E-4\t1\n"
        rows = hive.parse_rows("q3_hourly_errors", text)
        self.assertEqual(rows[0], ("1995-08-01", 0, 3, 2000, 0.0015, 2))
        self.assertEqual(rows[1][4], 1 / 9999)

    def test_counts(self):
        out = "LOGETL_COUNTS\t10\t9\t1\n"
        r = hive.parse_counts(out)
        self.assertEqual((r.record_count, r.valid_count, r.malformed_count), (10, 9, 1))
        with self.assertRaises(RuntimeError):
            hive.parse_counts("nothing here")

    def test_db_name(self):
        self.assertEqual(hive.hive_db_name("Run-2026-11-29.1"), "etl_run_2026_11_29_1")


if __name__ == "__main__":
    unittest.main()
