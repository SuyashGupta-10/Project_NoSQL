"""
Canonical ETL specification - the single source of truth shared by every pipeline.

Every pipeline (MongoDB, MapReduce, and in Phase 2 Pig and Hive) receives the regular
expressions below *verbatim* from this module:
  * MongoDB  - the strings are used directly in $regexFind inside the aggregation pipeline
  * MapReduce - the controller passes them to the Java job via the Hadoop Configuration
                (base64-encoded -D properties), so the Java code never hard-codes a pattern
So the same parsing rules are not re-typed per engine; they are executed by each engine.

Portability rules for the patterns (why they look the way they do):
  * No \\s, \\S, \\d, \\w and no '.': their meaning differs between Python, Java and PCRE
    (MongoDB) for non-ASCII characters (e.g. U+0085 or U+00A0 count as whitespace in some
    engines, and Java treats U+0085 as a line terminator for '.').  Only explicit ASCII
    character classes such as [ \\t], [^ \\t], [0-9] and [^\\n] are used.
  * Input bytes are decoded as ISO-8859-1 (latin-1) by every pipeline, so each byte maps
    to exactly one character and decoding can never fail.

--------------------------------------------------------------------------------------
PARSING RULES  (identical in every pipeline)
--------------------------------------------------------------------------------------
R1  One input line = one record.  Lines are split on '\\n' only.  A final line without
    a trailing newline is still a record.  (The Jul95 file ends with such a truncated line.)
R2  A record is WELL-FORMED iff the whole line matches LINE_REGEX.  Otherwise it is
    MALFORMED: it is counted (malformed_records), kept for auditing, and excluded from the
    three queries.  Nothing is silently dropped.
R3  host            = capture 1 (exactly as written, case preserved)
    timestamp       = "YYYY-MM-DD HH:MM:SS ZONE" built from captures 2-8 (server local
                      time as recorded, no timezone conversion; all records are -0400)
    log_date        = "YYYY-MM-DD"   (from the timestamp as recorded)
    log_hour        = HH as an integer 0-23
    status_code     = capture 10 as an integer
    bytes_transferred = capture 11 as an integer, or 0 when it is "-"
R4  The quoted request string (capture 9, greedy so embedded quotes are tolerated) is split
    further:
      http_method      = first whitespace-separated token        (REQUEST_REGEX group 1)
      resource_path    = second token                            (REQUEST_REGEX group 2)
      protocol_version = last token, only if the request has >= 3 tokens and the last
                         token starts with "HTTP/"                (PROTOCOL_REGEX group 1)
    Missing parts become the empty string ''.  A request that cannot be split (e.g. binary
    garbage answered with 400) is still a well-formed record: it really happened and must
    count towards traffic and error statistics.
"""

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# capture groups:   1 host          2 day   3 month   4 year   5 hh   6 mm   7 ss   8 zone
#                   9 request       10 status          11 bytes
LINE_REGEX = (
    r'^([^ \t]+) [^ \t]+ [^ \t]+ '
    r'\[([0-9]{2})/(' + "|".join(MONTHS) + r')/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-][0-9]{4})\] '
    r'"([^\n]*)" ([0-9]{3}) ([0-9]+|-)[ \t]*$'
)

# group 1 http_method, group 2 resource_path
REQUEST_REGEX = r'^[ \t]*([^ \t]+)[ \t]+([^ \t]+)'

# group 1 protocol_version: the last token, if it starts with HTTP/ and there are >= 3 tokens
PROTOCOL_REGEX = r'^[ \t]*[^ \t]+[ \t]+[^ \t]+[^\n]*[ \t](HTTP/[^ \t]*)[ \t]*$'

# Structured record produced by the Transform step, in this field order, by every pipeline.
PARSED_FIELDS = [
    "host", "timestamp", "log_date", "log_hour", "http_method",
    "resource_path", "protocol_version", "status_code", "bytes_transferred",
]

# --------------------------------------------------------------------------------------
# QUERY DEFINITIONS  (identical in every pipeline; all run over well-formed records only)
# --------------------------------------------------------------------------------------
ERROR_STATUS_MIN = 400      # Q3: a request is an error iff 400 <= status_code <= 599
ERROR_STATUS_MAX = 599
TOP_N = 20                  # Q2: top 20 resource paths

QUERIES = {
    # Q1  GROUP BY log_date, status_code ; COUNT(*), SUM(bytes)
    #     ORDER BY log_date, status_code
    "q1_daily_traffic": ["log_date", "status_code", "request_count", "total_bytes"],

    # Q2  GROUP BY resource_path ; COUNT(*), SUM(bytes), COUNT(DISTINCT host)
    #     ORDER BY request_count DESC, resource_path ASC (code-point order) ; LIMIT 20
    #     The explicit tie-break on resource_path makes the top 20 deterministic.
    "q2_top_resources": ["resource_path", "request_count", "total_bytes", "distinct_host_count"],

    # Q3  GROUP BY log_date, log_hour ;
    #     error_request_count  = COUNT(*) WHERE 400 <= status <= 599
    #     total_request_count  = COUNT(*)
    #     error_rate           = error_request_count / total_request_count  (IEEE double, unrounded)
    #     distinct_error_hosts = COUNT(DISTINCT host) WHERE 400 <= status <= 599
    #     Only (date, hour) groups that contain at least one request exist.
    #     ORDER BY log_date, log_hour
    "q3_hourly_errors": ["log_date", "log_hour", "error_request_count",
                         "total_request_count", "error_rate", "distinct_error_hosts"],
}

PIPELINES = ["pig", "mapreduce", "mongodb", "hive"]
