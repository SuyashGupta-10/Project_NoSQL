-- =============================================================================
-- parse.pig  --  Extract + Transform one raw batch
--
-- Parameters (passed with -param on the command line):
--   INPUT       HDFS path of the raw batch file  (e.g. /etl/run-id/raw/batch_00001.log)
--   OUTPUT      HDFS path for parsed output       (e.g. /etl/run-id/parsed/batch_00001)
--   BATCH_ID    integer id of this batch
--   LINE_REGEX  the full LINE_REGEX from spec.py  (11 capture groups)
--   REQUEST_REGEX   REQUEST_REGEX from spec.py    (2 capture groups)
--   PROTOCOL_REGEX  PROTOCOL_REGEX from spec.py   (1 capture group)
--
-- Output schema (tab-separated TSV, two record types):
--   V  batch_id  host  timestamp  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes_transferred
--   M  batch_id  raw_line
--   (V = valid, M = malformed)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. LOAD raw lines from HDFS (latin-1 so every byte is one character)
-- ---------------------------------------------------------------------------
raw = LOAD '$INPUT' USING PigStorage('\n') AS (raw_line:chararray);

-- Add a row number for auditing using RANK.
-- RANK adds a leading column named 'rank_raw' (Pig default: rank_<alias>).
raw_ranked = RANK raw;
-- raw_ranked schema: (rank_raw:long, raw_line:chararray)

-- ---------------------------------------------------------------------------
-- 2. Apply LINE_REGEX to every line (R2: well-formed iff whole line matches)
-- ---------------------------------------------------------------------------
-- REGEX_EXTRACT_ALL returns a tuple of all capture groups, or NULL if no match.
-- Capture groups (0-indexed in the Pig tuple):
--   0: host      1: day    2: month_name  3: year
--   4: hh        5: mi     6: ss          7: zone
--   8: request   9: status 10: bytes
parsed_attempt = FOREACH raw_ranked GENERATE
    rank_raw                        AS line_no:long,
    raw_line                        AS raw_line:chararray,
    REGEX_EXTRACT_ALL(raw_line, '$LINE_REGEX') AS captures:tuple(
        host:chararray, day:chararray, month_name:chararray, year:chararray,
        hh:chararray, mi:chararray, ss:chararray, zone:chararray,
        request:chararray, status:chararray, bytes_field:chararray
    );

-- ---------------------------------------------------------------------------
-- 3. Split into well-formed (V) and malformed (M) records
-- ---------------------------------------------------------------------------
-- A record is malformed if captures IS NULL (regex did not match).
well_formed = FILTER parsed_attempt BY captures IS NOT NULL;
malformed   = FILTER parsed_attempt BY captures IS NULL;

-- ---------------------------------------------------------------------------
-- 4. Transform well-formed records (R3 + R4)
-- ---------------------------------------------------------------------------

-- 4a. Month name -> 2-digit number string using Pig ternary conditionals.
-- (Pig has no CASE/SWITCH; chained ternary is the idiomatic approach.)
with_month_num = FOREACH well_formed GENERATE
    line_no,
    captures.host           AS host:chararray,
    captures.day            AS day:chararray,
    captures.year           AS year:chararray,
    captures.hh             AS hh:chararray,
    captures.mi             AS mi:chararray,
    captures.ss             AS ss:chararray,
    captures.zone           AS zone:chararray,
    captures.request        AS request:chararray,
    captures.status         AS status:chararray,
    captures.bytes_field    AS bytes_field:chararray,
    -- Month name -> two-digit month number (R3)
    (captures.month_name == 'Jan' ? '01' :
     captures.month_name == 'Feb' ? '02' :
     captures.month_name == 'Mar' ? '03' :
     captures.month_name == 'Apr' ? '04' :
     captures.month_name == 'May' ? '05' :
     captures.month_name == 'Jun' ? '06' :
     captures.month_name == 'Jul' ? '07' :
     captures.month_name == 'Aug' ? '08' :
     captures.month_name == 'Sep' ? '09' :
     captures.month_name == 'Oct' ? '10' :
     captures.month_name == 'Nov' ? '11' : '12') AS mm:chararray;

-- 4b. Build log_date and timestamp strings (R3).
-- NOTE: Pig CONCAT() takes exactly 2 arguments; nesting is required for 3+ parts.
with_dates = FOREACH with_month_num GENERATE
    line_no,
    host,
    hh,
    request,
    status,
    bytes_field,
    -- log_date = "YYYY-MM-DD"
    CONCAT(CONCAT(CONCAT(year, '-'), CONCAT(mm, '-')), day)   AS log_date:chararray,
    -- timestamp = "YYYY-MM-DD HH:MI:SS ZONE"
    CONCAT(
        CONCAT(CONCAT(CONCAT(year, '-'), CONCAT(mm, '-')), day),
        CONCAT(CONCAT(CONCAT(CONCAT(' ', hh), ':'), CONCAT(mi, ':')),
               CONCAT(CONCAT(ss, ' '), zone))
    )                                                          AS timestamp_str:chararray,
    (int)hh                                                    AS log_hour:int;

-- 4c. Apply REQUEST_REGEX and PROTOCOL_REGEX to extract method/path/protocol (R4).
with_request = FOREACH with_dates GENERATE
    line_no,
    host,
    timestamp_str,
    log_date,
    log_hour,
    request,
    status,
    bytes_field,
    REGEX_EXTRACT(request, '$REQUEST_REGEX', 1)  AS http_method:chararray,
    REGEX_EXTRACT(request, '$REQUEST_REGEX', 2)  AS resource_path:chararray,
    REGEX_EXTRACT(request, '$PROTOCOL_REGEX', 1) AS protocol_version:chararray;

-- 4d. Replace NULLs with '' (R4: missing parts become empty string)
--     and convert status/bytes (R3: bytes '-' -> 0).
valid_records = FOREACH with_request GENERATE
    '$BATCH_ID'                                             AS batch_id:chararray,
    host,
    timestamp_str                                           AS timestamp_str:chararray,
    log_date,
    log_hour,
    (http_method      IS NULL ? '' : http_method)          AS http_method:chararray,
    (resource_path    IS NULL ? '' : resource_path)        AS resource_path:chararray,
    (protocol_version IS NULL ? '' : protocol_version)     AS protocol_version:chararray,
    (int)status                                             AS status_code:int,
    (bytes_field == '-' ? 0L : (long)bytes_field)          AS bytes_transferred:long;

-- ---------------------------------------------------------------------------
-- 5. Emit output records
-- ---------------------------------------------------------------------------
-- Well-formed records: prefix "V", then 10 tab-separated fields.
-- NOTE: CONCAT() takes 2 args; we build the TSV line with nested CONCATs.
valid_out = FOREACH valid_records GENERATE
    CONCAT(
        CONCAT(
            CONCAT(CONCAT(CONCAT(CONCAT('V', '\t'), CONCAT(batch_id, '\t')),
                          CONCAT(CONCAT(host, '\t'), CONCAT(timestamp_str, '\t'))),
                   CONCAT(CONCAT(log_date, '\t'), CONCAT((chararray)log_hour, '\t'))),
            CONCAT(CONCAT(http_method, '\t'), CONCAT(resource_path, '\t'))
        ),
        CONCAT(CONCAT(protocol_version, '\t'),
               CONCAT((chararray)status_code, CONCAT('\t', (chararray)bytes_transferred)))
    ) AS out_line:chararray;

-- Malformed records: prefix "M".
malformed_out = FOREACH malformed GENERATE
    CONCAT(CONCAT(CONCAT('M', '\t'), CONCAT('$BATCH_ID', '\t')), raw_line)
    AS out_line:chararray;

-- Union valid and malformed and store.
all_out = UNION valid_out, malformed_out;

STORE all_out INTO '$OUTPUT' USING PigStorage('\n');
