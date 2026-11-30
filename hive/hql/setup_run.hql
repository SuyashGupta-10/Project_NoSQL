-- ------------------------------------------------------------------------------------
-- Hive pipeline: per-run setup (called from HivePipeline.begin_run, not timed)
--
-- hivevars (all supplied by logetl/pipelines/hive.py):
--   DB        Hive database for this run, e.g. etl_run_20261129_1
--   BASE      HDFS run directory, e.g. /etl/<run_id>
--   LINE_RE / REQ_RE / PROTO_RE   the spec.py regexes (with the (?d) UNIX_LINES flag),
--                                 escaped for a Hive string literal
-- ------------------------------------------------------------------------------------

DROP DATABASE IF EXISTS ${hivevar:DB} CASCADE;
CREATE DATABASE ${hivevar:DB} LOCATION '${hivevar:BASE}/db';

-- Raw lines exactly as the controller sent them: one column, one row per line.
--  * serialization.encoding = ISO-8859-1  -> every byte becomes one character (spec: latin-1 in)
--  * last.column.takes.rest = true        -> a line that happens to contain the default field
--                                            delimiter (\001) is still read whole
--  * null.format = LF                   -> can never occur inside a line, so no line is ever
--                                            turned into NULL (the default backslash-N could be)
CREATE EXTERNAL TABLE ${hivevar:DB}.raw_lines (line STRING)
  PARTITIONED BY (batch_id INT)
  ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
  WITH SERDEPROPERTIES (
    'serialization.encoding'               = 'ISO-8859-1',
    'serialization.last.column.takes.rest' = 'true',
    'serialization.null.format'            = '\n'
  )
  STORED AS TEXTFILE
  LOCATION '${hivevar:BASE}/raw';

-- Structured records (spec.PARSED_FIELDS) plus audit columns.  Malformed records are kept
-- (valid = false, raw_line + byte offset) and excluded from the queries - rule R2.
CREATE TABLE ${hivevar:DB}.parsed_logs (
  valid             BOOLEAN,
  host              STRING,
  `timestamp`       STRING,
  log_date          STRING,
  log_hour          INT,
  http_method       STRING,
  resource_path     STRING,
  protocol_version  STRING,
  status_code       INT,
  bytes_transferred BIGINT,
  raw_offset        BIGINT,   -- byte offset of the line inside its batch file (same as MR)
  raw_line          STRING    -- only set for malformed records
)
PARTITIONED BY (batch_id INT)
STORED AS ORC;

-- Engine-side counts of each batch (records / valid / malformed), written by the same job that parses it.
CREATE TABLE ${hivevar:DB}.batch_counts (
  record_count    BIGINT,
  valid_count     BIGINT,
  malformed_count BIGINT
)
PARTITIONED BY (batch_id INT)
STORED AS TEXTFILE;

-- Self-check: prove Hive received the regexes byte-for-byte.  The controller compares these
-- md5 values with the md5 of the patterns it intended to send.
SELECT 'LOGETL_REGEX_MD5', md5('${hivevar:LINE_RE}'), md5('${hivevar:REQ_RE}'), md5('${hivevar:PROTO_RE}');
