-- =============================================================================
-- q1_daily_traffic.pig  --  Query 1: daily request count and bytes by status
--
-- Parameters:
--   INPUT   HDFS glob for all parsed batch directories  (e.g. /etl/run-id/parsed/*)
--   OUTPUT  HDFS path for query results
--
-- Input lines (from parse.pig):
--   V  batch_id  host  timestamp  log_date  log_hour  http_method  resource_path  protocol_version  status_code  bytes
--   M  ...  (malformed - ignored here)
--
-- Output (tab-separated, sorted by log_date ASC, status_code ASC):
--   log_date  status_code  request_count  total_bytes
-- =============================================================================

parsed = LOAD '$INPUT' USING PigStorage('\t') AS (
    record_type:chararray,
    batch_id:chararray,
    f2:chararray, f3:chararray, f4:chararray, f5:chararray,
    f6:chararray, f7:chararray, f8:chararray, f9:chararray, f10:chararray
);

-- Keep only valid records (V prefix)
valid = FILTER parsed BY record_type == 'V';

-- Extract the fields we need: log_date (f4) and status_code (f9)
-- Schema from parse.pig V line:
--   0:record_type  1:batch_id  2:host  3:timestamp  4:log_date
--   5:log_hour     6:http_method  7:resource_path  8:protocol_version
--   9:status_code  10:bytes_transferred
extracted = FOREACH valid GENERATE
    f4            AS log_date:chararray,
    (int)f9       AS status_code:int,
    1L            AS one:long,
    (long)f10     AS bytes:long;

-- GROUP BY log_date, status_code
grouped = GROUP extracted BY (log_date, status_code);

-- Aggregate: COUNT and SUM(bytes)
aggregated = FOREACH grouped GENERATE
    group.log_date                AS log_date:chararray,
    group.status_code             AS status_code:int,
    SUM(extracted.one)            AS request_count:long,
    SUM(extracted.bytes)          AS total_bytes:long;

-- Sort: log_date ASC, status_code ASC
sorted = ORDER aggregated BY log_date ASC, status_code ASC;

STORE sorted INTO '$OUTPUT' USING PigStorage('\t');
