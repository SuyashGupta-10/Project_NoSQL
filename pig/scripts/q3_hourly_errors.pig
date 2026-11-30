-- =============================================================================
-- q3_hourly_errors.pig  --  Query 3: hourly error statistics per (date, hour)
--
-- Parameters:
--   INPUT   HDFS glob for all parsed batch directories
--   OUTPUT  HDFS path for query results
--
-- A request is an "error" iff 400 <= status_code <= 599.
--
-- Output columns (tab-separated, sorted by log_date ASC, log_hour ASC):
--   log_date  log_hour  error_request_count  total_request_count  error_rate  distinct_error_hosts
--
-- Algorithm (matches MongoDB two-level group and MapReduce reducer logic):
--   Step 1: Group by (log_date, log_hour, host).
--           Per group: count all requests, count error requests.
--   Step 2: Group by (log_date, log_hour).
--           Aggregate: total_request_count, error_request_count,
--           distinct_error_hosts = count of step-1 groups where error_count > 0.
--   Step 3: Compute error_rate = error_request_count / total_request_count.
--   Step 4: Sort by log_date ASC, log_hour ASC.
-- =============================================================================

parsed = LOAD '$INPUT' USING PigStorage('\t') AS (
    record_type:chararray,
    batch_id:chararray,
    f2:chararray, f3:chararray, f4:chararray, f5:chararray,
    f6:chararray, f7:chararray, f8:chararray, f9:chararray, f10:chararray
);

-- Keep only valid records
valid = FILTER parsed BY record_type == 'V';

-- Extract fields:
-- f2=host, f4=log_date, f5=log_hour, f9=status_code
extracted = FOREACH valid GENERATE
    f2            AS host:chararray,
    f4            AS log_date:chararray,
    (int)f5       AS log_hour:int,
    (int)f9       AS status_code:int,
    1L            AS one:long,
    -- is_error: 1 if status_code is 400-599, else 0
    ((int)f9 >= 400 AND (int)f9 <= 599 ? 1L : 0L) AS is_error:long;

-- ---- Step 1: Group by (log_date, log_hour, host) ----
by_date_hour_host = GROUP extracted BY (log_date, log_hour, host);

date_hour_host_agg = FOREACH by_date_hour_host GENERATE
    group.log_date        AS log_date:chararray,
    group.log_hour        AS log_hour:int,
    group.host            AS host:chararray,
    SUM(extracted.one)    AS total:long,
    SUM(extracted.is_error) AS errors:long;

-- ---- Step 2: Group by (log_date, log_hour) ----
by_date_hour = GROUP date_hour_host_agg BY (log_date, log_hour);

date_hour_agg = FOREACH by_date_hour {
    -- distinct_error_hosts = number of step-1 groups where errors > 0
    error_hosts = FILTER date_hour_host_agg BY errors > 0;
    GENERATE
        group.log_date                              AS log_date:chararray,
        group.log_hour                              AS log_hour:int,
        SUM(date_hour_host_agg.errors)              AS error_request_count:long,
        SUM(date_hour_host_agg.total)               AS total_request_count:long,
        COUNT_STAR(error_hosts)                     AS distinct_error_hosts:long;
};

-- ---- Step 3: Compute error_rate ----
with_rate = FOREACH date_hour_agg GENERATE
    log_date,
    log_hour,
    error_request_count,
    total_request_count,
    -- error_rate as IEEE double (unrounded, as required by spec)
    (double)error_request_count / (double)total_request_count AS error_rate:double,
    distinct_error_hosts;

-- ---- Step 4: Sort ----
sorted = ORDER with_rate BY log_date ASC, log_hour ASC;

STORE sorted INTO '$OUTPUT' USING PigStorage('\t');
