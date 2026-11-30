-- =============================================================================
-- q2_top_resources.pig  --  Query 2: top 20 resource paths by request count
--                            with distinct host count and total bytes
--
-- Parameters:
--   INPUT   HDFS glob for all parsed batch directories
--   OUTPUT  HDFS path for query results
--
-- Algorithm:
--   Step 1: Group by (resource_path, host) to get per-path-host request count and bytes.
--           This avoids building giant sets; each (path, host) group is a single record.
--   Step 2: Group by resource_path to aggregate: total request count, total bytes,
--           distinct host count (= number of distinct path-host pairs from step 1).
--   Step 3: Sort by request_count DESC, resource_path ASC (code-point order tie-break).
--   Step 4: LIMIT 20.
--
-- Output (tab-separated):
--   rank  resource_path  request_count  total_bytes  distinct_host_count
--   (rank is 1-based, stored so the Python loader can re-sort ties deterministically)
-- =============================================================================

parsed = LOAD '$INPUT' USING PigStorage('\t') AS (
    record_type:chararray,
    batch_id:chararray,
    f2:chararray, f3:chararray, f4:chararray, f5:chararray,
    f6:chararray, f7:chararray, f8:chararray, f9:chararray, f10:chararray
);

-- Keep only valid records
valid = FILTER parsed BY record_type == 'V';

-- Extract: host (f2), resource_path (f7), bytes (f10)
extracted = FOREACH valid GENERATE
    f2                     AS host:chararray,
    (f7 IS NULL ? '' : f7) AS resource_path:chararray,
    1L                     AS one:long,
    (long)f10              AS bytes:long;

-- ---- Step 1: Group by (resource_path, host) ----
-- This gives us one record per unique (path, host) combination.
-- Count and sum bytes within each (path, host) pair.
by_path_host = GROUP extracted BY (resource_path, host);

path_host_agg = FOREACH by_path_host GENERATE
    (group.resource_path IS NULL ? '' : group.resource_path) AS resource_path:chararray,
    group.host                                               AS host:chararray,
    SUM(extracted.one)                                       AS ph_count:long,
    SUM(extracted.bytes)                                     AS ph_bytes:long;

-- ---- Step 2: Group by resource_path ----
-- Count of groups from step 1 = distinct_host_count.
-- NOTE: COUNT_STAR counts all tuples including nulls/empty strings
by_path = GROUP path_host_agg BY resource_path;

path_agg = FOREACH by_path GENERATE
    (group IS NULL ? '' : group)     AS resource_path:chararray,
    SUM(path_host_agg.ph_count)      AS request_count:long,
    SUM(path_host_agg.ph_bytes)      AS total_bytes:long,
    COUNT_STAR(path_host_agg)        AS distinct_host_count:long;

-- ---- Step 3: Sort by request_count DESC, resource_path ASC ----
-- Pig's ORDER supports multiple fields and ASC/DESC.
sorted = ORDER path_agg BY request_count DESC, resource_path ASC;

-- ---- Step 4: Take the top 20 ----
top20 = LIMIT sorted 20;

STORE top20 INTO '$OUTPUT' USING PigStorage('\t');
