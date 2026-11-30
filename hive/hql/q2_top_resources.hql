-- ------------------------------------------------------------------------------------
-- Q2 Top Requested Resources  (spec.QUERIES[q2_top_resources])
--   GROUP BY resource_path | COUNT(*), SUM(bytes), COUNT(DISTINCT host)
--   ORDER BY request_count DESC, resource_path ASC | LIMIT TOP_N
-- Hive compares STRING sort keys by their UTF-8 bytes = code-point order, as the spec requires.
-- Output: rank, resource_path, request_count, total_bytes, distinct_host_count  (same as MR)
-- hivevars: DB, OUT_DIR, TOP_N
-- ------------------------------------------------------------------------------------

SET hive.map.aggr=true;

INSERT OVERWRITE DIRECTORY '${hivevar:OUT_DIR}'
  ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT row_number() OVER (ORDER BY request_count DESC, resource_path ASC) AS rnk,
       resource_path,
       request_count,
       total_bytes,
       distinct_host_count
FROM (
  SELECT resource_path,
         COUNT(*)               AS request_count,
         SUM(bytes_transferred) AS total_bytes,
         COUNT(DISTINCT host)   AS distinct_host_count
  FROM ${hivevar:DB}.parsed_logs
  WHERE valid
  GROUP BY resource_path
  ORDER BY request_count DESC, resource_path ASC
  LIMIT ${hivevar:TOP_N}
) top;
