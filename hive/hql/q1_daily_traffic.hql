-- ------------------------------------------------------------------------------------
-- Q1 Daily Traffic Summary  (spec.QUERIES[q1_daily_traffic])
--   GROUP BY log_date, status_code | COUNT(*), SUM(bytes) | ORDER BY log_date, status_code
-- hivevars: DB, OUT_DIR
-- ------------------------------------------------------------------------------------

-- Partial aggregation on the map side (the Hive version of the MR combiner).
SET hive.map.aggr=true;
-- Let Hive fold the ORDER BY into the GROUP BY reduce stage (one job, one reducer),
-- the same shape as the MR job.
SET hive.optimize.reducededuplication=true;
SET hive.optimize.reducededuplication.min.reducer=1;

INSERT OVERWRITE DIRECTORY '${hivevar:OUT_DIR}'
  ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date,
       status_code,
       COUNT(*)               AS request_count,
       SUM(bytes_transferred) AS total_bytes
FROM ${hivevar:DB}.parsed_logs
WHERE valid
GROUP BY log_date, status_code
ORDER BY log_date, status_code;
