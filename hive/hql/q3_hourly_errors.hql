-- ------------------------------------------------------------------------------------
-- Q3 Hourly Error Analysis  (spec.QUERIES[q3_hourly_errors])
--   GROUP BY log_date, log_hour
--   error_request_count  = COUNT(*) WHERE ERR_MIN <= status <= ERR_MAX
--   total_request_count  = COUNT(*)
--   error_rate           = error / total   (IEEE double, unrounded)
--   distinct_error_hosts = COUNT(DISTINCT host) WHERE ERR_MIN <= status <= ERR_MAX
--   ORDER BY log_date, log_hour
-- hivevars: DB, OUT_DIR, ERR_MIN, ERR_MAX
-- ------------------------------------------------------------------------------------

SET hive.map.aggr=true;
SET hive.optimize.reducededuplication=true;
SET hive.optimize.reducededuplication.min.reducer=1;

INSERT OVERWRITE DIRECTORY '${hivevar:OUT_DIR}'
  ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT log_date,
       log_hour,
       SUM(IF(is_err, 1, 0))                                           AS error_request_count,
       COUNT(*)                                                        AS total_request_count,
       CAST(SUM(IF(is_err, 1, 0)) AS DOUBLE) / CAST(COUNT(*) AS DOUBLE) AS error_rate,
       COUNT(DISTINCT IF(is_err, host, NULL))                          AS distinct_error_hosts
FROM (
  SELECT log_date, log_hour, host,
         status_code BETWEEN ${hivevar:ERR_MIN} AND ${hivevar:ERR_MAX} AS is_err
  FROM ${hivevar:DB}.parsed_logs
  WHERE valid
) e
GROUP BY log_date, log_hour
ORDER BY log_date, log_hour;
