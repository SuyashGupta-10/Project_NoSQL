-- ------------------------------------------------------------------------------------
-- Hive pipeline: Extract + Transform of ONE batch (called from HivePipeline.process_batch)
--
-- hivevars: DB, BATCH (batch id), STAGED_FILE (HDFS file the controller just uploaded),
--           LINE_RE, REQ_RE, PROTO_RE
--
-- Parsing rules R1-R4 from spec.py, executed by Hive:
--   R1  one line = one row  (TextInputFormat splits on LF, 0 CR in the dataset)
--   R2  well-formed iff the whole line matches LINE_RE
--   R3  host / timestamp / log_date / log_hour / status_code / bytes (dash -> 0)
--   R4  request -> http_method, resource_path (REQ_RE), protocol_version (PROTO_RE), missing -> empty string
-- ------------------------------------------------------------------------------------

-- Text tables are read with the row-by-row LazySimpleSerDe so the ISO-8859-1 SerDe property is
-- honoured (the vectorized text deserializer is not used for the raw table).
SET hive.vectorized.use.vector.serde.deserialize=false;
SET hive.vectorized.use.row.serde.deserialize=false;

-- E: Hive takes ownership of the uploaded batch file (an HDFS rename into the partition dir).
LOAD DATA INPATH '${hivevar:STAGED_FILE}'
  INTO TABLE ${hivevar:DB}.raw_lines PARTITION (batch_id = ${hivevar:BATCH});

-- T: one pass over the batch, two outputs (one MapReduce job):
--   1. the parsed rows  -> parsed_logs partition
--   2. the batch counts -> batch_counts partition  (records / valid / malformed)
--
-- LINE_RE is applied ONCE per line: regexp_replace rewrites a matching line into its 11 capture
-- groups joined by LF.  No capture can contain LF (lines never do), so
--   matched      -> split(...) has exactly 11 parts
--   not matched  -> regexp_replace returns the line unchanged -> 1 part
-- which makes  size(parts) = 11  exactly the whole line matches LINE_RE (LINE_RE is ^...$).
FROM (
  SELECT off, line, parts, size(parts) = 11 AS valid
  FROM (
    SELECT BLOCK__OFFSET__INSIDE__FILE AS off,
           COALESCE(line, '')          AS line,
           split(regexp_replace(COALESCE(line, ''), '${hivevar:LINE_RE}',
                                '$1\n$2\n$3\n$4\n$5\n$6\n$7\n$8\n$9\n$10\n$11'),
                 '\n')                 AS parts
    FROM ${hivevar:DB}.raw_lines
    WHERE batch_id = ${hivevar:BATCH}
  ) r
) p

INSERT INTO TABLE ${hivevar:DB}.parsed_logs PARTITION (batch_id = ${hivevar:BATCH})
SELECT
  valid,
  -- capture groups: 0 host  1 day  2 month  3 year  4 hh  5 mm  6 ss  7 zone  8 request  9 status  10 bytes
  IF(valid, parts[0], NULL)                                                           AS host,
  IF(valid, concat(parts[3], '-', map('Jan','01','Feb','02','Mar','03','Apr','04','May','05','Jun','06',
                                      'Jul','07','Aug','08','Sep','09','Oct','10','Nov','11','Dec','12')[parts[2]],
                   '-', parts[1], ' ', parts[4], ':', parts[5], ':', parts[6], ' ', parts[7]), NULL) AS `timestamp`,
  IF(valid, concat(parts[3], '-', map('Jan','01','Feb','02','Mar','03','Apr','04','May','05','Jun','06',
                                      'Jul','07','Aug','08','Sep','09','Oct','10','Nov','11','Dec','12')[parts[2]],
                   '-', parts[1]), NULL)                                              AS log_date,
  IF(valid, CAST(parts[4] AS INT), NULL)                                              AS log_hour,
  IF(valid, COALESCE(regexp_extract(parts[8], '${hivevar:REQ_RE}', 1), ''), NULL)     AS http_method,
  IF(valid, COALESCE(regexp_extract(parts[8], '${hivevar:REQ_RE}', 2), ''), NULL)     AS resource_path,
  IF(valid, COALESCE(regexp_extract(parts[8], '${hivevar:PROTO_RE}', 1), ''), NULL)   AS protocol_version,
  IF(valid, CAST(parts[9] AS INT), NULL)                                              AS status_code,
  IF(valid, IF(parts[10] = '-', CAST(0 AS BIGINT), CAST(parts[10] AS BIGINT)), NULL)  AS bytes_transferred,
  off                                                                                 AS raw_offset,
  IF(valid, NULL, line)                                                               AS raw_line

INSERT INTO TABLE ${hivevar:DB}.batch_counts PARTITION (batch_id = ${hivevar:BATCH})
SELECT count(*),
       COALESCE(sum(IF(valid, 1, 0)), 0),
       COALESCE(sum(IF(valid, 0, 1)), 0);

-- Hand the counts back to the controller through this beeline session (a fetch task, no extra job).
SELECT 'LOGETL_COUNTS', record_count, valid_count, malformed_count
FROM ${hivevar:DB}.batch_counts
WHERE batch_id = ${hivevar:BATCH};
