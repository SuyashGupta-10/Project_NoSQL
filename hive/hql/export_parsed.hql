-- Equivalence check helper (not part of a timed run): dump the parsed records of a run that was
-- executed with --keep-intermediate, for a field-by-field diff against the reference parse.
-- hivevars: DB, OUT_DIR
INSERT OVERWRITE DIRECTORY '${hivevar:OUT_DIR}'
  ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT batch_id, raw_offset, valid,
       host, `timestamp`, log_date, log_hour, http_method, resource_path, protocol_version,
       status_code, bytes_transferred
FROM ${hivevar:DB}.parsed_logs
ORDER BY batch_id, raw_offset;
