-- Hive pipeline: drop the run database (called from HivePipeline.end_run, not timed)
-- hivevars: DB
DROP DATABASE IF EXISTS ${hivevar:DB} CASCADE;
