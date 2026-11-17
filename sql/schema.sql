-- =====================================================================
-- Relational reporting schema (PostgreSQL)
--
-- Design: one result table per mandatory query + three metadata tables.
--   etl_run          one row per tool execution (pipeline, runtime, batch statistics)
--   etl_batch        one row per input batch of a run (batch_id starts at 1)
--   query_execution  one row per (run, query): per-query runtime + row count
--   q1_daily_traffic / q2_top_resources / q3_hourly_errors   the aggregated results
--
-- Every result row carries pipeline, run_id, batch_id and executed_at, as required.
-- Results are computed over ALL batches of the run, so batch_id on a result row is the
-- id of the last batch that contributed to it (i.e. "results as of batch N").
-- Per-batch detail lives in etl_batch.
--
-- The script is idempotent (IF NOT EXISTS) so the controller can apply it on every start.
-- =====================================================================

CREATE TABLE IF NOT EXISTS etl_run (
    run_id             TEXT PRIMARY KEY,                 -- e.g. mongodb-20261117-103015-a1b2
    pipeline           TEXT NOT NULL CHECK (pipeline IN ('pig', 'mapreduce', 'mongodb', 'hive')),
    batch_size         INTEGER NOT NULL CHECK (batch_size > 0),
    input_files        TEXT[] NOT NULL,
    started_at         TIMESTAMPTZ NOT NULL,             -- tool starts reading the input
    finished_at        TIMESTAMPTZ,                      -- final results committed to PostgreSQL
    runtime_seconds    NUMERIC(12, 3),                   -- finished_at - started_at
    total_records      BIGINT,                           -- all input lines (well-formed + malformed)
    valid_records      BIGINT,
    malformed_records  BIGINT,
    num_batches        INTEGER,                          -- number of non-empty batches
    avg_batch_size     NUMERIC(14, 3),                   -- total_records / num_batches
    status             TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'failed')),
    error_message      TEXT
);

CREATE TABLE IF NOT EXISTS etl_batch (
    run_id             TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    batch_id           INTEGER NOT NULL CHECK (batch_id >= 1),
    record_count       INTEGER NOT NULL,                 -- input records in this batch (<= batch_size)
    valid_count        INTEGER NOT NULL,
    malformed_count    INTEGER NOT NULL,
    started_at         TIMESTAMPTZ NOT NULL,
    finished_at        TIMESTAMPTZ NOT NULL,
    duration_seconds   NUMERIC(12, 3) NOT NULL,
    PRIMARY KEY (run_id, batch_id)
);

CREATE TABLE IF NOT EXISTS query_execution (
    run_id             TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    query_name         TEXT NOT NULL CHECK (query_name IN ('q1_daily_traffic', 'q2_top_resources', 'q3_hourly_errors')),
    pipeline           TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    executed_at        TIMESTAMPTZ NOT NULL,
    runtime_seconds    NUMERIC(12, 3) NOT NULL,          -- time spent in the execution engine for this query
    row_count          INTEGER NOT NULL,
    PRIMARY KEY (run_id, query_name)
);

-- Query 1: Daily Traffic Summary
CREATE TABLE IF NOT EXISTS q1_daily_traffic (
    run_id             TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    pipeline           TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    executed_at        TIMESTAMPTZ NOT NULL,
    log_date           DATE NOT NULL,
    status_code        SMALLINT NOT NULL,
    request_count      BIGINT NOT NULL,
    total_bytes        BIGINT NOT NULL,
    PRIMARY KEY (run_id, log_date, status_code)
);

-- Query 2: Top Requested Resources (top 20)
CREATE TABLE IF NOT EXISTS q2_top_resources (
    run_id               TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    pipeline             TEXT NOT NULL,
    batch_id             INTEGER NOT NULL,
    executed_at          TIMESTAMPTZ NOT NULL,
    rank                 SMALLINT NOT NULL CHECK (rank BETWEEN 1 AND 20),
    resource_path        TEXT NOT NULL,
    request_count        BIGINT NOT NULL,
    total_bytes          BIGINT NOT NULL,
    distinct_host_count  BIGINT NOT NULL,
    PRIMARY KEY (run_id, rank)
);

-- Query 3: Hourly Error Analysis
CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    run_id                TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    pipeline              TEXT NOT NULL,
    batch_id              INTEGER NOT NULL,
    executed_at           TIMESTAMPTZ NOT NULL,
    log_date              DATE NOT NULL,
    log_hour              SMALLINT NOT NULL CHECK (log_hour BETWEEN 0 AND 23),
    error_request_count   BIGINT NOT NULL,
    total_request_count   BIGINT NOT NULL,
    error_rate            DOUBLE PRECISION NOT NULL,     -- error_request_count / total_request_count
    distinct_error_hosts  BIGINT NOT NULL,
    PRIMARY KEY (run_id, log_date, log_hour)
);

CREATE INDEX IF NOT EXISTS idx_etl_run_pipeline ON etl_run (pipeline, started_at DESC);
