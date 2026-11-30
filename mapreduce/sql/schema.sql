-- Relational reporting schema (PostgreSQL) - identical to the team schema.
CREATE TABLE IF NOT EXISTS etl_run (
    run_id             TEXT PRIMARY KEY,
    pipeline           TEXT NOT NULL CHECK (pipeline IN ('pig', 'mapreduce', 'mongodb', 'hive')),
    batch_size         INTEGER NOT NULL CHECK (batch_size > 0),
    input_files        TEXT[] NOT NULL,
    started_at         TIMESTAMPTZ NOT NULL,
    finished_at        TIMESTAMPTZ,
    runtime_seconds    NUMERIC(12, 3),
    total_records      BIGINT,
    valid_records      BIGINT,
    malformed_records  BIGINT,
    num_batches        INTEGER,
    avg_batch_size     NUMERIC(14, 3),
    status             TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'failed')),
    error_message      TEXT
);

CREATE TABLE IF NOT EXISTS etl_batch (
    run_id             TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    batch_id           INTEGER NOT NULL CHECK (batch_id >= 1),
    record_count       INTEGER NOT NULL,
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
    runtime_seconds    NUMERIC(12, 3) NOT NULL,
    row_count          INTEGER NOT NULL,
    PRIMARY KEY (run_id, query_name)
);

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

CREATE TABLE IF NOT EXISTS q3_hourly_errors (
    run_id                TEXT NOT NULL REFERENCES etl_run (run_id) ON DELETE CASCADE,
    pipeline              TEXT NOT NULL,
    batch_id              INTEGER NOT NULL,
    executed_at           TIMESTAMPTZ NOT NULL,
    log_date              DATE NOT NULL,
    log_hour              SMALLINT NOT NULL CHECK (log_hour BETWEEN 0 AND 23),
    error_request_count   BIGINT NOT NULL,
    total_request_count   BIGINT NOT NULL,
    error_rate            DOUBLE PRECISION NOT NULL,
    distinct_error_hosts  BIGINT NOT NULL,
    PRIMARY KEY (run_id, log_date, log_hour)
);

CREATE INDEX IF NOT EXISTS idx_etl_run_pipeline ON etl_run (pipeline, started_at DESC);
