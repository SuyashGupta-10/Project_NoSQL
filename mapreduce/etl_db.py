"""Relational result store (MySQL for real runs, SQLite only for quick local tests).

MySQL connection comes from env: MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DB.
"""
import os
import sqlite3

DDL = [
    """CREATE TABLE IF NOT EXISTS runs (
        run_id VARCHAR(40) PRIMARY KEY, pipeline VARCHAR(20), started_at VARCHAR(30),
        runtime_sec DOUBLE, batch_size INT, num_batches INT, total_records BIGINT,
        avg_batch_size DOUBLE, malformed_count BIGINT)""",
    """CREATE TABLE IF NOT EXISTS batches (
        run_id VARCHAR(40), batch_id INT, batch_records INT)""",
    """CREATE TABLE IF NOT EXISTS q1_daily_traffic (
        run_id VARCHAR(40), pipeline VARCHAR(20), batch_id INT, exec_time VARCHAR(30),
        log_date VARCHAR(10), status_code INT, request_count BIGINT, total_bytes BIGINT)""",
    """CREATE TABLE IF NOT EXISTS q2_top_resources (
        run_id VARCHAR(40), pipeline VARCHAR(20), batch_id INT, exec_time VARCHAR(30),
        resource_path VARCHAR(500), request_count BIGINT, total_bytes BIGINT,
        distinct_host_count BIGINT)""",
    """CREATE TABLE IF NOT EXISTS q3_hourly_errors (
        run_id VARCHAR(40), pipeline VARCHAR(20), batch_id INT, exec_time VARCHAR(30),
        log_date VARCHAR(10), log_hour INT, error_request_count BIGINT,
        total_request_count BIGINT, error_rate DOUBLE, distinct_error_hosts BIGINT)""",
]


class DB:
    def __init__(self, kind="mysql", path="results.db"):
        self.kind = kind
        if kind == "sqlite":
            self.conn, self.ph = sqlite3.connect(path), "?"
        else:
            import pymysql  # pip install pymysql
            self.conn = pymysql.connect(
                host=os.environ.get("MYSQL_HOST", "localhost"),
                user=os.environ.get("MYSQL_USER", "root"),
                password=os.environ.get("MYSQL_PASSWORD", ""),
                database=os.environ.get("MYSQL_DB", "nosql_etl"))
            self.ph = "%s"
        cur = self.conn.cursor()
        for stmt in DDL:
            cur.execute(stmt)
        self.conn.commit()

    def insert(self, table, rows):
        if not rows:
            return
        marks = ",".join([self.ph] * len(rows[0]))
        self.conn.cursor().executemany("INSERT INTO %s VALUES (%s)" % (table, marks), rows)

    def execute(self, sql, params=()):
        cur = self.conn.cursor()
        cur.execute(sql.replace("?", self.ph), params)
        return cur

    def commit(self):
        self.conn.commit()
