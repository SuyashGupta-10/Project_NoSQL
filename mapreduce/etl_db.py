"""PostgreSQL connection (team schema in sql/schema.sql).

DSN from env LOGETL_PG_DSN, default postgresql://logetl:logetl@localhost:5432/logetl
"""
import os

import psycopg2

DSN = os.environ.get("LOGETL_PG_DSN", "postgresql://logetl:logetl@localhost:5432/logetl")
SCHEMA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "schema.sql")


def connect(apply_schema=True):
    conn = psycopg2.connect(DSN)
    if apply_schema:  # idempotent (IF NOT EXISTS)
        with open(SCHEMA, encoding="utf-8") as f, conn.cursor() as cur:
            cur.execute(f.read())
        conn.commit()
    return conn
