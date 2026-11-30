"""Connection settings. Override with environment variables if your setup differs."""
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

PG_DSN = os.environ.get("LOGETL_PG_DSN", "postgresql://logetl:logetl@localhost:5432/logetl")
MONGO_URI = os.environ.get("LOGETL_MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("LOGETL_MONGO_DB", "logetl")

# Hadoop client commands (hdfs / pig) are executed inside this container.
HADOOP_CLIENT_CONTAINER = os.environ.get("LOGETL_HADOOP_CONTAINER", "logetl-namenode")
HDFS_ROOT = "/etl"

# Hive: beeline runs inside the HiveServer2 container, the .hql scripts (hive/hql) are mounted there.
HIVE_CONTAINER = os.environ.get("LOGETL_HIVE_CONTAINER", "logetl-hive")
HIVE_JDBC_URL = os.environ.get("LOGETL_HIVE_JDBC_URL", "jdbc:hive2://localhost:10000/default")
HIVE_HQL_DIR_IN_CONTAINER = "/opt/logetl/hql"

DEFAULT_INPUTS = [
    PROJECT_ROOT / "data" / "NASA_access_log_Jul95",
    PROJECT_ROOT / "data" / "NASA_access_log_Aug95",
]
DEFAULT_BATCH_SIZE = 500_000
