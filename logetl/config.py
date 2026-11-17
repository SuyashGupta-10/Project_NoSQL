"""Connection settings. Override with environment variables if your setup differs."""
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

PG_DSN = os.environ.get("LOGETL_PG_DSN", "postgresql://logetl:logetl@localhost:5432/logetl")
MONGO_URI = os.environ.get("LOGETL_MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("LOGETL_MONGO_DB", "logetl")

# The Hadoop client commands (hdfs / hadoop jar) are executed inside this container.
HADOOP_CLIENT_CONTAINER = os.environ.get("LOGETL_HADOOP_CONTAINER", "logetl-namenode")
MR_JAR_LOCAL = PROJECT_ROOT / "mapreduce" / "build" / "logetl-mr.jar"
MR_JAR_IN_CONTAINER = "/jobs/logetl-mr.jar"
HDFS_ROOT = "/etl"

DEFAULT_INPUTS = [
    PROJECT_ROOT / "data" / "NASA_access_log_Jul95",
    PROJECT_ROOT / "data" / "NASA_access_log_Aug95",
]
DEFAULT_BATCH_SIZE = 500_000
