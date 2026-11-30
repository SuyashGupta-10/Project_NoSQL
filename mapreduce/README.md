# NASA log ETL - MapReduce pipeline (Hadoop Streaming, Python) -> PostgreSQL

## One-time setup (Ubuntu/WSL)
    sudo apt update && sudo apt install -y postgresql python3-psycopg2
    sudo service postgresql start
    sudo -u postgres psql -c "CREATE USER logetl PASSWORD 'logetl'" -c "CREATE DATABASE logetl OWNER logetl"
    # schema is applied automatically by run_etl.py (sql/schema.sql = team schema)

## Run (Hadoop must be running: start-dfs.sh; start-yarn.sh)
    export HADOOP_STREAMING=$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar
    export LOGETL_PG_DSN=postgresql://logetl:logetl@localhost:5432/logetl
    D=/mnt/c/Users/Melvin/Downloads/NASA_dataset
    python3 run_etl.py --pipeline mapreduce --mode hadoop --batch-size 500000 \
      --input $D/NASA_access_log_Jul95/access_log_Jul95 $D/NASA_access_log_Aug95/access_log_Aug95
    python3 report.py            # latest run; add --all for every row

Options: --limit 100 (demo, first 100 lines per file), --db none (print only), --mode local (no Hadoop).
