# NASA log ETL - Phase 1 prototype (MapReduce pipeline)
Run (real Hadoop):  set HADOOP_STREAMING=<path to hadoop-streaming jar>, MYSQL_* env vars
  python3 run_etl.py --pipeline mapreduce --input NASA_access_log_Jul95 --batch-size 100000 --mode hadoop --db mysql
Quick demo (no Hadoop, simulates map|sort|reduce):
  python3 run_etl.py --pipeline mapreduce --input NASA_access_log_Jul95 --batch-size 100000 --mode local --db sqlite
Report: python3 report.py --db mysql   (or --db sqlite)
