# NASA Log ETL: a multi-pipeline ETL and reporting tool

DAS 839 – NoSQL Systems, end-semester project.

The same ETL and analytics workload on the NASA Kennedy Space Center HTTP logs (Jul + Aug 1995,
3.46 M requests), run with one engine of your choice: **MongoDB, Hadoop MapReduce, Apache Pig or
Apache Hive**. The aggregated results go to a relational database together with the run's runtime
and batch statistics, and a report module prints them.

| Pipeline | Owner | Code |
|---|---|---|
| MongoDB (aggregation pipelines) | Suyash Gupta (BT2024117) | `logetl/pipelines/mongodb.py` |
| MapReduce (Hadoop Streaming) | Melvin Infant A (PH2025506) | `mapreduce/` |
| Pig (Pig Latin on YARN) | Pushkar Yadav (BT2024153) | `pig/`, `logetl/pipelines/pig.py` |
| Hive (HiveQL on HiveServer2) | Vishal Sriram (BT2024036) | `hive/`, `logetl/pipelines/hive.py` |

**Video presentation (OneDrive):**
[nosql_video folder](https://iiitbac-my.sharepoint.com/personal/vishal_sriram_iiitb_ac_in/_layouts/15/onedrive.aspx?id=%2Fpersonal%2Fvishal%5Fsriram%5Fiiitb%5Fac%5Fin%2FDocuments%2Fnosql%5Fvideo&viewid=b7366967%2Daa79%2D47da%2Da718%2D1863b62e9ea2&ga=1)

**Final deliverables ZIP (OneDrive):**
[DAS839_NoSQL_Final_Submission](https://iiitbac-my.sharepoint.com/:f:/r/personal/suyash_gupta_iiitb_ac_in/Documents/DAS839_NoSQL_Final_Submission?d=w392b5c63e1334bffb12f7483ad5a988c&csf=1&web=1&e=cdsuRD)

**Submission:** [deliverables/](deliverables/), which holds the compact report
([Report.pdf](deliverables/Report.pdf)), sample outputs, the video guide, and a map of every required item.

## Prerequisites

* Docker Desktop (about 6 GB of RAM free for the containers)
* Python 3.10+

## Setup (once)

```bash
pip install -r requirements.txt
```

```bash
docker compose up -d
```

Fetch the official dataset into `data/` (decompression is the only processing allowed outside the pipelines):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/download_data.ps1
```

For the Pig pipeline, install Pig into the namenode container:

```powershell
powershell -ExecutionPolicy Bypass -File pig/install_pig.ps1
```

## Usage

Interactive menu (pick one pipeline and a batch size; the report prints after the run):

```bash
python -m logetl
```

```bash
python -m logetl run --pipeline mongodb --batch-size 500000
```

```bash
python -m logetl run --pipeline pig --batch-size 500000
```

```bash
python -m logetl run --pipeline hive --batch-size 500000
```

MapReduce has its own runner (see [mapreduce/README.md](mapreduce/README.md)):

```bash
python mapreduce/run_etl.py --pipeline mapreduce --input data/NASA_access_log_Jul95 data/NASA_access_log_Aug95 --batch-size 500000 --mode hadoop --db postgres
```

Re-print a stored report (reads only from PostgreSQL), list runs, or compare two runs row by row:

```bash
python -m logetl report --pipeline mongodb --all
```

```bash
python -m logetl runs
```

```bash
python -m logetl compare <run_id_A> <run_id_B>
```

Quick demo on the 63-line edge-case file:

```bash
python -m logetl run --pipeline mongodb --batch-size 10 --input tests/fixtures/edge_cases.log
```

Tests:

```bash
python -m pytest -q
```

## Web UIs and connections

* HDFS NameNode http://localhost:9870 · YARN http://localhost:8088 · HiveServer2 http://localhost:10002
* PostgreSQL `localhost:5432` (database/user/password `logetl`) · MongoDB `localhost:27017` (database `logetl`)

Environment overrides (defaults in `logetl/config.py`): `LOGETL_PG_DSN`, `LOGETL_MONGO_URI`,
`LOGETL_MONGO_DB`, `LOGETL_HADOOP_CONTAINER`, `LOGETL_HIVE_CONTAINER`, `LOGETL_HIVE_JDBC_URL`.
