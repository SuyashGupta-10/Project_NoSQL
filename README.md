# NASA Log ETL: a multi-pipeline ETL and reporting tool

DAS 839 – NoSQL Systems, end-semester project.

This tool runs the **same** ETL and analytics workload on the NASA Kennedy Space Center HTTP logs
(Jul + Aug 1995, 3.46 M requests) with one execution engine of your choice: **MongoDB, Hadoop
MapReduce**, Pig or Hive. It loads the aggregated results into **PostgreSQL** and prints a report
with the run's runtime and batch statistics.

| Pipeline | Status |
|---|---|
| MongoDB (aggregation pipelines) | ✅ Phase 1 |
| Hadoop MapReduce (Java, on YARN) | ✅ Phase 1 |
| Apache Pig | Phase 2 (listed in the menu, not yet implemented) |
| Apache Hive | Phase 2 (listed in the menu, not yet implemented) |

The design (architecture, parsing rules, batching, schema, equivalence plan, results) is in
**[docs/PHASE1_DESIGN.md](docs/PHASE1_DESIGN.md)**.

## Prerequisites

* Docker Desktop (about 6 GB of RAM free for the containers)
* Python 3.10+
* A JDK 9+ (only to compile the MapReduce jar; the cluster itself runs Java 8)

## Setup (once)

```bash
pip install -r requirements.txt
```

```bash
docker compose up -d
```

Fetch the official dataset into `data/` (the only allowed processing outside the pipelines is decompression):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/download_data.ps1
```

Build the MapReduce jar (needs the containers running, because it copies the Hadoop client jars out of them):

```powershell
powershell -ExecutionPolicy Bypass -File mapreduce/build.ps1
```

On macOS/Linux use `scripts/download_data.sh` and `mapreduce/build.sh`.

## Usage

Interactive menu (pick a pipeline and batch size, then the run starts and the report prints):

```bash
python -m logetl
```

Non-interactive:

```bash
python -m logetl run --pipeline mongodb --batch-size 500000
```

```bash
python -m logetl run --pipeline mapreduce --batch-size 500000
```

Re-print a stored report, which reads only from PostgreSQL:

```bash
python -m logetl report --pipeline mapreduce --all
```

List all runs:

```bash
python -m logetl runs
```

Prove that two pipelines produced identical results:

```bash
python -m logetl compare <run_id_A> <run_id_B>
```

Quick demo on the 63-line edge-case fixture (MongoDB finishes in under a second; MapReduce takes about 5 minutes because each batch is a YARN job):

```bash
python -m logetl run --pipeline mongodb --batch-size 10 --input tests/fixtures/edge_cases.log
```

Unit tests:

```bash
python -m pytest -q
```

## Web UIs

* HDFS NameNode: http://localhost:9870
* YARN ResourceManager (MapReduce job history for a run): http://localhost:8088
* PostgreSQL: `localhost:5432`, database/user/password `logetl`
* MongoDB: `localhost:27017`, database `logetl`. Use `--keep-intermediate` to keep the parsed collections for inspection

## Configuration

Environment variables (defaults in `logetl/config.py`): `LOGETL_PG_DSN`, `LOGETL_MONGO_URI`,
`LOGETL_MONGO_DB`, `LOGETL_HADOOP_CONTAINER`.
