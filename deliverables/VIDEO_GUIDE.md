# Video presentation guide

What the brief requires in the video (DAS 839 project statement, "Video Presentation Requirements"):

- a **live demo of the tool**: the pipeline-selection interface, at least one run, the results,
  the results stored in PostgreSQL/MySQL, and the report with runtime and batch statistics.
  Static slides, screenshots or pre-recorded tables alone are not enough.
- **all four members visible**: name shown, webcam on, each person presents their own part.

## Suggested running order (about 16–18 min)

| # | Who | Part | Time |
|---|---|---|---|
| 1 | Suyash | Intro: team, problem, architecture (Report Fig. 1), shared spec and batching | 2.5 min |
| 2 | Suyash | **MongoDB pipeline: design + live demo + findings** (script below) | 5 min |
| 3 | Melvin | MapReduce (Hadoop Streaming): design, run, results | 3 min |
| 4 | Pushkar | Pig: parse.pig + query scripts, run | 3 min |
| 5 | Vishal | Hive: HiveQL / ORC design, run, equivalence + runtime findings | 3 min |
| 6 | All | Comparison table (Report §7) and close: each person gives one takeaway | 1.5 min |

## Demo commands for each member

Everyone runs from the repo folder with Docker Desktop running. Each live demo should show
selecting the pipeline, a run starting and finishing, the report (runtime, batch size, number of
batches, average batch size), and the rows stored in PostgreSQL. A full-dataset run on the Hadoop
pipelines takes several minutes, so the 63-line edge-case file with batch size 100 (one batch) is
the quickest live run. Then re-print the report of your earlier full run.

| Member | Start the services | Live run | Full-run report |
|---|---|---|---|
| Suyash (MongoDB) | `docker compose up -d postgres mongodb` | `python -m logetl` → `3` → Enter | `python -m logetl report --pipeline mongodb` |
| Melvin (MapReduce) | Hadoop + PostgreSQL as in [mapreduce/README.md](../mapreduce/README.md) | `python3 mapreduce/run_etl.py --pipeline mapreduce --mode hadoop --batch-size 100 --input tests/fixtures/edge_cases.log` | `python3 mapreduce/report.py` |
| Pushkar (Pig) | `docker compose up -d`, then once: `powershell -ExecutionPolicy Bypass -File pig/install_pig.ps1` | `python -m logetl run --pipeline pig --batch-size 100 --input tests/fixtures/edge_cases.log` | `python -m logetl report --pipeline pig` |
| Vishal (Hive) | `docker compose up -d` (HiveServer2 takes about a minute to accept connections) | `python -m logetl run --pipeline hive --batch-size 100 --input tests/fixtures/edge_cases.log` | `python -m logetl report --pipeline hive` |

Show the stored rows in PostgreSQL with any pipeline name, for example:

```bash
docker exec logetl-postgres psql -U logetl -c "SELECT run_id, pipeline, runtime_seconds, num_batches, avg_batch_size, malformed_records FROM etl_run ORDER BY started_at DESC LIMIT 5;"
```

---

## Your segment: MongoDB pipeline (Suyash Gupta, BT2024117)

### Before recording (10 minutes before)

1. Start **Docker Desktop** and wait for it to say "running".
2. In a terminal, from the repo folder (`Project/nasa-log-etl`), start only what your demo needs:
   ```bash
   docker compose up -d postgres mongodb
   ```
3. Check that the tool and the stored runs work:
   ```bash
   python -m logetl runs
   ```
4. Set the terminal font to 16 pt or larger and maximise the window. Close notifications.
5. Have these files open in tabs: [logetl/pipelines/mongodb.py](../logetl/pipelines/mongodb.py),
   [logetl/spec.py](../logetl/spec.py), [sql/schema.sql](../sql/schema.sql).
6. Turn your webcam on and show your name (Zoom/Meet display name or an on-screen label).

### Script

**0:00 – 0:15  Introduce yourself**
> "I'm Suyash Gupta, BT2024117. I built the MongoDB pipeline and the shared framework: the
> controller, the parsing spec, the PostgreSQL schema and the report."

**0:15 – 1:30  How the MongoDB pipeline works** (show `mongodb.py`)
- Every pipeline implements the same five calls; the controller only frames raw lines into batches.
- **Extract**: each batch's raw lines go into a staging collection `raw_lines`, unmodified
  (decoded as latin-1 so every byte stays one character).
- **Transform** runs *inside MongoDB* as one aggregation pipeline per batch (scroll to `parse_stage`):
  `$regexFind` with the three regexes from `spec.py`, month name to number, `$toInt`/`$toLong`,
  `-` bytes to 0, then `$merge` into `parsed_logs`.
- Malformed lines are **not dropped**: they are stored with `valid: false` and the raw line, and counted.
- **Queries** (scroll to `QUERY_PIPELINES`): `$match valid` then `$group`. For distinct hosts I group
  twice, first by (path, host) and then by path, instead of `$addToSet`. That way MongoDB never
  builds an array of 81,518 hosts for the top path.

**1:30 – 4:00  Live demo**

1. Show the menu and select MongoDB:
   ```bash
   python -m logetl
   ```
   Type `3` (MongoDB), then press Enter to accept batch size 500000.
   > "I select exactly one pipeline. The batch size is 500,000 records, so the 3,461,613 lines
   > become 7 batches: six full ones and a last one of 461,613."
2. While it runs (about 4 minutes), narrate the batch lines as they appear:
   > "Each line is one batch parsed inside MongoDB. Batch 1 is slower because of cache warm-up.
   > Batch 4 shows 1 malformed record: the truncated last line of the July file."

   If you need a shorter recording, cut the waiting time in editing, but keep the start and the end of the run on screen.
3. When the report prints, point at:
   - **Selected pipeline, Runtime**, measured from reading the input to the PostgreSQL commit
   - **Batch size, Number of batches, Average batch size** (494,516.14 = total ÷ 7)
   - **BATCHES** table (per-batch size and duration) and **QUERY EXECUTION** (query name, runtime, batch id)
   - The Q1 / Q2 / Q3 result tables (top resource: `/images/NASA-logosmall.gif`, 208,798 requests)
4. Show that the results really are **stored in PostgreSQL**:
   ```bash
   docker exec logetl-postgres psql -U logetl -c "SELECT run_id, pipeline, runtime_seconds, num_batches, avg_batch_size, malformed_records FROM etl_run ORDER BY started_at DESC LIMIT 3;"
   ```
   ```bash
   docker exec logetl-postgres psql -U logetl -c "SELECT rank, resource_path, request_count, distinct_host_count FROM q2_top_resources WHERE run_id=(SELECT run_id FROM etl_run WHERE pipeline='mongodb' ORDER BY started_at DESC LIMIT 1) ORDER BY rank LIMIT 5;"
   ```
5. Show what MongoDB stored, using the 63-line edge-case file (finishes in under a second):
   ```bash
   python -m logetl run --pipeline mongodb --batch-size 10 --input tests/fixtures/edge_cases.log --keep-intermediate --no-report
   ```
   ```bash
   docker exec logetl-mongodb mongosh logetl --quiet --eval "printjson(db.parsed_logs.findOne({valid:false},{_id:0})); printjson(db.parsed_logs.findOne({resource_path:/finger/},{_id:0}))"
   ```
   > "The truncated record `alyssa.p` is kept with valid: false. A messy request like
   > `GET /finger @net.com` still parses into method, path and protocol, with bytes `-` stored as 0."

**4:00 – 5:00  Findings**
- Full dataset: **242.8 s** on my machine. 184.6 s of that was the 7 batches (about 22 s per 500k
  records after warm-up), and the queries took Q1 5.4 s, Q2 39.9 s, Q3 9.6 s.
- Q2 is the most expensive query because of the distinct-host count per path over 3.4 M records.
- Batching is cheap in MongoDB: there is no per-job startup cost, so small batches don't hurt much.
- Correctness: 3,461,613 records, 1 malformed. Vishal's Hive results are identical to MongoDB row
  for row, and Melvin's MapReduce gives the same 295 / 20 / 1,369 rows and the same top 20.
- Hand over to Melvin.

### Questions you may be asked

| Question | Answer |
|---|---|
| Isn't inserting raw lines into MongoDB "preprocessing outside the pipeline"? | No. The lines go in unmodified; all parsing, cleaning and aggregation happen in MongoDB aggregation pipelines. Python only frames lines into batches. |
| Why latin-1? | The logs contain non-UTF-8 bytes. latin-1 maps every byte to exactly one character, so nothing fails or changes, and every pipeline sees the same characters. |
| Why no `\s` or `.` in the regexes? | Python, Java and MongoDB's PCRE treat some non-ASCII characters (e.g. U+0085) differently for those. Explicit classes like `[ \t]` behave the same everywhere. |
| How are malformed records handled? | Counted per batch, stored with the raw line (`valid: false`), excluded from the queries, and shown in the report. |
| Why run the queries after all batches, not per batch? | Top-20 and distinct-host counts can't be added up across batches: the same host appears in many batches. |
| What does batch_id on a result row mean? | The last batch included in the results ("results as of batch 7"). Per-batch statistics are in `etl_batch`. |
| How is the runtime measured? | From the moment the tool starts reading the input to the PostgreSQL commit of the results. Health checks and report printing are excluded. |
| Why a two-level `$group`? | Grouping by (path, host) and then by path gives distinct counts without building huge `$addToSet` arrays, and `allowDiskUse` lets MongoDB spill to disk. |
| How do you know all pipelines compute the same thing? | One spec file with the regexes and query definitions, a deterministic Q2 tie-break (count desc, path asc), and `python -m logetl compare RUN_A RUN_B`, which checks two stored runs row by row. |
