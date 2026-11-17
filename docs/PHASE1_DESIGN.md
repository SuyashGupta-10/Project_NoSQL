# Phase 1 – Design & Prototype

DAS 839 NoSQL Systems · Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics

Phase 1 asks for (a) the proposed architecture and (b) a working prototype with one or two
pipelines. This document covers the six points the review will discuss: **overall design,
parsing strategy, ETL workflow, batching approach, reporting schema, and the plan for
equivalence across pipelines**. It also records the results of the prototype runs.

**Phase 1 status:** the MongoDB and Hadoop MapReduce pipelines are implemented and run on
the full Jul95 + Aug95 dataset (3,461,613 records). Both produce **identical** results for all
three queries (verified automatically, see §7). The Pig and Hive pipelines are already wired into
the interface as Phase 2 placeholders.

---

## 1. Overall architecture

```
                          ┌─────────────────────────────────────────┐
  user ── CLI / menu ───► │ controller (Python, logetl/)            │
     "pick ONE pipeline"  │  • batching   (frames raw lines)        │
                          │  • clock      (runtime measurement)     │
                          │  • loader     (PostgreSQL, 1 txn)       │
                          └───┬───────────────────────────┬─────────┘
               Pipeline interface (same 5 calls)          │
          ┌──────────────┬────┴─────────┬──────────────┐  │
          ▼              ▼              ▼              ▼  │
   ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌──────────┐
   │  MongoDB   │ │ MapReduce  │ │    Pig     │ │   Hive   │   execution engines
   │ aggregation│ │ Java jobs  │ │ (Phase 2)  │ │(Phase 2) │   (all parsing + aggregation
   │ pipelines  │ │ on YARN    │ │            │ │          │    happens in here)
   └─────┬──────┘ └─────┬──────┘ └────────────┘ └──────────┘
         │ result rows  │                                 │
         └──────────────┴──────────────►  PostgreSQL  ◄───┘
                                     etl_run / etl_batch / query_execution
                                     q1_daily_traffic / q2_top_resources / q3_hourly_errors
                                              │
                         report module ◄──────┘  (reads ONLY from PostgreSQL)
```

All infrastructure runs from one `docker-compose.yml`:

| Service | Image | Role |
|---|---|---|
| `postgres` | postgres:16 | relational reporting store |
| `mongodb` | mongo:7 | MongoDB pipeline engine |
| `namenode`, `datanode` | apache/hadoop:3 (3.3.6) | HDFS |
| `resourcemanager`, `nodemanager` | apache/hadoop:3 | YARN (runs the MapReduce jobs) |

Pig and Hive will be added in Phase 2 as clients of the **same** Hadoop cluster, so three of the
four pipelines share HDFS and YARN, and the comparison isolates the programming model.

### Code layout

| Path | What it is |
|---|---|
| `logetl/spec.py` | **The canonical spec**: regexes, parsing rules R1–R4, field list, query definitions |
| `logetl/batching.py` | splits raw input into batches of N records (framing only, no parsing) |
| `logetl/controller.py` | runs one pipeline end to end, measures runtime, loads PostgreSQL |
| `logetl/pipelines/base.py` | the `Pipeline` interface every backend implements |
| `logetl/pipelines/mongodb.py` | MongoDB backend (aggregation pipelines) |
| `logetl/pipelines/mapreduce.py` | MapReduce backend (drives Java jobs over `docker exec`) |
| `mapreduce/src/logetl/mr/*.java` | the Java MapReduce jobs: `ParseJob`, `DailyTrafficJob`, `TopResourcesJob`, `HourlyErrorsJob` |
| `logetl/db.py`, `sql/schema.sql` | PostgreSQL schema and loader |
| `logetl/report.py` | reporting module |
| `logetl/compare.py` | automated equivalence check between two runs |
| `logetl/cli.py` | user interface (interactive menu + subcommands) |

### The pipeline interface: what makes the backend switchable

The controller only ever makes these calls, in this order, for every pipeline:

| Call | Purpose | Timed? |
|---|---|---|
| `check_available()` | is the engine reachable? clear error if not | no |
| `begin_run(run_id)` | empty staging area (Mongo collections / HDFS dir) | no |
| `process_batch(batch)` × N | **Extract + Transform** one batch *inside the engine*, return counts | yes |
| `run_query(name)` × 3 | **aggregate** over all parsed batches *inside the engine*, return result rows | yes |
| `end_run()` | drop staging data | no |

A backend returns only small things to the controller: three counts per batch and the final
result rows per query. All parsing, cleaning, grouping and aggregation happen in the engine,
as the project statement requires ("the core data processing must genuinely happen using
the selected execution technology").

---

## 2. Parsing strategy

### What the data actually looks like

Before writing the rules, we profiled both raw files (3,461,613 lines):

| Finding | Count | Consequence for the rules |
|---|---|---|
| line that does not match the log format at all | 1 (`alyssa.p`, truncated) | must be counted as malformed |
| **Jul95 ends without a trailing newline** | 1 | batching must frame lines per file (see §4) |
| bytes field is `-` | 33,904 | treated as 0 (required by the statement) |
| request with only 2 tokens (no protocol) | 4,897 | protocol becomes `''` |
| request with > 3 tokens (spaces in URL, pasted HTML, …) | 1,571 | path = 2nd token, protocol = last token if it is `HTTP/…` |
| request containing an embedded `"` | 32 | the request capture must be greedy |
| single-token / binary-garbage request (status 400) | 11 | still a real request, so it counts in Q1/Q3 |
| lines with non-ASCII bytes | 18 | decode as latin-1; whitespace classes must be ASCII-only |
| request containing a **tab** | 1 | tab is a token separator; never appears inside a field |
| carriage returns | 0 | (Hadoop also splits on `\r`; verified not to matter) |

### The rules (R1–R4, in `logetl/spec.py`)

* **R1** one line = one record, split on `\n` only; a last line without `\n` is still a record.
* **R2** a record is *well-formed* iff the whole line matches `LINE_REGEX`; otherwise it is
  *malformed*: counted, stored for auditing (Mongo: `valid:false` doc with the raw line; MR: an
  `M` record with batch id + byte offset), and excluded from the queries. Nothing is dropped silently.
* **R3** `host`, `timestamp` (`YYYY-MM-DD HH:MM:SS -0400`, server local time as recorded, with no
  timezone conversion), `log_date`, `log_hour` (0–23), `status_code`, `bytes_transferred` (`-` → 0).
* **R4** the request string is split into `http_method` (1st token), `resource_path` (2nd token)
  and `protocol_version` (last token, only if there are ≥ 3 tokens and it starts with `HTTP/`).
  Missing parts become `''`.

```
LINE_REGEX     ^([^ \t]+) [^ \t]+ [^ \t]+ \[([0-9]{2})/(Jan|…|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-][0-9]{4})\] "([^\n]*)" ([0-9]{3}) ([0-9]+|-)[ \t]*$
REQUEST_REGEX  ^[ \t]*([^ \t]+)[ \t]+([^ \t]+)
PROTOCOL_REGEX ^[ \t]*[^ \t]+[ \t]+[^ \t]+[^\n]*[ \t](HTTP/[^ \t]*)[ \t]*$
```

### Why the regexes avoid `\s`, `\S`, `\d` and `.`

Python, Java and PCRE (MongoDB) disagree on these for non-ASCII input. In Python, `\s` matches
U+0085 and U+00A0. Java treats U+0085 as a line terminator for `.` and `$`. Since we decode bytes
as latin-1, byte `0x85` *is* U+0085, and the dataset contains such bytes. Using only explicit ASCII
classes (`[ \t]`, `[^ \t]`, `[0-9]`, `[^\n]`) makes the patterns behave identically in every engine.
Java additionally compiles with `Pattern.UNIX_LINES`.

### Encoding

Every pipeline decodes input bytes as **ISO-8859-1 (latin-1)**: one byte becomes one character,
and decoding can never fail. Text leaving an engine is UTF-8. So `resource_path` values are
byte-for-byte identical across engines, and string ordering (Q2 tie-break) is code-point order
everywhere.

---

## 3. ETL workflow

```
  raw files ──► controller: batch k (N raw lines, unmodified)
                   │
     ┌─────────────┴──────────────────────────────────────────────────────────────┐
     │ MongoDB                                │ MapReduce                          │
     │ E: insert_many → raw_lines             │ E: hdfs dfs -put (stdin) →         │
     │    {batch_id, line_no, raw}            │    /etl/{run}/raw/batch_k.log      │
     │ T: aggregate on raw_lines:             │ T: ParseJob (map-only) →           │
     │    $regexFind ×3, month map, '-'→0,    │    /etl/{run}/parsed/batch_k/      │
     │    $toInt/$toLong, $merge→parsed_logs  │    "V\t9 fields" | "M\tbatch\toff" │
     │    count valid/malformed in Mongo      │    counters RECORDS/VALID/MALFORMED│
     └─────────────┬──────────────────────────────────────────────────────────────┘
                   │ (repeat for every batch)
                   ▼
     Queries over ALL parsed batches, inside the engine
       MongoDB : $match valid → $group (2-level for distinct) → $sort [→ $limit 20]
       MR      : q1 / q2 / q3 jobs reading /etl/{run}/parsed/*
                   │
                   ▼
     L: controller loads run + batch + query metadata + result rows into PostgreSQL
        in ONE transaction → COMMIT  ◄── runtime clock stops here
```

### How each query is implemented

| Query | MongoDB | MapReduce |
|---|---|---|
| Q1 daily traffic | `$group {date,status}` with `$sum:1`, `$sum:bytes` | key `date\tstatus`, value `(1,bytes)`, **combiner** + 1 reducer |
| Q2 top 20 | `$group {path,host}`, then `$group path` (count of groups = distinct hosts), `$sort {count:-1, path:1}`, `$limit 20` | key `path`, value `host\tbytes`; single reducer keeps a 20-entry `TreeSet` ordered `(count desc, path asc)`, emitted in `cleanup()`. No combiner: distinct counts can't be merged from partials |
| Q3 hourly errors | `$group {date,hour,host}` with error count, then `$group {date,hour}`: totals, errors, `#hosts with errors>0`, `$divide` | key `date\tHH` (zero-padded so the shuffle sorts hours numerically), reducer counts and keeps a `HashSet` of error hosts |

Using a two-level `$group` in MongoDB instead of `$addToSet` avoids building huge host arrays
for popular paths (e.g. `/images/NASA-logosmall.gif` has ~100k distinct hosts).

---

## 4. Batching approach

* **Batch size = number of input log records (lines)** per batch, set with `--batch-size`.
  The default is 500,000, which gives 7 batches for the full dataset.
* **Batch ids start at 1** and increase by 1. The last batch may be smaller and still counts.
* The input files are one logical stream in the given order (Jul95 then Aug95), so a batch may
  span the file boundary. The number of batches is therefore always `ceil(total / batch_size)`
  and doesn't depend on how the data is split into files.
* **Framing per file**: Jul95 ends with the truncated record `alyssa.p` and *no newline*.
  Naively concatenating the files would glue it onto Aug95's first line, silently turning two
  records into one wrong record. The batcher terminates each line per file, so it stays a
  separate (malformed) record. Covered by a unit test.
* The controller does **framing only**. It never parses, filters or converts a line. The raw
  bytes of each line reach the engine unchanged (MongoDB: latin-1 string; HDFS: the exact bytes).
* Each batch goes through the full Extract + Transform step *in the engine* (one aggregation in
  MongoDB, one YARN job in MapReduce). The engine reports `records / valid / malformed` for the
  batch. The controller checks that `records` equals the number of lines it sent, so no record can
  get lost in transit.
* The queries run once, after the last batch, over all parsed batches. They can't run per batch
  and then be merged: Q2's top 20 and the distinct-host counts of Q2/Q3 are not decomposable
  over batches (a host can appear in many batches).
* **Average batch size = total records processed / number of non-empty batches**, stored in
  `etl_run.avg_batch_size`.
* **Runtime** = from the moment the tool starts reading the input until the PostgreSQL commit of
  the final results. Engine health checks, staging cleanup and report rendering are not included.

---

## 5. Relational reporting schema (PostgreSQL) – `sql/schema.sql`

One table per query, plus three metadata tables:

```
etl_run (run_id PK, pipeline, batch_size, input_files[], started_at, finished_at,
         runtime_seconds, total_records, valid_records, malformed_records,
         num_batches, avg_batch_size, status, error_message)
   │1
   ├──< etl_batch       (run_id, batch_id) PK, record_count, valid_count, malformed_count,
   │                     started_at, finished_at, duration_seconds
   ├──< query_execution (run_id, query_name) PK, pipeline, batch_id, executed_at,
   │                     runtime_seconds, row_count
   ├──< q1_daily_traffic  (run_id, log_date, status_code) PK, pipeline, batch_id, executed_at,
   │                       request_count, total_bytes
   ├──< q2_top_resources  (run_id, rank) PK, pipeline, batch_id, executed_at,
   │                       resource_path, request_count, total_bytes, distinct_host_count
   └──< q3_hourly_errors  (run_id, log_date, log_hour) PK, pipeline, batch_id, executed_at,
                           error_request_count, total_request_count, error_rate, distinct_error_hosts
```

* Every result row carries **pipeline, run_id, batch_id and executed_at**, as required.
* Results aggregate *all* batches, so `batch_id` on a result row is the id of the **last batch
  included** ("results as of batch N"). Per-batch detail lives in `etl_batch`.
* `q2_top_resources.rank` stores the order the engine computed, so the report doesn't
  depend on PostgreSQL collation to re-sort ties.
* `error_rate` is `DOUBLE PRECISION`, left unrounded: rounding is presentation, not computation.
* A run is loaded in **one transaction**: it is either fully present or absent. Failed runs keep
  an `etl_run` row with `status='failed'` and the error message.
* The report shows the metadata the statement lists: selected pipeline, query name, runtime
  (whole run and per query), batch ID, batch size, and average batch size.

---

## 6. Plan for ensuring equivalence across pipelines

1. **One spec, executed rather than retyped.** The three regexes live only in `spec.py`.
   MongoDB uses those strings directly in `$regexFind`. The controller passes the same strings
   to the Java jobs as base64-encoded Hadoop properties (`-D logetl.regex.*.b64`), so no shell or
   Windows quoting can alter them. Pig (`REGEX_EXTRACT_ALL`) and Hive (`regexp_extract`) will
   receive the same strings in Phase 2.
2. **Portable regex dialect.** Only ASCII classes, no `.`/`\s`/`\d` (see §2), so Java, PCRE, Python
   (and Pig/Hive, which use Java regex) agree.
3. **Same encoding everywhere**: latin-1 in, UTF-8 out.
4. **Same input to every engine**: the identical batcher feeds every pipeline the same raw bytes.
5. **Deterministic query definitions**: explicit tie-break for Q2 (`count desc, path asc`),
   explicit error range 400–599, unrounded `error_rate`, no implicit filtering.
6. **Same interface and same loader**: every pipeline returns rows in the column order of
   `spec.QUERIES`, and the *same* controller code writes them to PostgreSQL.
7. **Automated verification** – `python -m logetl compare RUN_A RUN_B` does a `FULL OUTER JOIN`
   of every result table in SQL. Integer columns must be identical, and `error_rate` may differ by
   at most 1e-12 (the engines print doubles differently). It also compares the record, malformed
   and batch counts.
8. **Edge-case fixture** – `tests/fixtures/edge_cases.log` holds 63 real lines covering every
   quirk in §2. Both engines' parsed outputs were checked field by field against the rules
   (0 differences). The fixture also makes a fast demo (MongoDB < 1 s).

---

## 7. Prototype results (full dataset, batch size 500,000)

Environment: Docker Desktop on Windows 11, 22 logical CPUs, 16 GB RAM, single-node HDFS/YARN.

| | MongoDB | MapReduce |
|---|---:|---:|
| Records processed | 3,461,613 | 3,461,613 |
| Malformed records | 1 | 1 |
| Batches (6 × 500,000 + 461,613) | 7 | 7 |
| Average batch size | 494,516.143 | 494,516.143 |
| Extract + Transform, all 7 batches | 184.5 s (21–45 s / batch) | 210.8 s (28–33 s / batch) |
| Q1 daily traffic (295 rows) | 5.4 s | 35.4 s |
| Q2 top 20 resources (20 rows) | 39.9 s | 40.7 s |
| Q3 hourly errors (1,369 rows) | 9.7 s | 36.7 s |
| **Total runtime** (read input → PostgreSQL commit) | **242.8 s** | **326.3 s** |
| `compare` verdict | **EQUIVALENT**: every row identical in all 3 queries | |

The same two pipelines on the 63-line edge-case fixture with batch size 10 (7 batches):
MongoDB **0.3 s**, MapReduce **325.7 s**, also EQUIVALENT.

**First observations, to be expanded in Phase 2:**

* **MapReduce has a large fixed cost per job.** Every batch and every query is a YARN
  application (client JVM, ApplicationMaster, container launch). That costs about 28 s even for a
  10-record batch, so MapReduce runtime is dominated by the *number of batches*, not the data
  volume: 63 records and 3.46 M records take nearly the same time. Small batch sizes are
  therefore very expensive for MapReduce and nearly free for MongoDB. This is the batching
  behaviour we will measure systematically in Phase 2.
* **MongoDB's first batch is slower** (45 s vs about 23 s), which is collection and WiredTiger
  cache warm-up.
* **Q2 is the most expensive query in both engines**, since it needs a distinct count per path
  over about 3.4 M records. MongoDB's two-level `$group` spills to disk (`allowDiskUse`). MapReduce
  funnels everything through a single reducer, because a global top-N needs one place that sees
  every path.
* **Implementation effort:** MongoDB needed about 150 lines of declarative pipeline stages.
  MapReduce needed 8 Java classes, a custom `Writable`, and explicit choices about combiners,
  reducer count, and key padding for sort order. The extra code buys explicit control.
* Both runs were done one after the other on the same machine with the same batch size, as the
  statement requires for a fair comparison.

---

## 8. Open questions for the reviewer

1. **`batch_id` on result rows.** We store the last batch id included in the results
   ("results as of batch N"), plus full per-batch detail in `etl_batch`. Is that the intended
   meaning, or should we also persist per-batch partial aggregates?
2. **One-token requests** (11 binary-garbage lines answered with 400) are treated as
   well-formed records with empty method/path, because they are real requests that should count
   in the error analysis. The alternative is to classify them as malformed.

## 9. Phase 2 plan

* **Pig**: per batch, `LOAD` the raw batch from HDFS, `REGEX_EXTRACT_ALL(line, LINE_REGEX)`,
  then `STORE` the parsed batch. The queries are `GROUP` / `COUNT` / nested `DISTINCT` /
  `ORDER … LIMIT 20`. Same YARN cluster, regexes passed as Pig parameters.
* **Hive**: an external table per raw batch directory, `INSERT INTO parsed PARTITION(batch_id=k)
  SELECT regexp_extract(...)`, then HiveQL `GROUP BY` / `COUNT(DISTINCT)` queries. Same cluster.
* Run an experiment matrix (all four pipelines × several batch sizes, with repetitions) and
  report runtime, per-batch overhead, and correctness via `compare`.
* Compact PDF report and the video demo.
