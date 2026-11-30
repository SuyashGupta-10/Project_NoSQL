# Final submission (Phase 2)

How this repository covers each item of the "Final Submission Requirements":

| # | Required item | Where |
|---|---|---|
| 1 | Source code and scripts for all pipelines | MongoDB: [logetl/pipelines/mongodb.py](../logetl/pipelines/mongodb.py) · MapReduce: [mapreduce/](../mapreduce/) · Pig: [pig/](../pig/) + [logetl/pipelines/pig.py](../logetl/pipelines/pig.py) · Hive: [hive/](../hive/) + [logetl/pipelines/hive.py](../logetl/pipelines/hive.py) · shared framework: [logetl/](../logetl/) |
| 2 | Git repository link | https://github.com/SuyashGupta-10/Project_NoSQL |
| 3 | Compact report (PDF) | [Report.pdf](Report.pdf) (regenerate with `python deliverables/build_report.py`) |
| 4 | Video presentation | recorded by the group; plan and MongoDB script in [VIDEO_GUIDE.md](VIDEO_GUIDE.md) |
| 5 | Relational schema and load scripts | [sql/schema.sql](../sql/schema.sql) and loader [logetl/db.py](../logetl/db.py) (PostgreSQL); MapReduce runner: [mapreduce/etl_db.py](../mapreduce/etl_db.py) (same PostgreSQL schema, copy in [mapreduce/sql/schema.sql](../mapreduce/sql/schema.sql)) |
| 6 | Sample outputs | [sample_outputs/](sample_outputs/) (MongoDB reports from PostgreSQL), MapReduce [mapreduce/mapreduce_report.txt](../mapreduce/mapreduce_report.txt) + PostgreSQL dump [mapreduce/mapreduce_run.sql](../mapreduce/mapreduce_run.sql), [docs/hive_report/hive_report.pdf](../docs/hive_report/hive_report.pdf) |

## Who did what

| Member | Roll number | Pipeline |
|---|---|---|
| Suyash Gupta | BT2024117 | MongoDB; shared framework (controller, spec, schema, reporting) |
| Melvin Infant A | PH2025506 | MapReduce (Hadoop Streaming) |
| Pushkar Yadav | BT2024153 | Pig |
| Vishal Sriram | BT2024036 | Hive |
