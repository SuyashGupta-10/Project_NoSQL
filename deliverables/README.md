# Final submission (Phase 2)

How this repository covers each item of the "Final Submission Requirements":

| # | Required item | Where | Status |
|---|---|---|---|
| 1 | Source code and scripts for all pipelines | MongoDB: [logetl/pipelines/mongodb.py](../logetl/pipelines/mongodb.py) · MapReduce: [mapreduce/](../mapreduce/) · Pig: [pig/](../pig/) + [logetl/pipelines/pig.py](../logetl/pipelines/pig.py) · Hive: [hive/](../hive/) + [logetl/pipelines/hive.py](../logetl/pipelines/hive.py) · shared framework: [logetl/](../logetl/) | ✅ all four final |
| – | Final deliverables ZIP (OneDrive) | [DAS839_NoSQL_Final_Submission](https://iiitbac-my.sharepoint.com/:f:/r/personal/suyash_gupta_iiitb_ac_in/Documents/DAS839_NoSQL_Final_Submission?d=w392b5c63e1334bffb12f7483ad5a988c&csf=1&web=1&e=cdsuRD) | ✅ |
| – | Video presentation (OneDrive) | [nosql_video folder](https://iiitbac-my.sharepoint.com/personal/vishal_sriram_iiitb_ac_in/_layouts/15/onedrive.aspx?id=%2Fpersonal%2Fvishal%5Fsriram%5Fiiitb%5Fac%5Fin%2FDocuments%2Fnosql%5Fvideo&viewid=b7366967%2Daa79%2D47da%2Da718%2D1863b62e9ea2&ga=1) | ✅ |
| 2 | Git repository link | https://github.com/SuyashGupta-10/Project_NoSQL | ✅ |
| 3 | Compact report (PDF) | [Report.pdf](Report.pdf) | ✅ final |
| 4 | Video presentation | [OneDrive nosql_video folder](https://iiitbac-my.sharepoint.com/personal/vishal_sriram_iiitb_ac_in/_layouts/15/onedrive.aspx?id=%2Fpersonal%2Fvishal%5Fsriram%5Fiiitb%5Fac%5Fin%2FDocuments%2Fnosql%5Fvideo&viewid=b7366967%2Daa79%2D47da%2Da718%2D1863b62e9ea2&ga=1) | ✅ recorded |
| 5 | Relational schema and load scripts | [sql/schema.sql](../sql/schema.sql) + loader [logetl/db.py](../logetl/db.py) (MongoDB, Pig, Hive); MapReduce loader [mapreduce/etl_db.py](../mapreduce/etl_db.py) with the same schema ([mapreduce/sql/schema.sql](../mapreduce/sql/schema.sql)) | ✅ |
| 6 | Sample outputs | see the table below | ✅ MongoDB, MapReduce, Hive |

## Sample outputs per pipeline

| Pipeline | Owner | Output | Status |
|---|---|---|---|
| MongoDB | Suyash Gupta | [sample_outputs/mongodb_full_dataset_report.txt](sample_outputs/mongodb_full_dataset_report.txt), [sample_outputs/mongodb_edge_case_fixture_report.txt](sample_outputs/mongodb_edge_case_fixture_report.txt), [sample_outputs/stored_runs.txt](sample_outputs/stored_runs.txt) | ✅ |
| MapReduce | Melvin Infant A | [mapreduce/mapreduce_report.txt](../mapreduce/mapreduce_report.txt) + PostgreSQL dump [mapreduce/mapreduce_run.sql](../mapreduce/mapreduce_run.sql) | ✅ |
| Hive | Vishal Sriram | [docs/hive_report/hive_report.pdf](../docs/hive_report/hive_report.pdf) | ✅ |
| Pig | Pushkar Yadav | no run output was included with the Pig submission | – |

A report for any stored run can be reproduced from PostgreSQL, for example for Pig:

```bash
python -m logetl report --pipeline pig --all > deliverables/sample_outputs/pig_full_dataset_report.txt
```

The same command with `--pipeline mongodb` or `--pipeline hive` reproduces the other reports.

## Who did what

| Member | Roll number | Pipeline |
|---|---|---|
| Suyash Gupta | BT2024117 | MongoDB; shared framework (controller, spec, schema, reporting) |
| Melvin Infant A | PH2025506 | MapReduce (Hadoop Streaming) |
| Pushkar Yadav | BT2024153 | Pig |
| Vishal Sriram | BT2024036 | Hive |
