"""
Builds deliverables/Report.pdf (the compact Phase 2 report) with reportlab + matplotlib.

    python deliverables/build_report.py

Every number in this report comes from a pipeline owner's own run:
  MongoDB   - Suyash Gupta,      stored run mongodb-20261117-105053-8deb (sample_outputs/)
  MapReduce - Melvin Infant A,   mapreduce/mapreduce_report.txt (+ PostgreSQL dump mapreduce/mapreduce_run.sql)
  Hive      - Vishal Sriram,     docs/hive_report/hive_report.pdf
  Pig       - Pushkar Yadav,     pig/ (final implementation; no measured run was submitted)
Edit the data blocks below and re-run to regenerate.
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate,
                                Spacer, Table, TableStyle)

HERE = Path(__file__).resolve().parent
OUT = HERE / "Report.pdf"
FIG = HERE / "figures"
FIG.mkdir(exist_ok=True)
REPO = "https://github.com/SuyashGupta-10/Project_NoSQL"
VIDEO = ("https://iiitbac-my.sharepoint.com/personal/vishal_sriram_iiitb_ac_in/_layouts/15/onedrive.aspx"
         "?id=%2Fpersonal%2Fvishal%5Fsriram%5Fiiitb%5Fac%5Fin%2FDocuments%2Fnosql%5Fvideo"
         "&viewid=b7366967%2Daa79%2D47da%2Da718%2D1863b62e9ea2&ga=1")
ZIP = ("https://iiitbac-my.sharepoint.com/:f:/r/personal/suyash_gupta_iiitb_ac_in/Documents/"
       "DAS839_NoSQL_Final_Submission?d=w392b5c63e1334bffb12f7483ad5a988c&csf=1&web=1&e=cdsuRD")

TEAM = [
    ("Suyash Gupta", "BT2024117", "MongoDB pipeline; shared framework (controller, spec, PostgreSQL schema, reporting)"),
    ("Melvin Infant A", "PH2025506", "MapReduce pipeline (Hadoop Streaming)"),
    ("Pushkar Yadav", "BT2024153", "Pig pipeline (Pig Latin)"),
    ("Vishal Sriram", "BT2024036", "Hive pipeline (HiveQL on HiveServer2)"),
]

# MongoDB run (Suyash's machine: Windows 11, Docker Desktop, 22 logical CPUs, 16 GB RAM)
MONGO_BATCHES = [44.923, 24.474, 25.141, 22.688, 22.780, 23.224, 21.340]
MONGO_QUERIES = {"Q1": 5.375, "Q2": 39.885, "Q3": 9.648}
MONGO_TOTAL = 242.817

# ------------------------------------------------------------------------------------------
styles = getSampleStyleSheet()
H1 = ParagraphStyle("H1", parent=styles["Heading1"], fontSize=14, spaceBefore=10, spaceAfter=5,
                    textColor=colors.HexColor("#1f3b63"))
H2 = ParagraphStyle("H2", parent=styles["Heading2"], fontSize=11.5, spaceBefore=7, spaceAfter=3,
                    textColor=colors.HexColor("#1f3b63"))
B = ParagraphStyle("B", parent=styles["BodyText"], fontSize=9.4, leading=12.6, spaceAfter=4)
SMALL = ParagraphStyle("S", parent=B, fontSize=8.2, leading=10.5)
CODE = ParagraphStyle("C", parent=B, fontName="Courier", fontSize=7.3, leading=9, backColor=colors.HexColor("#f4f6f8"),
                      borderPadding=4, spaceBefore=2, spaceAfter=6)
CAP = ParagraphStyle("Cap", parent=SMALL, alignment=TA_CENTER, textColor=colors.HexColor("#555555"))
TITLE = ParagraphStyle("T", parent=styles["Title"], fontSize=19, leading=23, textColor=colors.HexColor("#1f3b63"))


def p(text, style=B):
    return Paragraph(text, style)


def bullets(items, style=B):
    return [Paragraph(f"&bull;&nbsp;{t}", ParagraphStyle("bl", parent=style, leftIndent=10, firstLineIndent=-7))
            for t in items]


def table(rows, widths, header=True, font=8.2):
    data = [[Paragraph(str(c), ParagraphStyle("tc", parent=SMALL, fontSize=font, leading=font + 2.2)) for c in r]
            for r in rows]
    t = Table(data, colWidths=widths, repeatRows=1 if header else 0)
    st = [("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#b8c2cc")),
          ("VALIGN", (0, 0), (-1, -1), "TOP"),
          ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4),
          ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)]
    if header:
        st += [("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e3eaf2"))]
    t.setStyle(TableStyle(st))
    return t


def cover_link(label, name, url):
    """A labelled clickable link plus the full URL in small type (so it also works on paper)."""
    u = url.replace("&", "&amp;")
    return [p(f"{label}: <link href='{u}' color='blue'>{name}</link>", CAP),
            p(f"<link href='{u}' color='blue'>{u}</link>",
              ParagraphStyle("url", parent=CAP, fontSize=6.5, leading=8, wordWrap="CJK")),
            Spacer(1, 0.25 * cm)]


def code(text):
    return Paragraph(text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                     .replace("\n", "<br/>").replace(" ", "&nbsp;"), CODE)


# ------------------------------------------------------------------------------------------
def figure_architecture():
    fig, ax = plt.subplots(figsize=(7.6, 3.5), dpi=200)
    ax.set_xlim(0, 100); ax.set_ylim(0, 50); ax.axis("off")

    def box(x, y, w, h, text, fc="#e3eaf2", ec="#1f3b63", fs=7.5, bold=False):
        ax.add_patch(plt.Rectangle((x, y), w, h, fc=fc, ec=ec, lw=1))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs,
                fontweight="bold" if bold else "normal", wrap=True)

    def arrow(x1, y1, x2, y2):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="->", lw=0.9, color="#333333"))

    box(1, 36, 17, 10, "Raw NASA logs\nJul95 + Aug95\n3,461,613 lines", fc="#fff4e0", ec="#b07a1a")
    box(23, 36, 30, 10, "CLI / interactive menu\n(select exactly ONE pipeline)\nbatcher - clock - loader", bold=False)
    box(58, 36, 30, 10, "logetl/spec.py\nregexes (rules R1-R4)\nquery definitions", fc="#eef7ee", ec="#2e7d32", fs=7)
    arrow(18, 41, 23, 41); arrow(58, 41, 53, 41)
    engines = [("MongoDB\naggregation\npipelines", "Suyash"), ("MapReduce\nHadoop Streaming\n(standalone runner)", "Melvin"),
               ("Pig\nPig Latin\non YARN", "Pushkar"), ("Hive\nHiveQL\n(HiveServer2)", "Vishal")]
    for i, (name, who) in enumerate(engines):
        x = 3 + i * 24
        box(x, 17, 20, 12, f"{name}\n[{who}]", fc="#f3f0fa", ec="#5b3f99", fs=7)
        arrow(38, 36, x + 10, 29)
        arrow(x + 10, 17, 50, 11)
    ax.text(62, 32.5, "one pipeline per run", ha="left", fontsize=6.5, style="italic", color="#5b3f99")
    box(18, 1, 52, 10, "PostgreSQL\nrun + batch + query metadata\nq1_daily_traffic, q2_top_resources, q3_hourly_errors",
        fc="#e8f1fb", ec="#1f5fa8", fs=6.8)
    box(76, 1, 22, 10, "report module\n(reads only the DB)", fc="#eef7ee", ec="#2e7d32", fs=7)
    arrow(70, 6, 76, 6)
    path = FIG / "architecture.png"
    fig.savefig(path, bbox_inches="tight"); plt.close(fig)
    return path


def figure_mongo_timing():
    fig, ax = plt.subplots(figsize=(7.2, 2.3), dpi=200)
    labels = [f"B{i}" for i in range(1, 8)] + list(MONGO_QUERIES)
    vals = MONGO_BATCHES + list(MONGO_QUERIES.values())
    cols = ["#5b8bd0"] * 7 + ["#d08a3c"] * 3
    bars = ax.bar(labels, vals, color=cols)
    for b_, v in zip(bars, vals):
        ax.text(b_.get_x() + b_.get_width() / 2, v + 0.8, f"{v:.1f}", ha="center", fontsize=6.5)
    ax.set_ylabel("seconds", fontsize=7.5); ax.tick_params(labelsize=7)
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_title(f"MongoDB pipeline, full dataset, batch size 500,000: total {MONGO_TOTAL:.1f} s "
                 "(blue = Extract+Transform per batch, orange = queries)", fontsize=7.5)
    path = FIG / "mongodb_timing.png"
    fig.savefig(path, bbox_inches="tight"); plt.close(fig)
    return path


# ------------------------------------------------------------------------------------------
def build():
    story = []
    W = 17.4 * cm

    # ---------------- title page ----------------
    story += [Spacer(1, 2.2 * cm),
              p("Multi-Pipeline ETL and Reporting Framework<br/>for Web Server Log Analytics", TITLE),
              p("DAS 839 - NoSQL Systems &middot; End-Semester Project &middot; Compact Report", CAP),
              Spacer(1, 0.8 * cm),
              table([["Member", "Roll number", "Responsibility"]] + [list(t) for t in TEAM],
                    [3.6 * cm, 2.6 * cm, 11.2 * cm], font=9),
              Spacer(1, 0.6 * cm),
              *cover_link("Video presentation (OneDrive)", "nosql_video folder", VIDEO),
              *cover_link("Final deliverables ZIP (OneDrive)", "DAS839_NoSQL_Final_Submission", ZIP),
              p(f"Git repository: <link href='{REPO}' color='blue'>{REPO}</link>", CAP),
              Spacer(1, 0.6 * cm),
              p("The tool reads the official NASA Kennedy Space Center HTTP logs (July and August 1995), "
                "parses and transforms every record, runs three mandatory analytical queries, and loads the "
                "aggregated results with run, batch and query metadata into a relational database. The same "
                "workload is implemented four times - MongoDB, MapReduce, Pig and Hive - so the paradigms can "
                "be compared on correctness, runtime, implementation effort and suitability. Each pipeline "
                "section and every measurement in this report is the work and finding of that pipeline's owner."),
              PageBreak()]

    # ---------------- 1 architecture ----------------
    story += [p("1. Architecture", H1),
              p("A Python controller (<font face='Courier'>logetl/</font>) is the single entry point. The user "
                "selects exactly one pipeline from a menu (<font face='Courier'>python -m logetl</font>) or the "
                "command line. The controller frames the raw input into batches, drives the selected engine "
                "through a fixed five-call interface, measures the runtime and loads the results into "
                "PostgreSQL in one transaction. A separate report module reads only from the database. All "
                "infrastructure (PostgreSQL 16, MongoDB 7, a Hadoop 3.3.6 HDFS + YARN cluster, HiveServer2 "
                "4.0.1, Pig 0.17) is defined in one <font face='Courier'>docker-compose.yml</font>."),
              Image(str(figure_architecture()), width=W, height=W * 3.5 / 7.6 * 0.93),
              p("Figure 1. Overall architecture; the owner of each engine is shown in brackets.", CAP),
              table([["Interface call", "Purpose", "Timed?"],
                     ["check_available()", "engine reachable? clear message otherwise", "no"],
                     ["begin_run(run_id)", "create an empty staging area (collections / HDFS dirs / Hive DB)", "no"],
                     ["process_batch(batch) x N", "Extract + Transform one batch inside the engine; return record / valid / malformed counts", "yes"],
                     ["run_query(name) x 3", "aggregate over all parsed batches inside the engine; return result rows", "yes"],
                     ["end_run()", "drop staging data", "no"]],
                    [4.2 * cm, 11.4 * cm, 1.8 * cm]),
              Spacer(1, 3),
              p("The engines return only counts and final result rows, so the core processing genuinely happens "
                "in the selected technology. The MapReduce pipeline was delivered as a standalone Hadoop "
                "Streaming runner (<font face='Courier'>mapreduce/run_etl.py</font>) with its own batching, "
                "loader and report that follow the same specification.", SMALL)]

    # ---------------- 2 parsing ----------------
    story += [p("2. Parsing approach (shared specification)", H1),
              p("All parsing rules live in <font face='Courier'>logetl/spec.py</font>; every pipeline uses the "
                "same three regular expressions. Profiling the two raw files before writing the rules found:"),
              table([["Finding in the raw data", "Count", "Rule"],
                     ["truncated line <font face='Courier'>alyssa.p</font> (end of Jul95, no trailing newline)", "1", "malformed: counted, kept, excluded from queries"],
                     ["bytes field is '-'", "33,904", "bytes_transferred = 0"],
                     ["request without protocol / with extra tokens", "4,897 / 1,571", "method = 1st token, path = 2nd, protocol = last token if it starts with HTTP/"],
                     ["embedded double quote in the request", "32", "greedy request capture"],
                     ["single-token or binary request (status 400)", "11", "well-formed record, empty method/path (it still counts as an error)"],
                     ["non-ASCII bytes / a TAB inside a request", "18 / 1", "decode as ISO-8859-1; ASCII-only regex classes"]],
                    [8.6 * cm, 2.2 * cm, 6.6 * cm]),
              Spacer(1, 4),
              code("LINE_REGEX     ^([^ \\t]+) [^ \\t]+ [^ \\t]+ \\[([0-9]{2})/(Jan|...|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2})\n"
                   "               ([+-][0-9]{4})\\] \"([^\\n]*)\" ([0-9]{3}) ([0-9]+|-)[ \\t]*$\n"
                   "REQUEST_REGEX  ^[ \\t]*([^ \\t]+)[ \\t]+([^ \\t]+)\n"
                   "PROTOCOL_REGEX ^[ \\t]*[^ \\t]+[ \\t]+[^ \\t]+[^\\n]*[ \\t](HTTP/[^ \\t]*)[ \\t]*$"),
              p("The patterns avoid <font face='Courier'>\\s \\S \\d .</font> because Python, Java and PCRE "
                "(MongoDB) disagree on them for non-ASCII characters; only explicit ASCII classes are used. "
                "Extracted fields: host, timestamp, log_date, log_hour, http_method, resource_path, "
                "protocol_version, status_code, bytes_transferred. A line that does not match LINE_REGEX is "
                "malformed: it is counted and stored for auditing, never silently dropped.")]

    # ---------------- 3 ETL + batching ----------------
    story += [p("3. ETL workflow and batching logic", H1),
              *bullets([
                  "<b>Batch size</b> = number of input log records per batch. Batch ids start at 1; the last, "
                  "smaller batch is still a batch. The input files form one logical stream (Jul95 then Aug95), "
                  "framed per file so the truncated last line of Jul95 is never glued to Aug95's first line.",
                  "<b>Extract</b>: the controller only frames raw lines (no parsing, filtering or conversion) and "
                  "hands each batch to the engine unchanged.",
                  "<b>Transform</b>: per batch, inside the engine - parse with the spec regexes, convert types, "
                  "'-' to 0, flag malformed records, report record / valid / malformed counts.",
                  "<b>Queries</b>: run once after the last batch over all parsed batches (top-20 and distinct-host "
                  "counts cannot be merged from per-batch partials).",
                  "<b>Load</b>: run, batch, query metadata and result rows are written in one transaction.",
                  "<b>Average batch size</b> = total records / number of non-empty batches. <b>Runtime</b> = from "
                  "starting to read the input until the results are committed to the database; health checks, "
                  "cleanup and report rendering are excluded. All runs below use batch size 500,000 "
                  "(7 batches: 6 x 500,000 + 461,613; average 494,516.14)."])]

    # ---------------- 4 queries ----------------
    story += [p("4. Query implementation", H1),
              table([["", "Q1 daily traffic", "Q2 top 20 resources", "Q3 hourly errors"],
                     ["Definition", "GROUP BY log_date, status_code: COUNT, SUM(bytes)",
                      "GROUP BY resource_path: COUNT, SUM(bytes), COUNT(DISTINCT host); ORDER BY count DESC, path ASC; LIMIT 20",
                      "GROUP BY log_date, log_hour: errors (400-599), total, error_rate, COUNT(DISTINCT error host)"],
                     ["MongoDB", "$group {date,status}", "$group {path,host} then $group path; $sort; $limit 20",
                      "$group {date,hour,host} then $group {date,hour}; $divide"],
                     ["MapReduce", "streaming mapper key date/status, reducer sums", "mapper key path, reducer counts and keeps top 20",
                      "mapper key date/hour, reducer counts + error-host set"],
                     ["Pig", "GROUP BY (log_date, status_code); SUM", "GROUP (path, host) then GROUP path; COUNT_STAR; ORDER; LIMIT 20",
                      "GROUP (date, hour, host) then GROUP (date, hour); nested FILTER for error hosts"],
                     ["Hive", "GROUP BY on ORC parsed_logs", "two-level GROUP BY; ORDER BY; LIMIT 20",
                      "GROUP BY with conditional counts"]],
                    [2.2 * cm, 4.4 * cm, 5.6 * cm, 5.2 * cm], font=7.6)]

    # ---------------- 5 schema ----------------
    story += [p("5. Result schema (relational store)", H1),
              p("<font face='Courier'>sql/schema.sql</font> (PostgreSQL): one table per query plus three metadata "
                "tables. Every result row carries pipeline, run_id, batch_id and executed_at; batch_id on a "
                "result row is the last batch included (results are cumulative over all batches)."),
              table([["Table", "Key", "Contents"],
                     ["etl_run", "run_id", "pipeline, batch_size, input files, started/finished, runtime, total / valid / malformed records, num_batches, avg_batch_size, status"],
                     ["etl_batch", "run_id, batch_id", "record, valid and malformed counts, duration of each batch"],
                     ["query_execution", "run_id, query_name", "pipeline, batch_id, executed_at, runtime, row count"],
                     ["q1_daily_traffic", "run_id, log_date, status_code", "request_count, total_bytes"],
                     ["q2_top_resources", "run_id, rank", "resource_path, request_count, total_bytes, distinct_host_count"],
                     ["q3_hourly_errors", "run_id, log_date, log_hour", "error_request_count, total_request_count, error_rate, distinct_error_hosts"]],
                    [3.4 * cm, 4.3 * cm, 9.7 * cm]),
              p("The MapReduce runner loads the same schema in PostgreSQL through its own loader "
                "(<font face='Courier'>mapreduce/etl_db.py</font>).", SMALL)]

    # ---------------- 6 pipelines ----------------
    story += [PageBreak(), p("6. Pipeline implementations and findings", H1)]

    story += [p("6.1 MongoDB - Suyash Gupta", H2),
              p("Per batch, the raw lines are inserted unmodified into a staging collection; one aggregation "
                "pipeline then parses them inside mongod ($regexFind with the spec regexes, month mapping, "
                "$toInt/$toLong, '-' to 0) and $merges well-formed documents (valid: true + 9 fields) and "
                "malformed ones (valid: false + raw line) into <font face='Courier'>parsed_logs</font>; the batch "
                "counts are computed in MongoDB. Queries use two-level $group stages for distinct counts, which "
                "avoids large $addToSet arrays (the top path has 81,518 distinct hosts)."),
              table([["Result (full dataset, batch size 500,000)", "Value"],
                     ["Records / well-formed / malformed", "3,461,613 / 3,461,612 / 1 (in batch 4)"],
                     ["Batches / average batch size", "7 / 494,516.143"],
                     ["Extract + Transform (7 batches)", f"{sum(MONGO_BATCHES):.1f} s (first batch 44.9 s: cache warm-up; then 21-25 s)"],
                     ["Q1 / Q2 / Q3", "5.4 s (295 rows) / 39.9 s (20 rows) / 9.6 s (1,369 rows)"],
                     ["Total runtime", f"<b>{MONGO_TOTAL:.1f} s</b>"],
                     ["Edge-case fixture (63 lines, batch size 10)", "0.3 s; field-by-field identical to the spec rules"]],
                    [7.4 * cm, 10 * cm]),
              Spacer(1, 3),
              Image(str(figure_mongo_timing()), width=W, height=W * 2.3 / 7.2 * 0.95),
              p("Figure 2. MongoDB time per batch and per query (run mongodb-20261117-105053-8deb).", CAP)]

    story += [p("6.2 MapReduce - Melvin Infant A", H2),
              p("Hadoop Streaming with Python mapper and reducer scripts (<font face='Courier'>mapreduce/mr/mr_jobs.py</font>) "
                "that copy the spec regexes verbatim. The runner (<font face='Courier'>run_etl.py</font>) cuts "
                "the input into batch files of N records, uploads them to HDFS and runs one streaming job per "
                "query over all batch files; a local mode simulates map | sort | reduce without Hadoop. Results "
                "and run / batch / query metadata are loaded into PostgreSQL with the team schema by "
                "<font face='Courier'>etl_db.py</font>, and <font face='Courier'>report.py</font> prints them."),
              table([["Result (full dataset, batch size 500,000, Melvin's machine)", "Value"],
                     ["Records / well-formed / malformed", "3,461,613 / 3,461,612 / 1 (in batch 4)"],
                     ["Batches / average batch size", "7 / 494,516.143"],
                     ["Q1 / Q2 / Q3", "53.6 s (295 rows) / 38.2 s (20 rows) / 33.7 s (1,369 rows); top-20 identical to MongoDB "
                      "(e.g. /images/NASA-logosmall.gif 208,798 requests, 81,518 hosts)"],
                     ["Total runtime", "<b>132.8 s</b> (run mapreduce-20261130-100132-cb7a)"],
                     ["Jobs", "one streaming job per query, 7 map tasks (one per batch file) and 1 reducer each"]],
                    [7.4 * cm, 10 * cm]),
              p("Sources: <font face='Courier'>mapreduce/mapreduce_report.txt</font> and the PostgreSQL dump of "
                "the run, <font face='Courier'>mapreduce/mapreduce_run.sql</font>.", SMALL)]

    story += [p("6.3 Pig - Pushkar Yadav", H2),
              p("Per batch, the raw batch is streamed to HDFS and <font face='Courier'>parse.pig</font> runs on "
                "YARN (<font face='Courier'>pig -x mapreduce</font>): REGEX_EXTRACT_ALL with the spec LINE_REGEX, "
                "REGEX_EXTRACT for method / path / protocol, a CASE expression for the month, '-' to 0, "
                "and V / M tagged output for valid and malformed records. The regexes reach Pig through a "
                "parameter file; every backslash is written four times because both the parameter-file reader "
                "and Pig Latin's string-literal parser remove one level of escaping. Three query scripts read "
                "all parsed batches: Q1 GROUP / SUM; Q2 a two-level GROUP (path, host) then path with COUNT_STAR "
                "for distinct hosts, ORDER BY count DESC, path ASC, LIMIT 20; Q3 a two-level GROUP with a nested "
                "FILTER and COUNT_STAR for error hosts. Pig 0.17 is installed into the namenode container by "
                "<font face='Courier'>pig/install_pig.ps1</font>; the adapter also starts the MapReduce "
                "JobHistoryServer that the Pig client queries for job status."),
              p("No measured run was included in the Pig submission, so Pig has no runtime or result figures "
                "in this report.", SMALL)]

    story += [p("6.4 Hive - Vishal Sriram", H2),
              p("HiveServer2 4.0.1 (bundling Hadoop 3.3.6) compiles HiveQL to MapReduce jobs on the shared YARN "
                "cluster; beeline runs the <font face='Courier'>hive/hql/*.hql</font> scripts. Per batch, the "
                "raw file is loaded as a partition of an external text table read as ISO-8859-1, and one "
                "multi-insert job writes both the ORC <font face='Courier'>parsed_logs</font> partition and the "
                "batch counts. The regexes are passed as hivevars with every backslash doubled, and their MD5 is "
                "checked inside Hive before a run."),
              table([["Result (full dataset, batch size 500,000, Vishal's machine)", "Value"],
                     ["Records / malformed / batches", "3,461,613 / 1 (batch 4) / 7"],
                     ["Equivalence to MongoDB", "EQUIVALENT: 295 / 20 / 1,369 identical rows; fixture field-by-field 0 differences"],
                     ["Total runtime", "<b>422.7 s</b> (MongoDB on the same machine: 134.8 s)"],
                     ["Breakdown", "7 batches 274.3 s; Q1 26.8 s; Q2 91.7 s; Q3 28.3 s; about 28 s fixed cost per HiveQL statement"]],
                    [7.4 * cm, 10 * cm]),
              p("Source: <font face='Courier'>docs/hive_report/hive_report.pdf</font>.", SMALL)]

    # ---------------- 7 comparison ----------------
    story += [p("7. Comparison of the four pipelines", H1),
              p("Runtimes were measured by each owner on their own machine, so they are only comparable within a "
                "row group that shares a machine. Same-machine ratios: Hive took 3.1x MongoDB's time on Vishal's "
                "machine."),
              table([["", "MongoDB", "MapReduce", "Pig", "Hive"],
                     ["Owner / machine", "Suyash", "Melvin", "Pushkar", "Vishal"],
                     ["Runtime (full data, batch 500k)", "242.8 s", "132.8 s", "not reported", "422.7 s (MongoDB there: 134.8 s)"],
                     ["Correctness", "1 malformed; 295 / 20 / 1,369 rows", "1 malformed; 295 / 20 / 1,369 rows; top-20 matches", "not reported",
                      "1 malformed; EQUIVALENT to MongoDB on all three queries"],
                     ["Implementation style", "declarative aggregation stages in one database",
                      "explicit map and reduce functions, keys chosen by hand", "dataflow script (LOAD / GROUP / FOREACH / STORE)",
                      "SQL (HiveQL) over partitioned ORC tables"],
                     ["Difficulty", "low-medium: regex and type conversion in pipeline stages",
                      "medium: shuffle keys, sorting and top-N in a single reducer", "medium: 2-argument CONCAT nesting, double regex escaping (param file + literal)",
                      "medium: SerDe / encoding settings, regex escaping, metastore and server setup"],
                     ["Batching behaviour", "cheap per batch (~22 s per 500k records)", "batches become input splits of each query job",
                      "one YARN job chain per batch", "~28 s fixed cost per statement dominates small batches"],
                     ["Suitability for semi-structured logs", "good: flexible documents, fast interactive aggregation",
                      "good at scale, most code to write", "good for ETL dataflows on Hadoop", "best for SQL-style analytics once data is tabular"]],
                    [3.3 * cm, 3.5 * cm, 3.5 * cm, 3.4 * cm, 3.7 * cm], font=7.4)]

    # ---------------- 8 design decisions ----------------
    story += [p("8. Major design decisions", H1),
              *bullets([
                  "One specification file holds the regexes and query definitions; the engines receive the same "
                  "patterns instead of re-typing them, which is the basis of equivalence.",
                  "ISO-8859-1 decoding everywhere and ASCII-only regex classes, so every engine sees and splits the "
                  "same characters.",
                  "Malformed records are kept (raw line / offset) and counted, never dropped; odd but well-formed "
                  "requests count as traffic and errors.",
                  "Deterministic Q2 tie-break (count DESC, path ASC) and unrounded error_rate, so results can be "
                  "compared exactly; <font face='Courier'>python -m logetl compare</font> checks two stored runs row by row.",
                  "One result table per query plus run / batch / query metadata, loaded in a single transaction; the "
                  "runtime clock stops at the commit.",
                  "All services in one docker-compose stack; the Hadoop-based pipelines share one HDFS + YARN cluster, "
                  "so differences come from the programming model, not from different clusters."])]

    doc = SimpleDocTemplate(str(OUT), pagesize=A4, leftMargin=1.8 * cm, rightMargin=1.8 * cm,
                            topMargin=1.6 * cm, bottomMargin=1.5 * cm,
                            title="NASA Log ETL - Compact Report", author="DAS 839 project group")

    def footer(canvas, d):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(colors.HexColor("#777777"))
        canvas.drawString(1.8 * cm, 0.9 * cm, "DAS 839 NoSQL Systems - Multi-Pipeline ETL for NASA HTTP logs")
        canvas.drawRightString(A4[0] - 1.8 * cm, 0.9 * cm, f"page {d.page}")
        canvas.restoreState()

    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    print(f"wrote {OUT}")


if __name__ == "__main__":
    build()
