# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Silver build
# MAGIC
# MAGIC Read one extract date from `lakeview.bronze`, build silver, and write
# MAGIC `lakeview.silver`, the quarantine tables, and `dq.rule_results`.
# MAGIC This notebook only reads and writes. The transforms live in `lakeview`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract date
# MAGIC
# MAGIC Default `2026-11-20` is the extract the generator and the silver row
# MAGIC counts use. Widgets return strings. Partitioned bronze tables are
# MAGIC limited to this `_extract_date` before the build. The builders join on
# MAGIC business keys only, so a second date in the same frame would match twice.

# COMMAND ----------

dbutils.widgets.text("extract_date", "2026-11-20")
extract_date = dbutils.widgets.get("extract_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repo root on `sys.path`
# MAGIC
# MAGIC Databricks runs this file with the working directory at `<repo>/notebooks`.
# MAGIC `lakeview` is a package in the repo root, one level up. The root is
# MAGIC inserted only when it is missing, so running the cell again does not
# MAGIC stack duplicate entries.

# COMMAND ----------

import os
import sys

# Working directory is <repo>/notebooks, so ".." is the importable repo root.
repo_root = os.path.abspath("..")
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read bronze for this date and build silver
# MAGIC
# MAGIC Every source in `SOURCES` is read from `lakeview.bronze`. A
# MAGIC date-partitioned table keeps only this `_extract_date` (`to_date` of
# MAGIC the widget). A reference table is not a daily extract, so it is read
# MAGIC in full.
# MAGIC
# MAGIC `build_silver` returns the silver tables, the quarantine frames, the
# MAGIC inputs those checks counted, and one rule-results frame.

# COMMAND ----------

import logging

from pyspark.sql import functions as F

from lakeview.config import CATALOG, SCHEMA_BRONZE, SCHEMA_DQ, SCHEMA_SILVER, SOURCES
from lakeview.silver_build import build_silver, conservation_report
from lakeview.writes import write_daily_partition

logger = logging.getLogger("notebooks.silver_build")
logger.setLevel(logging.INFO)
logger.info("Silver build starting for extract_date=%s", extract_date)

extract_day = F.to_date(F.lit(extract_date))
bronze = {}
for src in SOURCES:
    table = f"{CATALOG}.{SCHEMA_BRONZE}.{src.table}"
    frame = spark.table(table)
    if src.partitioned:
        frame = frame.where(F.col("_extract_date") == extract_day)
        logger.info("Read %s for _extract_date=%s", table, extract_date)
    else:
        logger.info("Read reference table %s", table)
    bronze[src.table] = frame

build = build_silver(bronze)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write silver
# MAGIC
# MAGIC A `ref_*` table is not a daily extract. Each run overwrites the whole
# MAGIC table, and `overwriteSchema` applies a changed reference file's schema.
# MAGIC
# MAGIC Every other silver table is created on the first run. Later runs
# MAGIC overwrite only the rows for this `_extract_date` (`replaceWhere`), so a
# MAGIC rerun replaces that day instead of appending a second copy.
# MAGIC `mergeSchema` adds a column the table does not have yet. Rows already
# MAGIC stored for other dates read that column as null. A change of column
# MAGIC type is still refused.

# COMMAND ----------

for name, frame in build.tables.items():
    table = f"{CATALOG}.{SCHEMA_SILVER}.{name}"
    if name.startswith("ref_"):
        logger.info("Overwriting reference table %s", table)
        (
            frame.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
    else:
        write_daily_partition(spark, frame, table, extract_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write quarantine
# MAGIC
# MAGIC Each rejecting step writes `lakeview.dq.quarantine_<silver_table>`.
# MAGIC The first run creates the table. Later runs replace this
# MAGIC `_extract_date` only, with `mergeSchema`, the same way a dated silver
# MAGIC table is replaced. A new column is added; a type change is refused.

# COMMAND ----------

for name, frame in build.quarantine.items():
    table = f"{CATALOG}.{SCHEMA_DQ}.quarantine_{name}"
    write_daily_partition(spark, frame, table, extract_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Append rule results
# MAGIC
# MAGIC One row per rule is appended to `lakeview.dq.rule_results`.
# MAGIC `extract_date` is this run's date and `checked_at` is the write time.
# MAGIC The column order matches `notebooks/00_setup.sql`.

# COMMAND ----------

rule_table = f"{CATALOG}.{SCHEMA_DQ}.rule_results"
# Same columns, in the same order, as notebooks/00_setup.sql.
rule_rows = build.rule_results.select(
    F.col("table_name"),
    F.col("rule_name"),
    F.col("severity"),
    F.col("failed_rows"),
    F.to_date(F.lit(extract_date)).alias("extract_date"),
    F.current_timestamp().alias("checked_at"),
)
(
    rule_rows.write.format("delta")
    .mode("append")
    .saveAsTable(rule_table)
)
logger.info("Appended rule results to %s", rule_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the written tables back
# MAGIC
# MAGIC Conservation compares the frames that were built: input rows equal
# MAGIC silver rows plus quarantined rows. The counts below are read from the
# MAGIC Delta tables for this `_extract_date`, and must match those frame
# MAGIC counts. Both are shown before any failure is raised.

# COMMAND ----------

report = conservation_report(build)
readback = []
for row in report:
    name = row["table_name"]
    silver_table = f"{CATALOG}.{SCHEMA_SILVER}.{name}"
    quarantine_table = f"{CATALOG}.{SCHEMA_DQ}.quarantine_{name}"
    silver_rows = (
        spark.table(silver_table)
        .where(F.col("_extract_date") == F.to_date(F.lit(extract_date)))
        .count()
    )
    quarantine_rows = (
        spark.table(quarantine_table)
        .where(F.col("_extract_date") == F.to_date(F.lit(extract_date)))
        .count()
    )
    readback.append(
        {
            "table_name": name,
            "clean_rows": row["clean_rows"],
            "silver_rows": silver_rows,
            "quarantined_rows": row["quarantined_rows"],
            "quarantine_rows": quarantine_rows,
            "balanced": row["balanced"],
        }
    )
    logger.info(
        "Read back %s: silver_rows=%s clean_rows=%s "
        "quarantine_rows=%s quarantined_rows=%s balanced=%s",
        name,
        silver_rows,
        row["clean_rows"],
        quarantine_rows,
        row["quarantined_rows"],
        row["balanced"],
    )

display(spark.createDataFrame(report))
display(spark.createDataFrame(readback))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail only after the tables are written
# MAGIC
# MAGIC Raise if any step is not balanced, or if a table's row count for this
# MAGIC date differs from the frame that was written. The silver, quarantine,
# MAGIC and rule-result writes above have already completed.

# COMMAND ----------

problems = []
for row in readback:
    name = row["table_name"]
    if not row["balanced"]:
        problems.append(f"{name} is not balanced")
    if row["silver_rows"] != row["clean_rows"]:
        problems.append(
            f"{name} silver rows {row['silver_rows']} "
            f"!= clean rows {row['clean_rows']}"
        )
    if row["quarantine_rows"] != row["quarantined_rows"]:
        problems.append(
            f"{name} quarantine rows {row['quarantine_rows']} "
            f"!= quarantined rows {row['quarantined_rows']}"
        )

if problems:
    message = "Silver conservation failed: " + "; ".join(problems)
    logger.error(message)
    raise RuntimeError(message)

logger.info("Silver conservation passed for %s tables", len(readback))
