# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Conform
# MAGIC
# MAGIC Read one extract date from `lakeview.silver`, conform suppliers, parts,
# MAGIC and inspection links, and write those tables back to `lakeview.silver`.
# MAGIC This notebook only reads and writes. The transforms live in `lakeview`.
# MAGIC
# MAGIC `build_conformed` takes plain frames, not the silver build object. The
# MAGIC plan starts at these tables (ADR-024).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract date
# MAGIC
# MAGIC Default `2026-11-20` is the extract the generator and the conformed
# MAGIC row counts use. Widgets return strings. Dated silver tables and the
# MAGIC SAP PO quarantine are limited to this `_extract_date` before the
# MAGIC build. Reference tables are not a daily extract, so they are read in
# MAGIC full. The builders join on business keys only, so a second date in
# MAGIC the same frame would match twice.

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
# MAGIC ## Read silver for this date and conform
# MAGIC
# MAGIC Dated tables are read from `lakeview.silver` and kept only for this
# MAGIC `_extract_date` (`to_date` of the widget). `ref_supplier_xref_overrides`
# MAGIC is read in full. `lakeview.dq.quarantine_sap_po_lines` is the rejected
# MAGIC SAP lines, filtered to the same date. The commodity crosswalk is a
# MAGIC file in the package; `build_conformed` loads it.

# COMMAND ----------

import logging

from pyspark.sql import functions as F

from lakeview.config import CATALOG, SCHEMA_DQ, SCHEMA_SILVER
from lakeview.conform_build import (
    DATED_SILVER_TABLES,
    REFERENCE_SILVER_TABLES,
    build_conformed,
)
from lakeview.writes import write_daily_partition

logger = logging.getLogger("notebooks.conform")
logger.setLevel(logging.INFO)
logger.info("Conform build starting for extract_date=%s", extract_date)

extract_day = F.to_date(F.lit(extract_date))
silver = {}
for name in DATED_SILVER_TABLES:
    table = f"{CATALOG}.{SCHEMA_SILVER}.{name}"
    silver[name] = spark.table(table).where(F.col("_extract_date") == extract_day)
    logger.info("Read %s for _extract_date=%s", table, extract_date)

for name in REFERENCE_SILVER_TABLES:
    table = f"{CATALOG}.{SCHEMA_SILVER}.{name}"
    silver[name] = spark.table(table)
    logger.info("Read reference table %s", table)

quarantine_table = f"{CATALOG}.{SCHEMA_DQ}.quarantine_sap_po_lines"
quarantine = spark.table(quarantine_table).where(
    F.col("_extract_date") == extract_day
)
logger.info("Read %s for _extract_date=%s", quarantine_table, extract_date)

build = build_conformed(spark, silver, quarantine)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the conformed tables
# MAGIC
# MAGIC `ref_commodity_crosswalk` is not a daily extract. Each run overwrites
# MAGIC the whole table, and `overwriteSchema` applies a changed crosswalk's
# MAGIC schema.
# MAGIC
# MAGIC `conformed_suppliers`, `conformed_parts`, and `inspection_links` are
# MAGIC created on the first run. Later runs overwrite only the rows for this
# MAGIC `_extract_date` (`replaceWhere`), so a rerun replaces that day instead
# MAGIC of appending a second copy. `mergeSchema` adds a column the table does
# MAGIC not have yet. Rows already stored for other dates read that column as
# MAGIC null. A change of column type is still refused.

# COMMAND ----------

outputs = {
    "conformed_suppliers": build.conformed_suppliers,
    "conformed_parts": build.conformed_parts,
    "inspection_links": build.inspection_links,
    "ref_commodity_crosswalk": build.ref_commodity_crosswalk,
}

for name, frame in outputs.items():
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
# MAGIC ## Summaries
# MAGIC
# MAGIC One row per `match_method`, and one row per `link_method`. These are
# MAGIC the counts a reviewer checks before the read-back. They are not
# MAGIC written to a table.

# COMMAND ----------

display(build.supplier_summary)
display(build.inspection_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the written tables back
# MAGIC
# MAGIC The crosswalk has no `_extract_date`, so its count is the whole table.
# MAGIC The other three counts are the rows for this `_extract_date`. Each is
# MAGIC compared to the frame that was written. Both are shown before any
# MAGIC failure is raised.

# COMMAND ----------

readback = []
for name, frame in outputs.items():
    table = f"{CATALOG}.{SCHEMA_SILVER}.{name}"
    written = spark.table(table)
    if not name.startswith("ref_"):
        written = written.where(F.col("_extract_date") == extract_day)
    frame_rows = frame.count()
    written_rows = written.count()
    readback.append(
        {
            "table_name": name,
            "frame_rows": frame_rows,
            "written_rows": written_rows,
        }
    )
    logger.info(
        "Read back %s: written_rows=%s frame_rows=%s",
        name,
        written_rows,
        frame_rows,
    )

display(spark.createDataFrame(readback))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail only after the tables are written
# MAGIC
# MAGIC Raise if a written count differs from the frame that was written. The
# MAGIC table writes and the summary display above have already completed.

# COMMAND ----------

problems = []
for row in readback:
    name = row["table_name"]
    if row["written_rows"] != row["frame_rows"]:
        problems.append(
            f"{name} written rows {row['written_rows']} "
            f"!= frame rows {row['frame_rows']}"
        )

if problems:
    message = "Conformed read-back failed: " + "; ".join(problems)
    logger.error(message)
    raise RuntimeError(message)

logger.info("Conformed read-back passed for %s tables", len(readback))
