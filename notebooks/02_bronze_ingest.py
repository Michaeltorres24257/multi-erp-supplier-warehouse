# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Bronze ingest
# MAGIC
# MAGIC Load one extract date into `lakeview.bronze` and reconcile each table
# MAGIC against an independent line count (ADR-015). This notebook only reads
# MAGIC and writes. It does not cast, filter, or dedup source data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract date
# MAGIC
# MAGIC Default `2026-11-20` is the extract the generator and the bronze row
# MAGIC counts use. Widgets return strings. Partitioned sources use this value
# MAGIC in the landing path and in `replaceWhere`.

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
# MAGIC ## Load each source and reconcile
# MAGIC
# MAGIC `read_source` chooses the CSV or JSON reader. The frame is written unchanged.
# MAGIC
# MAGIC A date-partitioned table is created on the first run. Later runs overwrite
# MAGIC only the rows for this `_extract_date` (`replaceWhere`), so a rerun replaces
# MAGIC that day instead of appending a second copy. `mergeSchema` adds a column
# MAGIC the table does not have yet. Rows already stored for other dates read that
# MAGIC column as null. A change of column type is still refused.
# MAGIC
# MAGIC A reference table is not a daily extract. Each run overwrites the whole
# MAGIC table, and `overwriteSchema` applies a changed reference file's schema.
# MAGIC
# MAGIC `loaded_rows` is read back from the table after the write: rows for this
# MAGIC date, or every row for a reference table. `file_rows` is a Python line
# MAGIC count of the landing file, separate from Spark.

# COMMAND ----------

import logging

from pyspark.sql import functions as F

from lakeview.bronze import (
    count_file_records,
    read_control_count,
    read_source,
    reconcile,
    require_extract,
)
from lakeview.config import (
    CATALOG,
    LANDING_DIR,
    SCHEMA_BRONZE,
    SCHEMA_DQ,
    SOURCES,
    source_path,
)
from lakeview.writes import write_daily_partition

logger = logging.getLogger("notebooks.bronze_ingest")
logger.setLevel(logging.INFO)
logger.info("Bronze ingest starting for extract_date=%s", extract_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Confirm the extract arrived
# MAGIC
# MAGIC A date with no landing files used to fail inside the source loop on
# MAGIC Spark's `PATH_NOT_FOUND`. This check runs first, before any read or
# MAGIC write, so a missing day leaves every table untouched. `_control.json`
# MAGIC is the sender's signal that the extract is complete (ADR-016). One
# MAGIC missing folder fails the notebook with a single sentence.

# COMMAND ----------

require_extract(LANDING_DIR, extract_date)

# COMMAND ----------

results = []
for src in SOURCES:
    df = read_source(spark, LANDING_DIR, src, extract_date)
    table = f"{CATALOG}.{SCHEMA_BRONZE}.{src.table}"

    if src.partitioned:
        write_daily_partition(spark, df, table, extract_date)
        loaded_rows = (
            spark.table(table)
            .where(F.col("_extract_date") == F.to_date(F.lit(extract_date)))
            .count()
        )
    else:
        logger.info("Overwriting reference table %s", table)
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
        loaded_rows = spark.table(table).count()

    file_rows = count_file_records(
        source_path(LANDING_DIR, src, extract_date),
        has_header=(src.fmt == "csv"),
    )
    # Sender total from _control.json. None for reference files, which have
    # no control file. A missing control file raises and stops the load.
    expected_rows = read_control_count(LANDING_DIR, src, extract_date)
    # Reference files have no extract folder. reconcile records null for them.
    audit_date = extract_date if src.partitioned else None
    result = reconcile(table, audit_date, expected_rows, file_rows, loaded_rows)
    results.append(result)
    logger.info(
        "Reconciled %s: file_rows=%s loaded_rows=%s status=%s",
        table,
        file_rows,
        loaded_rows,
        result["status"],
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Append every audit row
# MAGIC
# MAGIC Every result is appended to `lakeview.dq.load_audit` before a failure
# MAGIC is raised, so a bad run still records which table disagreed.
# MAGIC
# MAGIC The table stores a DATE, BIGINTs, and a TIMESTAMP. `reconcile` returns the
# MAGIC date as text and `checked_at` as a timezone-aware UTC datetime. Those two
# MAGIC values are converted here so `createDataFrame` can apply the table schema.
# MAGIC Spark TIMESTAMP has no time zone, so the UTC clock time is stored.
# MAGIC Source columns are not converted.

# COMMAND ----------

from datetime import date, timezone

from pyspark.sql.types import (
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Same columns, in the same order, as notebooks/00_setup.sql.
audit_schema = StructType(
    [
        StructField("table_name", StringType(), True),
        StructField("extract_date", DateType(), True),
        StructField("file_rows", LongType(), True),
        StructField("loaded_rows", LongType(), True),
        StructField("status", StringType(), True),
        StructField("checked_at", TimestampType(), True),
        StructField("expected_rows", LongType(), True),
    ]
)

audit_rows = []
for row in results:
    raw_date = row["extract_date"]
    if raw_date is None:
        parsed_date = None
    else:
        parsed_date = date.fromisoformat(raw_date)
    checked_at = row["checked_at"]
    if checked_at.tzinfo is not None:
        checked_at = checked_at.astimezone(timezone.utc).replace(tzinfo=None)
    audit_rows.append(
        {
            "table_name": row["table_name"],
            "extract_date": parsed_date,
            "file_rows": row["file_rows"],
            "loaded_rows": row["loaded_rows"],
            "status": row["status"],
            "checked_at": checked_at,
            "expected_rows": row["expected_rows"],
        }
    )

audit_table = f"{CATALOG}.{SCHEMA_DQ}.load_audit"
audit_df = spark.createDataFrame(audit_rows, schema=audit_schema)
(
    audit_df.write.format("delta")
    .mode("append")
    .saveAsTable(audit_table)
)
logger.info("Appended %s rows to %s", len(audit_rows), audit_table)
display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail only after the audit is stored
# MAGIC
# MAGIC If any control total, file count or loaded count disagree, raise. The audit rows from
# MAGIC the previous cell are already written.

# COMMAND ----------

failed = [row["table_name"] for row in results if row["status"] == "FAILED"]
if failed:
    message = "Bronze reconciliation failed for: " + ", ".join(failed)
    logger.error(message)
    raise RuntimeError(message)

logger.info("Bronze reconciliation passed for %s tables", len(results))
