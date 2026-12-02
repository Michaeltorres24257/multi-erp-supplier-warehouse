# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Gold build
# MAGIC
# MAGIC Read one extract date and build the gold star schema from the SELECT
# MAGIC files in `sql/gold`. This notebook sets the catalog and writes the
# MAGIC tables. The SQL stays free of `CREATE` (ADR-027).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract date
# MAGIC
# MAGIC Default `2026-11-20` is the extract the generator and the gold row
# MAGIC counts use. Widgets return strings. The runner binds this value to
# MAGIC both `:extract_date` and `:as_of_date`.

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
# MAGIC ## Select the catalog and run the models
# MAGIC
# MAGIC Model SQL uses two-part names (`silver.<table>`, `gold.<model>`).
# MAGIC `USE CATALOG lakeview` is what makes those names resolve here. Local
# MAGIC tests have no Unity Catalog; they create `silver` and `gold` in the
# MAGIC session catalog instead. The same SELECT runs in both.
# MAGIC
# MAGIC `stop_at_missing` stays off. A model file that does not exist yet
# MAGIC raises from the runner.

# COMMAND ----------

import logging

from lakeview.config import CATALOG
from lakeview.gold import GOLD_MODELS, run_gold_models

logger = logging.getLogger("notebooks.gold")
logger.setLevel(logging.INFO)
logger.info("Gold build starting for extract_date=%s", extract_date)

spark.sql(f"USE CATALOG {CATALOG}")
counts = run_gold_models(spark, extract_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Counts
# MAGIC
# MAGIC One row per model that was written, in dependency order. These are
# MAGIC the counts a reviewer checks. They are not written to a table.

# COMMAND ----------

written = [
    {"model": name, "rows": counts[name]}
    for name in GOLD_MODELS
    if name in counts
]
display(spark.createDataFrame(written))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fail if an expected model is missing
# MAGIC
# MAGIC The display above has already run. Raise when the result does not
# MAGIC contain every model in `GOLD_MODELS`. A missing SQL file already
# MAGIC raised from the runner; this check is the written list against that
# MAGIC result.

# COMMAND ----------

missing = [name for name in GOLD_MODELS if name not in counts]
if missing:
    message = "Expected gold models were not built: " + ", ".join(missing)
    logger.error(message)
    raise RuntimeError(message)

logger.info("Gold build finished for %s models", len(counts))
