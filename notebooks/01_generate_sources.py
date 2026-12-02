# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Generate source files
# MAGIC
# MAGIC Writes the synthetic SAP, Oracle, QMS, and reference extracts into the
# MAGIC Unity Catalog Volume (ADR-014). This notebook only sets the seed and the
# MAGIC output path. The generator itself is unchanged.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Seed
# MAGIC
# MAGIC `42` is the seed the local tests and the bronze row counts are built from.
# MAGIC Databricks widgets are strings, so the value is converted to `int` before
# MAGIC it is passed to the generator.

# COMMAND ----------

dbutils.widgets.text("seed", "42")
seed = dbutils.widgets.get("seed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repo root on `sys.path`
# MAGIC
# MAGIC Databricks runs this file with the working directory at `<repo>/notebooks`.
# MAGIC `lakeview` and `generator` are packages in the repo root, one level up.
# MAGIC The root is inserted only when it is missing, so running the cell again
# MAGIC does not stack duplicate entries.

# COMMAND ----------

import os
import sys

# Working directory is <repo>/notebooks, so ".." is the importable repo root.
repo_root = os.path.abspath("..")
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate into the Volume
# MAGIC
# MAGIC `generate` writes `<out>/landing/...`. On Databricks `<out>` is
# MAGIC `VOLUME_ROOT` (`/Volumes/lakeview/landing/files`). When that directory
# MAGIC already exists the generator replaces it, so a second run with the same
# MAGIC seed rewrites the same files.
# MAGIC
# MAGIC The generator also writes `_truth/` next to `landing/`. The pipeline never
# MAGIC reads that folder; only tests do.

# COMMAND ----------

import logging
from dataclasses import replace
from pathlib import Path

from generator.__main__ import generate
from generator.config import GeneratorConfig
from lakeview.config import VOLUME_ROOT

logger = logging.getLogger("notebooks.generate_sources")
logger.setLevel(logging.INFO)

logger.info("Generating sources with seed=%s into %s", seed, VOLUME_ROOT)
manifest = generate(
    replace(GeneratorConfig(), seed=int(seed)),
    Path(VOLUME_ROOT),
)
logger.info("Generator finished; summary=%s", manifest["summary"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary and files written
# MAGIC
# MAGIC The summary is the generator's own counts. The file list is the landing
# MAGIC tree under `VOLUME_ROOT/landing`, which bronze reads. `_manifest.json`
# MAGIC sits beside that folder and is not part of this list.

# COMMAND ----------

summary_rows = [
    {"metric": key, "value": str(value)}
    for key, value in manifest["summary"].items()
]
display(spark.createDataFrame(summary_rows))

landing_root = Path(VOLUME_ROOT) / "landing"
written = sorted(
    path.relative_to(landing_root).as_posix()
    for path in landing_root.rglob("*")
    if path.is_file()
)
logger.info("Wrote %s files under %s", len(written), landing_root)
display(spark.createDataFrame([(name,) for name in written], ["relative_path"]))
