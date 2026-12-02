"""Run gold models: one SELECT file, one table.

Spark does not allow named parameters inside ``CREATE TABLE ... AS``.
The model file stays a SELECT. This module binds the parameters, runs
the query, and writes the table (ADR-027).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import SparkSession

from lakeview.config import SCHEMA_GOLD

logger = logging.getLogger(__name__)

# Facts read the dimensions, and later facts read fact_po_line.
# This is that dependency order. The DQ summaries read dq, not gold,
# so they are last: the star schema is already written if an audit
# table is missing.
GOLD_MODELS: tuple[str, ...] = (
    "dim_date",
    "dim_plant",
    "dim_supplier",
    "dim_part",
    "fact_po_line",
    "fact_receipt",
    "fact_inspection",
    "dq_rule_summary",
    "dq_load_summary",
)

# lakeview/gold.py sits one level under the repo root. Tests and
# Databricks do not share a working directory, so the SQL path is
# resolved from this file.
_REPO_ROOT = Path(__file__).resolve().parents[1]


def _model_path(name: str) -> Path:
    """``sql/gold/<name>.sql``, from the repo root."""
    return _REPO_ROOT / "sql" / "gold" / f"{name}.sql"


def model_sql(name: str) -> str:
    """Read one model's SELECT.

    The file is the model. There is no CREATE in it, so the same text
    runs under ``USE CATALOG`` on Databricks and in the local test
    catalog (ADR-027).
    """
    return _model_path(name).read_text(encoding="utf-8")


def run_gold_models(
    spark: SparkSession,
    extract_date: str,
    *,
    table_format: str = "delta",
    models: Sequence[str] = GOLD_MODELS,
    stop_at_missing: bool = False,
) -> dict[str, int]:
    """Run each model and overwrite its ``gold`` table.

    ``extract_date`` is bound to both ``:extract_date`` and
    ``:as_of_date``. Past-due logic uses the as-of parameter, and a
    load's as-of date is the extract it is building. A parameter the
    SELECT does not use is ignored.

    Each write is ``overwrite`` with ``overwriteSchema``, so a second
    run replaces the table instead of appending a second copy. The row
    count is read back from the table that was written.

    ``stop_at_missing`` is for the test suite, which is written before
    the SQL files. The first model that has no file ends the run, and
    the models already written stay in the result. The notebook leaves
    this off, so a missing file is an error.
    """
    counts: dict[str, int] = {}
    parameters = {"extract_date": extract_date, "as_of_date": extract_date}
    for name in models:
        path = _model_path(name)
        if not path.is_file():
            if stop_at_missing:
                logger.info(
                    "Stopping before %s; sql/gold/%s.sql is not written yet",
                    name,
                    name,
                )
                return counts
            raise FileNotFoundError(f"sql/gold/{name}.sql does not exist")
        frame = spark.sql(model_sql(name), args=parameters)
        table = f"{SCHEMA_GOLD}.{name}"
        (
            frame.write.format(table_format)
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
        written = spark.table(table).count()
        logger.info("Wrote %s (%s rows)", table, written)
        counts[name] = written
    return counts
