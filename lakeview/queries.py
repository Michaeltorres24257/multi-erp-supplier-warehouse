"""Run a SELECT from ``sql/analysis`` or ``sql/reports``.

Gold models are written by :mod:`lakeview.gold`. These files are
read-only: a trend definition, or a dataset a report binds to. They stay
SELECT statements so the same text runs in a test and in Databricks
(ADR-027).

Report files are written with the Unity Catalog prefix
(``lakeview.gold.fact_po_line``). The local session has no catalog;
``gold`` is a database. A local run strips that prefix. Analysis files
already use two-part names, so the strip leaves them unchanged.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from pyspark.sql import DataFrame, SparkSession

from lakeview.config import CATALOG

logger = logging.getLogger(__name__)

# This file sits one level under the repo root, same as lakeview/gold.py.
# Tests and Databricks do not share a working directory, so the SQL path
# is resolved from this file.
_REPO_ROOT = Path(__file__).resolve().parents[1]

QueryFolder = Literal["analysis", "reports"]
_FOLDERS: frozenset[str] = frozenset({"analysis", "reports"})


def query_sql(folder: QueryFolder, name: str) -> str:
    """Read ``sql/<folder>/<name>.sql``.

    ``name`` is the file stem. A path would be able to read a file
    outside the two folders this loader is for.
    """
    if folder not in _FOLDERS:
        raise ValueError(f"folder must be analysis or reports, got {folder!r}")
    if not name.isidentifier():
        raise ValueError(f"SQL name must be a file stem, got {name!r}")
    path = _REPO_ROOT / "sql" / folder / f"{name}.sql"
    return path.read_text(encoding="utf-8")


def strip_local_catalog(sql: str) -> str:
    """Turn ``lakeview.gold.table`` into ``gold.table``.

    The prefix is the catalog configured for Databricks. Removing it
    leaves the schema and table, which is the name the local session
    can resolve. A query that already uses two-part names has nothing
    to remove.
    """
    return sql.replace(f"{CATALOG}.", "")


def run_query(
    spark: SparkSession,
    folder: QueryFolder,
    name: str,
    parameters: Mapping[str, str] | None = None,
    *,
    local: bool = True,
) -> DataFrame:
    """Run one SELECT and return its rows.

    ``parameters`` binds markers such as ``:as_of_date``. A parameter
    the SELECT does not use is ignored, same as the gold runner.
    ``local`` strips the catalog prefix. On Databricks, leave it in
    place: the three-part name resolves in Unity Catalog.
    """
    sql_text = query_sql(folder, name)
    if local:
        sql_text = strip_local_catalog(sql_text)
    logger.info("Running sql/%s/%s.sql", folder, name)
    if parameters:
        return spark.sql(sql_text, args=dict(parameters))
    return spark.sql(sql_text)
