"""Daily partitioned Delta writes.

The Databricks run after PR #8 failed in ``04_conform`` with
``DELTA_METADATA_MISMATCH``. ``conformed_suppliers`` had gained a
``display_name`` column, and ``overwrite`` plus ``replaceWhere`` refuses
a frame whose columns differ from the table. The same write was copied
in the bronze, silver and conform notebooks, so any added column failed
the same way.

``mergeSchema`` on that daily overwrite adds the new column. Reference
tables are not written here; they keep a full overwrite with
``overwriteSchema``.
"""

from __future__ import annotations

import logging
import re
from datetime import date

from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# Pasted into ``_extract_date = '<date>'``. Python 3.11's
# ``date.fromisoformat`` also accepts ``YYYYMMDD``, so the dashed shape
# is checked on its own. ASCII digits only: ``\d`` would otherwise match
# other Unicode digits, which are not safe to interpolate.
_EXTRACT_DATE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)


def write_daily_partition(
    spark: SparkSession,
    frame: DataFrame,
    table: str,
    extract_date: str,
) -> None:
    """Create a daily Delta table, or replace one ``_extract_date``.

    The Databricks run after PR #8 failed in ``04_conform`` with
    ``DELTA_METADATA_MISMATCH``: ``conformed_suppliers`` gained
    ``display_name``, and the daily write (``overwrite`` plus
    ``replaceWhere`` on ``_extract_date``) does not allow a schema
    change. This is that write, with ``mergeSchema`` turned on.

    ``mergeSchema`` adds columns the table does not have yet. Partitions
    already stored read the new column as NULL. A type change is still
    refused; that needs its own migration. Reference tables are not
    written here. They stay a full overwrite with ``overwriteSchema``,
    because they are not partitioned by date and each load replaces
    every row.

    ``extract_date`` is interpolated into the ``replaceWhere`` predicate.
    It must be a real ``YYYY-MM-DD`` date. Anything else raises
    ``ValueError`` before the catalog is read or a write starts.
    """
    _require_extract_date(extract_date)
    if not spark.catalog.tableExists(table):
        logger.info("Creating %s", table)
        frame.write.format("delta").saveAsTable(table)
        return
    logger.info("Replacing _extract_date=%s in %s", extract_date, table)
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_extract_date = '{extract_date}'")
        .option("mergeSchema", "true")
        .saveAsTable(table)
    )


def _require_extract_date(extract_date: str) -> None:
    """Reject a value that would be pasted into ``replaceWhere``.

    The predicate is ``_extract_date = '<date>'``. A quote or an extra
    clause in that string would widen the overwrite past one day.
    """
    if (
        not isinstance(extract_date, str)
        or _EXTRACT_DATE.fullmatch(extract_date) is None
    ):
        raise ValueError(
            f"extract_date must be YYYY-MM-DD, got {extract_date!r}"
        )
    try:
        date.fromisoformat(extract_date)
    except ValueError as exc:
        raise ValueError(
            f"extract_date must be YYYY-MM-DD, got {extract_date!r}"
        ) from exc
