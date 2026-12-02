"""Report SQL checked against the planted degraders and the known answers.

The lakehouse fixture is the local gold star for seed 42, as of
2026-11-20. Truth is read only from this test. The pipeline never
reads ``_truth/``.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakeview.queries import run_query, strip_local_catalog

# The extract the lakehouse fixture loaded. Past-due and the trend both
# use this day as as-of.
_AS_OF = "2026-11-20"

# ADR-033 headline, and the completed-only number it replaced.
_ON_TIME = 2359
_COMPLETED = 3379
_KNOWN = 3554

# Paginated past-due report: one row per open line already past due.
_PAST_DUE_ROWS = 175
_PAST_DUE_VALUE = 2503555

_TREND_COLUMNS = [
    "supplier_key",
    "supplier_display_name",
    "sap_lifnr",
    "oracle_vendor_id",
    "lines_prior",
    "lines_recent",
    "otd_prior",
    "otd_recent",
    "change_pts",
    "z",
    "delivery_trend",
]

# Tables the report queries join. The fixture stops when a model file
# is missing, so a gap here is a build that did not finish.
_REPORT_MODELS = (
    "dim_date",
    "dim_plant",
    "dim_supplier",
    "dim_part",
    "fact_po_line",
    "dq_load_summary",
)


def _require_gold(lakehouse: dict[str, int]) -> None:
    """The report reads these gold tables. A missing one fails the build."""
    missing = [name for name in _REPORT_MODELS if name not in lakehouse]
    assert missing == []


def _supplier_keys(
    sap_lifnr: str | None,
    oracle_vendor_id: object,
) -> set[tuple[str, str]]:
    """Ids that can match a truth row, and no empty ones.

    A supplier may live in one ERP, so either id is enough. ``sap_lifnr``
    stays a string: casting it to a number would drop the leading zeros.
    """
    keys: set[tuple[str, str]] = set()
    if sap_lifnr:
        keys.add(("sap", sap_lifnr))
    if oracle_vendor_id not in (None, ""):
        keys.add(("oracle", str(oracle_vendor_id)))
    return keys


def _degrading_suppliers(landing: Path) -> list[dict[str, str]]:
    """Rows with ``degrades`` true in the seed-42 suppliers truth.

    The lakehouse fixture regenerates that file next to its landing
    folder. It is the same content as ``data/_truth/suppliers.csv``.
    """
    path = landing.parent / "_truth" / "suppliers.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return [row for row in rows if row["degrades"] == "True"]


def _match_count(
    keys: set[tuple[str, str]],
    others: list[set[tuple[str, str]]],
) -> int:
    """How many other suppliers share a SAP or Oracle id."""
    return sum(1 for other in others if keys & other)


def test_local_run_strips_a_leading_catalog_prefix() -> None:
    """A Databricks three-part name becomes the local two-part name.

    Report files say ``lakeview.gold.fact_po_line``. Local Spark has a
    ``gold`` database and no catalog. Analysis files already use
    two-part names, so the same strip leaves them as written.
    """
    three_part = "SELECT 1 FROM lakeview.gold.fact_po_line"
    assert strip_local_catalog(three_part) == "SELECT 1 FROM gold.fact_po_line"
    two_part = "SELECT 1 FROM gold.fact_po_line"
    assert strip_local_catalog(two_part) == two_part


@pytest.mark.slow
def test_declining_suppliers_are_the_planted_degraders(
    spark: SparkSession,
    landing: Path,
    lakehouse: dict[str, int],
) -> None:
    """Declining is exactly the three suppliers truth marks as degrading.

    Match is on ``sap_lifnr`` or ``oracle_vendor_id``, so a supplier
    that exists in only one ERP still lines up. Nobody is Improving:
    the planted drop is the only move past the 3-sigma line.
    """
    _require_gold(lakehouse)
    trend = run_query(
        spark,
        "analysis",
        "supplier_delivery_trend",
        {"as_of_date": _AS_OF},
    )
    assert trend.columns == _TREND_COLUMNS

    rows = trend.collect()
    declining = [row for row in rows if row.delivery_trend == "Declining"]
    improving = [row for row in rows if row.delivery_trend == "Improving"]
    assert improving == []
    assert len(declining) == 3

    degraders = _degrading_suppliers(landing)
    assert len(degraders) == 3

    declining_keys = [
        _supplier_keys(row.sap_lifnr, row.oracle_vendor_id) for row in declining
    ]
    degrader_keys = [
        _supplier_keys(row["sap_lifnr"], row["oracle_vendor_id"]) for row in degraders
    ]
    unmatched_declining = [
        row.supplier_display_name
        for row, keys in zip(declining, declining_keys, strict=True)
        if _match_count(keys, degrader_keys) != 1
    ]
    unmatched_truth = [
        row["legal_name"]
        for row, keys in zip(degraders, degrader_keys, strict=True)
        if _match_count(keys, declining_keys) != 1
    ]
    assert unmatched_declining == []
    assert unmatched_truth == []


@pytest.mark.slow
def test_headline_otd_counts_past_due_open_lines_as_late(
    spark: SparkSession,
    lakehouse: dict[str, int],
) -> None:
    """Known lines are completed lines plus open lines already past due.

    On-time stays 2,359. Dividing by the 3,554 known lines is 66.4%.
    Dividing by the 3,379 completed lines is the old 69.8% (ADR-033).
    An open line that is not yet due is in neither denominator.
    """
    _require_gold(lakehouse)
    row = spark.sql(
        """
        SELECT
            COUNT_IF(is_on_time) AS on_time,
            COUNT(is_on_time) AS completed,
            COUNT(is_on_time) + COUNT_IF(is_past_due) AS known
        FROM gold.fact_po_line
        """
    ).collect()[0]
    assert row.on_time == _ON_TIME
    assert row.known == _KNOWN
    assert row.completed == _COMPLETED
    assert round(100 * row.on_time / row.known, 1) == 66.4
    assert round(100 * row.on_time / row.completed, 1) == 69.8


@pytest.mark.slow
def test_past_due_report_rows_and_value(
    spark: SparkSession,
    lakehouse: dict[str, int],
) -> None:
    """The paginated dataset is the 175 past-due lines, worth $2,503,555.

    The file is written with ``lakeview.`` names. The local run strips
    that prefix, then the row count and the rounded extended amount are
    the known answers for the report.
    """
    _require_gold(lakehouse)
    past_due = run_query(spark, "reports", "past_due_by_supplier")
    summary = past_due.agg(
        F.count("*").alias("rows"),
        F.round(F.sum("extended_amount_usd"), 0).cast("long").alias("value"),
    ).collect()[0]
    assert summary.rows == _PAST_DUE_ROWS
    assert summary.value == _PAST_DUE_VALUE
