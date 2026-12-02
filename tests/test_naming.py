"""Tests for the bronze column-name sanitizer.

The expected names are the Phase 2 spec table (section 4.3). A collision
must raise: two headers that sanitize to one name would otherwise hide a
column.
"""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from lakeview.naming import sanitize_column_name, sanitize_columns

# Spec table, in the same order as the spec.
_SPEC_NAMES = [
    ("Qty Inspected ", "qty_inspected"),
    ("Part #", "part_num"),
    ("Inspection ID", "inspection_id"),
    ("MATNR", "matnr"),
    ("PO_HEADER_ID", "po_header_id"),
]


@pytest.mark.parametrize(("raw", "expected"), _SPEC_NAMES)
def test_sanitize_column_name_matches_spec(raw: str, expected: str) -> None:
    """Each header in the spec table becomes that row's snake_case name."""
    assert sanitize_column_name(raw) == expected


def test_sanitize_columns_renames_every_spec_header(spark: SparkSession) -> None:
    """A frame whose headers are the spec table comes back with those names.

    ``.columns`` is the schema after the rename. It does not run a job, so
    this check stays on the driver.
    """
    raw_names = [raw for raw, _expected in _SPEC_NAMES]
    expected_names = [expected for _raw, expected in _SPEC_NAMES]
    df = spark.createDataFrame([("10", "PN-1", "QI-1", "MAT", "100")], raw_names)

    assert sanitize_columns(df).columns == expected_names


def test_sanitize_columns_raises_when_names_collide(spark: SparkSession) -> None:
    """``Part #`` and ``part_num`` are the same name after sanitizing.

    The frame is unchanged because the error is raised before the rename.
    """
    df = spark.createDataFrame([("A", "B")], ["Part #", "part_num"])

    with pytest.raises(ValueError, match="part_num"):
        sanitize_columns(df)

    assert df.columns == ["Part #", "part_num"]
