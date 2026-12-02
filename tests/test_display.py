"""Tests for supplier display names.

The examples are the Phase 7 rule. The known answer reads the generator's
``_truth/suppliers.csv`` (the file ``python -m generator`` writes to
``data/_truth/``). The pipeline never reads that folder.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from lakeview.display import supplier_display_name, supplier_display_name_column

# Spec examples, then the two branches those examples do not hit:
# a 35-character fragment that matches two legal forms, and a fragment
# shorter than 35 characters, which is not a SAP cut.
_EXAMPLES: tuple[tuple[str | None, str | None], ...] = (
    (
        "BLUEWATER SENSOR TECHNOLOGIES INCOR",
        "Bluewater Sensor Technologies Incorporated",
    ),
    (
        "PINNACLE ELASTOMER MANUFACTURING LL",
        "Pinnacle Elastomer Manufacturing LLC",
    ),
    (
        "LIBERTY ELECTRONICS MANUFACTURING G",
        "Liberty Electronics Manufacturing GmbH",
    ),
    ("TITAN VALVE GROUP CO", "Titan Valve Group Co."),
    (
        "LAKELAND WIRE & CABLE SUPPLY LLC",
        "Lakeland Wire & Cable Supply LLC",
    ),
    (
        "Cascade Fastener Industries Corp.",
        "Cascade Fastener Industries Corp.",
    ),
    (None, None),
    (
        "ACME WIDGETS SUPPLY GROUP EXTRA COR",
        "Acme Widgets Supply Group Extra Cor\u2026",
    ),
    ("FOO INCOR", "Foo Incor"),
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    _EXAMPLES,
    ids=[
        "truncated_incorporated",
        "truncated_llc",
        "truncated_gmbh",
        "whole_co",
        "ampersand_and_llc",
        "oracle_mixed_case",
        "null",
        "ambiguous_fragment",
        "short_fragment_not_completed",
    ],
)
def test_supplier_display_name(raw: str | None, expected: str | None) -> None:
    """Upper-case SAP names are repaired. Mixed-case Oracle names are not.

    A cut last word is completed only at 35 characters, and only when one
    legal form starts with it. ``COR`` starts both Corp. and Corporation,
    so the fragment stays and an ellipsis marks the cut. ``INCOR`` on a
    short name was not cut, so it is title-cased and not expanded.
    """
    assert supplier_display_name(raw) == expected


def test_column_wrapper_matches_the_pure_function(spark: SparkSession) -> None:
    """The Spark column is the pure function, including null.

    The wrapper is a Python UDF. This check is the same examples, so a
    worker that dropped a null or a legal form fails here.
    """
    schema = StructType(
        [
            StructField("row_id", IntegerType(), nullable=False),
            StructField("name", StringType(), nullable=True),
        ]
    )
    frame = spark.createDataFrame(
        [(index, raw) for index, (raw, _expected) in enumerate(_EXAMPLES)],
        schema,
    )
    rows = (
        frame.select(
            supplier_display_name_column("name").alias("display_name"),
            "row_id",
        )
        .orderBy("row_id")
        .collect()
    )
    assert [row.display_name for row in rows] == [
        expected for _raw, expected in _EXAMPLES
    ]


def test_sap_names_match_legal_name_for_39_of_44(landing: Path) -> None:
    """Of the suppliers with a SAP name, 39 of 44 display as the legal name.

    Both numbers are the check. 39 alone would still pass if the five
    names that cannot be recovered were dropped. The other five lose a
    suffix, a comma, or a shorter legal form that SAP stored in full.
    """
    path = landing.parent / "_truth" / "suppliers.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    sap_rows = [row for row in rows if row["sap_name"]]
    matches = sum(
        supplier_display_name(row["sap_name"]) == row["legal_name"]
        for row in sap_rows
    )
    assert len(sap_rows) == 44
    assert matches == 39
