"""Tests for conformed suppliers.

Seed 42 is the materialized silver tables. Those frames are the input.
Counts and the truth pairs are Phase 4 spec section 4.2. The two
hand-built frames are the ambiguity case and the steward-override case.
Truth is read only from this test.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

from lakeview.conform_suppliers import build_conformed_suppliers, supplier_match_summary

_EXTRACT = date(2026, 11, 20)

_COLUMNS = [
    "supplier_id",
    "sap_lifnr",
    "oracle_vendor_id",
    "supplier_name",
    "display_name",
    "sap_name",
    "oracle_name",
    "country",
    "city",
    "match_method",
    "_extract_date",
]

_METHOD_COUNTS = {
    "NAME_EXACT": 16,
    "NAME_TRUNCATED": 3,
    "STEWARD_OVERRIDE": 3,
    "SAP_ONLY": 22,
    "ORACLE_ONLY": 16,
}

_SAP_SCHEMA = StructType(
    [
        StructField("lifnr", StringType()),
        StructField("supplier_name", StringType()),
        StructField("country", StringType()),
        StructField("city", StringType()),
        StructField("_extract_date", DateType()),
    ]
)

_ORACLE_SCHEMA = StructType(
    [
        StructField("vendor_id", LongType()),
        StructField("supplier_name", StringType()),
        StructField("country", StringType()),
        StructField("city", StringType()),
        StructField("_extract_date", DateType()),
    ]
)

_OVERRIDE_SCHEMA = StructType(
    [
        StructField("oracle_vendor_id", LongType()),
        StructField("sap_lifnr", StringType()),
    ]
)


def _silver(
    silver_tables: dict[str, DataFrame],
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Silver suppliers and steward overrides for the landing extract.

    These are the session copies of the silver tables. Building them
    again from bronze would rerun the same functions.
    """
    return (
        silver_tables["sap_suppliers"],
        silver_tables["oracle_suppliers"],
        silver_tables["ref_supplier_xref_overrides"],
    )


def _empty_overrides(spark: SparkSession) -> DataFrame:
    """No steward rows. The name rules are the only thing that can match."""
    return spark.createDataFrame([], schema=_OVERRIDE_SCHEMA)


def _method_counts(conformed: DataFrame) -> dict[str, int]:
    """``match_method`` to the summary count."""
    return {
        row.match_method: row.suppliers
        for row in supplier_match_summary(conformed).collect()
    }


@pytest.mark.slow
def test_seed_has_60_suppliers_and_the_method_counts(
    silver_tables: dict[str, DataFrame],
) -> None:
    """44 SAP plus 38 Oracle, minus the 22 shared companies, is 60.

    Each shared company is one row, so the id is unique. The five method
    counts are the section 4.2 result for seed 42. ``sap_lifnr`` stays 10
    characters: a numeric cast would shorten it. Name-rule rows show the
    Oracle spelling. Override and SAP-only rows show the SAP spelling.
    """
    sap, oracle, overrides = _silver(silver_tables)
    conformed = build_conformed_suppliers(sap, oracle, overrides)

    assert conformed.columns == _COLUMNS
    assert conformed.count() == 60
    assert conformed.select("supplier_id").distinct().count() == 60
    assert _method_counts(conformed) == _METHOD_COUNTS

    lifnr_widths = [
        row.n
        for row in conformed.filter(F.col("sap_lifnr").isNotNull())
        .select(F.length("sap_lifnr").alias("n"))
        .distinct()
        .collect()
    ]
    assert lifnr_widths == [10]
    assert dict(conformed.dtypes)["sap_lifnr"] == "string"
    assert dict(conformed.dtypes)["oracle_vendor_id"] == "bigint"

    name_from_oracle = conformed.filter(
        F.col("match_method").isin("NAME_EXACT", "NAME_TRUNCATED", "ORACLE_ONLY")
    )
    name_from_sap = conformed.filter(
        F.col("match_method").isin("STEWARD_OVERRIDE", "SAP_ONLY")
    )
    assert (
        name_from_oracle.filter(
            ~F.col("supplier_name").eqNullSafe(F.col("oracle_name"))
        ).count()
        == 0
    )
    assert (
        name_from_sap.filter(
            ~F.col("supplier_name").eqNullSafe(F.col("sap_name"))
        ).count()
        == 0
    )

    sap_rows = conformed.filter(F.col("sap_lifnr").isNotNull())
    with_sap = sap_rows.join(
        sap.select(
            F.col("lifnr"),
            F.col("country").alias("sap_country"),
            F.col("city").alias("sap_city"),
        ),
        F.col("sap_lifnr") == F.col("lifnr"),
        how="inner",
    )
    assert with_sap.count() == sap_rows.count()
    assert (
        with_sap.filter(
            ~F.col("country").eqNullSafe(F.col("sap_country"))
            | ~F.col("city").eqNullSafe(F.col("sap_city"))
        ).count()
        == 0
    )

    oracle_only = conformed.filter(F.col("match_method") == F.lit("ORACLE_ONLY"))
    with_oracle = oracle_only.join(
        oracle.select(
            F.col("vendor_id"),
            F.col("country").alias("oracle_country"),
            F.col("city").alias("oracle_city"),
        ),
        F.col("oracle_vendor_id") == F.col("vendor_id"),
        how="inner",
    )
    assert with_oracle.count() == oracle_only.count()
    assert (
        with_oracle.filter(
            ~F.col("country").eqNullSafe(F.col("oracle_country"))
            | ~F.col("city").eqNullSafe(F.col("oracle_city"))
        ).count()
        == 0
    )


@pytest.mark.slow
def test_matched_pairs_are_the_truth_pairs(
    spark: SparkSession,
    landing: Path,
    silver_tables: dict[str, DataFrame],
) -> None:
    """Every linked pair is a true shared supplier, and every true pair is linked.

    A pair in the output that truth does not have is a false merge. A
    truth pair missing from the output is a miss. Seed 42 has 22 shared
    suppliers and no false merges. Truth is the check, not an input to
    the match.
    """
    conformed = build_conformed_suppliers(*_silver(silver_tables))
    matched = conformed.filter(
        F.col("sap_lifnr").isNotNull() & F.col("oracle_vendor_id").isNotNull()
    ).select("sap_lifnr", "oracle_vendor_id")

    truth_path = landing.parent / "_truth" / "suppliers.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True).option("inferSchema", False).csv(truth_uri)
    )
    present = F.col("sap_lifnr").isNotNull() & (F.col("sap_lifnr") != "")
    present = present & F.col("oracle_vendor_id").isNotNull()
    present = present & (F.col("oracle_vendor_id") != "")
    truth_pairs = truth.filter(present).select(
        F.col("sap_lifnr"),
        F.col("oracle_vendor_id").cast("bigint").alias("oracle_vendor_id"),
    )

    false_merges = matched.join(
        truth_pairs,
        ["sap_lifnr", "oracle_vendor_id"],
        how="left_anti",
    )
    missed = truth_pairs.join(
        matched,
        ["sap_lifnr", "oracle_vendor_id"],
        how="left_anti",
    )

    assert matched.count() == 22
    assert truth_pairs.count() == 22
    assert false_merges.count() == 0
    assert missed.count() == 0


@pytest.mark.slow
def test_display_name_is_present_and_not_all_upper_case(
    silver_tables: dict[str, DataFrame],
) -> None:
    """Every row has a report spelling, and none of those spellings is all capitals.

    ``supplier_name`` still holds SAP's upper-case text on SAP-only and
    steward rows. That column is the lineage. ``display_name`` is the
    repaired spelling, so a scorecard does not show ``BLUEWATER``.
    """
    conformed = build_conformed_suppliers(*_silver(silver_tables))
    assert "display_name" in conformed.columns

    all_upper = conformed.filter(
        F.col("display_name").isNotNull()
        & (F.col("display_name") == F.upper(F.col("display_name")))
        & (F.col("display_name") != F.lower(F.col("display_name")))
    )
    assert all_upper.count() == 0

    sap_spelling = conformed.filter(
        F.col("supplier_name").isNotNull()
        & (F.col("supplier_name") == F.upper(F.col("supplier_name")))
        & (F.col("supplier_name") != F.lower(F.col("supplier_name")))
    )
    assert sap_spelling.count() > 0
    still_upper = sap_spelling.filter(
        F.col("display_name") == F.col("supplier_name")
    )
    assert still_upper.count() == 0


def test_ambiguous_canonical_name_stays_single_source(spark: SparkSession) -> None:
    """One SAP name equal to two Oracle names is not a match.

    All three canonical forms are ``APEX PRECISION COMPONENTS``. The SAP
    vendor has two candidates, so neither pair is one-to-one. All three
    rows stay single-source. Picking either Oracle vendor would merge
    two companies that only share a spelling.
    """
    sap = spark.createDataFrame(
        [
            (
                "0000100099",
                "Apex Precision Components, Inc.",
                "US",
                "Chicago",
                _EXTRACT,
            )
        ],
        schema=_SAP_SCHEMA,
    )
    oracle = spark.createDataFrame(
        [
            (3101, "APEX PRECISION COMPONENTS INC", "US", "Austin", _EXTRACT),
            (
                3102,
                "Apex Precision Components Incorporated",
                "US",
                "Dallas",
                _EXTRACT,
            ),
        ],
        schema=_ORACLE_SCHEMA,
    )

    conformed = build_conformed_suppliers(sap, oracle, _empty_overrides(spark))
    rows = {row.supplier_id: row for row in conformed.collect()}

    assert conformed.count() == 3
    assert set(rows) == {"SAP-0000100099", "ORA-3101", "ORA-3102"}
    assert _method_counts(conformed) == {"SAP_ONLY": 1, "ORACLE_ONLY": 2}
    assert rows["SAP-0000100099"].match_method == "SAP_ONLY"
    assert rows["SAP-0000100099"].oracle_vendor_id is None
    assert rows["SAP-0000100099"].supplier_name == "Apex Precision Components, Inc."
    assert rows["SAP-0000100099"].city == "Chicago"
    assert rows["ORA-3101"].match_method == "ORACLE_ONLY"
    assert rows["ORA-3101"].sap_lifnr is None
    assert rows["ORA-3101"].supplier_name == "APEX PRECISION COMPONENTS INC"
    assert rows["ORA-3101"].city == "Austin"
    assert rows["ORA-3102"].match_method == "ORACLE_ONLY"
    assert rows["ORA-3102"].supplier_name == "Apex Precision Components Incorporated"
    assert rows["ORA-3102"].city == "Dallas"


def test_override_beats_a_conflicting_name_match(spark: SparkSession) -> None:
    """A steward pair wins, and the other SAP vendor does not take that Oracle vendor.

    Oracle 4001 canonicalizes to the same name as SAP ``0000100002``.
    The override gives 4001 to SAP ``0000100001``, whose name is
    different. The override is applied first, so the name rule never
    sees 4001. ``0000100002`` stays SAP-only. The displayed name on the
    override row is the SAP name, because the Oracle name is not why
    the pair was linked. Country and city are the SAP values.
    """
    sap = spark.createDataFrame(
        [
            ("0000100001", "Acme Widgets Inc.", "US", "Chicago", _EXTRACT),
            (
                "0000100002",
                "Liberty Alloys Components Inc.",
                "DE",
                "Detroit",
                _EXTRACT,
            ),
        ],
        schema=_SAP_SCHEMA,
    )
    oracle = spark.createDataFrame(
        [
            (
                4001,
                "Liberty Alloys Components Incorporated",
                "US",
                "Phoenix",
                _EXTRACT,
            )
        ],
        schema=_ORACLE_SCHEMA,
    )
    overrides = spark.createDataFrame(
        [(4001, "0000100001")],
        schema=_OVERRIDE_SCHEMA,
    )

    conformed = build_conformed_suppliers(sap, oracle, overrides)
    rows = {row.sap_lifnr: row for row in conformed.collect()}

    assert conformed.count() == 2
    assert _method_counts(conformed) == {"STEWARD_OVERRIDE": 1, "SAP_ONLY": 1}

    linked = rows["0000100001"]
    assert linked.match_method == "STEWARD_OVERRIDE"
    assert linked.supplier_id == "SAP-0000100001"
    assert linked.oracle_vendor_id == 4001
    assert linked.supplier_name == "Acme Widgets Inc."
    assert linked.oracle_name == "Liberty Alloys Components Incorporated"
    assert linked.country == "US"
    assert linked.city == "Chicago"

    left_out = rows["0000100002"]
    assert left_out.match_method == "SAP_ONLY"
    assert left_out.supplier_id == "SAP-0000100002"
    assert left_out.oracle_vendor_id is None
    assert left_out.supplier_name == "Liberty Alloys Components Inc."
    assert left_out.city == "Detroit"
