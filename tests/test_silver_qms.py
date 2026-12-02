"""Tests for silver QMS inspections.

The landing extract (seed 42) is read as bronze. Counts, defect keys, and
rule totals are the section 3 and 4.8 numbers. The truth file is the one
``generate`` wrote beside this landing folder. Pipeline code does not
read it.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import NamedTuple

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakeview.dq import rule_results
from lakeview.silver_qms import build_qms_inspections, qms_blank_row, qms_inspection_rules

_CLEAN_COLUMNS = [
    "inspection_id",
    "inspection_date",
    "supplier_text",
    "po_number",
    "part_ref",
    "plant_code",
    "qty_inspected",
    "qty_rejected",
    "result",
    "defect_code",
    "inspector",
    "notes",
    "_extract_date",
    "_dq_warnings",
]

# Bronze column order from the Phase 2 QMS contract, including lineage.
_BRONZE_SCHEMA = StructType(
    [
        StructField("inspection_id", StringType()),
        StructField("insp_date", StringType()),
        StructField("supplier", StringType()),
        StructField("po_number", StringType()),
        StructField("part_num", StringType()),
        StructField("plant", StringType()),
        StructField("qty_inspected", StringType()),
        StructField("qty_rejected", StringType()),
        StructField("result", StringType()),
        StructField("defect_code", StringType()),
        StructField("inspector", StringType()),
        StructField("notes", StringType()),
        StructField("_source_file", StringType()),
        StructField("_extract_date", DateType()),
        StructField("_ingested_at", TimestampType()),
    ]
)


class QmsInspections(NamedTuple):
    """The built frames for the seed-42 extract."""

    clean: DataFrame
    quarantine: DataFrame


def _business_columns(df: DataFrame) -> list[str]:
    """Same definition the blank rule uses: every column that is not lineage."""
    return [name for name in df.columns if not name.startswith("_")]


def _ids(df: DataFrame) -> set[str]:
    """Inspection ids on ``df``. A null id is not a key."""
    return {
        row.inspection_id
        for row in df.select("inspection_id").collect()
        if row.inspection_id is not None
    }


@pytest.fixture(scope="session")
def silver_qms(bronze: dict[str, DataFrame]) -> QmsInspections:
    """Build the inspections once from the seed-42 bronze extract.

    The two frames are cached so each test does not recompute the rules.
    """
    clean, quarantine = build_qms_inspections(bronze["qms_inspections"])
    clean.cache()
    quarantine.cache()
    clean.count()
    quarantine.count()
    return QmsInspections(clean=clean, quarantine=quarantine)


def test_counts_and_conservation(
    silver_qms: QmsInspections, bronze: dict[str, DataFrame]
) -> None:
    """1,899 clean inspections, 9 quarantined, and every bronze row is in one.

    1,899 + 9 = 1,908. The column list is the section 4.8 output, plus
    ``_dq_warnings`` from the rule step.
    """
    clean = silver_qms.clean
    quarantine = silver_qms.quarantine

    assert clean.count() == 1899
    assert quarantine.count() == 9
    assert clean.count() + quarantine.count() == 1908
    assert bronze["qms_inspections"].count() == 1908
    assert clean.columns == _CLEAN_COLUMNS

    dtypes = dict(clean.dtypes)
    assert dtypes["inspection_id"] == "string"
    assert dtypes["inspection_date"] == "date"
    assert dtypes["supplier_text"] == "string"
    assert dtypes["po_number"] == "string"
    assert dtypes["part_ref"] == "string"
    assert dtypes["plant_code"] == "string"
    assert dtypes["qty_inspected"] == "int"
    assert dtypes["qty_rejected"] == "int"
    assert dtypes["result"] == "string"
    assert dtypes["_extract_date"] == "date"


def test_quarantine_counts_by_rule(silver_qms: QmsInspections) -> None:
    """The nine removed rows are the three planted defect kinds, and nothing else."""
    counts = {
        row.rule_name: row.n
        for row in silver_qms.quarantine.groupBy("_dq_rule")
        .count()
        .select(F.col("_dq_rule").alias("rule_name"), F.col("count").alias("n"))
        .collect()
    }

    assert counts == {
        "qms_blank_row": 3,
        "qms_duplicate_inspection_id": 2,
        "qms_rejected_exceeds_inspected": 4,
    }


def test_defect_ids_match_the_manifest(
    silver_qms: QmsInspections, manifest: dict
) -> None:
    """Duplicate ids and rejected-over-inspected ids are the planted keys.

    Blank rows have no inspection id, so they are not in either set. The
    manifest keys are the ids the generator recorded.
    """
    defects = manifest["sources"]["qms"]["defects"]
    quarantine = silver_qms.quarantine
    duplicates = quarantine.filter(
        F.col("_dq_rule") == F.lit("qms_duplicate_inspection_id")
    )
    exceeded = quarantine.filter(
        F.col("_dq_rule") == F.lit("qms_rejected_exceeds_inspected")
    )

    assert _ids(duplicates) == set(defects["duplicate_inspection_id"]["keys"])
    assert _ids(exceeded) == set(defects["rejected_exceeds_inspected"]["keys"])


def test_inspection_id_is_unique_in_clean(silver_qms: QmsInspections) -> None:
    """The duplicate split left one row per inspection id."""
    clean = silver_qms.clean
    assert clean.select("inspection_id").distinct().count() == clean.count()


def test_clean_rows_match_truth(
    spark: SparkSession, landing: Path, silver_qms: QmsInspections
) -> None:
    """Every clean row matches truth on the typed inspection fields.

    Truth is the inspection before the spreadsheet defects. The four rows
    with rejected quantity above inspected quantity are quarantined, so
    they are not in this comparison. A left join from clean reports a
    clean row with no truth row, or a row whose date, quantities, or
    result differ. Zero of those is the pass.
    """
    truth_path = landing.parent / "_truth" / "inspections.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(truth_uri)
    )
    clean = silver_qms.clean.select(
        F.col("inspection_id").alias("s_id"),
        F.col("inspection_date").alias("s_date"),
        F.col("qty_inspected").alias("s_inspected"),
        F.col("qty_rejected").alias("s_rejected"),
        F.col("result").alias("s_result"),
    )
    truth_rows = truth.select(
        F.col("inspection_id").alias("t_id"),
        F.to_date(F.col("inspection_date")).alias("t_date"),
        F.col("qty_inspected").cast("int").alias("t_inspected"),
        F.col("qty_rejected").cast("int").alias("t_rejected"),
        F.col("result").alias("t_result"),
    )
    joined = clean.join(truth_rows, F.col("s_id") == F.col("t_id"), how="left")
    # ``~`` binds tighter than ``|``, so each comparison stays one term.
    mismatch = joined.filter(
        F.col("t_id").isNull()
        | ~F.col("s_date").eqNullSafe(F.col("t_date"))
        | ~F.col("s_inspected").eqNullSafe(F.col("t_inspected"))
        | ~F.col("s_rejected").eqNullSafe(F.col("t_rejected"))
        | ~F.col("s_result").eqNullSafe(F.col("t_result"))
    )

    assert joined.count() == clean.count()
    assert mismatch.count() == 0


def test_clean_plants_and_results_are_canonical(silver_qms: QmsInspections) -> None:
    """Every clean plant is 1000 or 204, and every result is one of the three codes."""
    clean = silver_qms.clean
    other_plants = clean.filter(
        F.col("plant_code").isNull() | ~F.col("plant_code").isin("1000", "204")
    )
    other_results = clean.filter(
        F.col("result").isNull()
        | ~F.col("result").isin("PASS", "CONDITIONAL", "FAIL")
    )

    assert other_plants.count() == 0
    assert other_results.count() == 0


def _bronze_row(
    inspection_id: str,
    *,
    plant: str,
    result: str,
) -> tuple:
    """One bronze inspection. Quantities are valid, so only plant or result can fail."""
    return (
        inspection_id,
        "11/03/2026",
        "Apex Bearing",
        "4500000001",
        "1000123",
        plant,
        "10",
        "0",
        result,
        None,
        "Pat",
        None,
        "file:///qms/supplier_inspections.csv",
        date(2026, 11, 20),
        datetime(2026, 11, 20, 8, 0, 0),
    )


def test_unknown_spellings_are_quarantined_and_pass_is_trimmed(
    spark: SparkSession,
) -> None:
    """An unknown result or plant is rejected. `` pass `` maps to PASS.

    ``Maybe`` is not in the result map. ``Plant 999`` is not in the plant
    map. The map does not guess a nearby code. Spaces and case are
    ignored, so `` pass `` is PASS and the row stays in silver. ANSI mode
    is on so a plain ``cast`` of bad text would fail the job instead of
    becoming null.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    bronze = spark.createDataFrame(
        [
            _bronze_row("QI-MAYBE", plant="East", result="Maybe"),
            _bronze_row("QI-PLANT", plant="Plant 999", result="Accepted"),
            _bronze_row("QI-PASS", plant="NF", result=" pass "),
        ],
        _BRONZE_SCHEMA,
    )
    clean, quarantine = build_qms_inspections(bronze)

    unknown_result = quarantine.filter(F.col("_dq_rule") == F.lit("qms_unknown_result"))
    unknown_plant = quarantine.filter(F.col("_dq_rule") == F.lit("qms_unknown_plant"))
    passed = clean.filter(F.col("inspection_id") == F.lit("QI-PASS")).collect()

    assert _ids(unknown_result) == {"QI-MAYBE"}
    assert _ids(unknown_plant) == {"QI-PLANT"}
    assert len(passed) == 1
    assert passed[0].result == "PASS"
    assert clean.count() == 1
    assert quarantine.count() == 2


def test_rule_results_include_blank_and_duplicate(
    silver_qms: QmsInspections, bronze: dict[str, DataFrame]
) -> None:
    """Blank, duplicate, and the five value rules, with the section 4.8 counts.

    The blank check is a :class:`~lakeview.dq.Rule`. The duplicate check
    comes from ``split_duplicates``, so it is named in
    ``extra_rule_names``. Failed rows are 3 blanks, 2 duplicates, and
    0, 0, 0, 0, 4 for the five value rules. ``rule_results`` lists rules
    first and extra names after, so the duplicate row is last.
    """
    business = _business_columns(bronze["qms_inspections"])
    results = rule_results(
        silver_qms.clean,
        silver_qms.quarantine,
        "qms_inspections",
        [qms_blank_row(business), *qms_inspection_rules()],
        extra_rule_names=["qms_duplicate_inspection_id"],
    )
    rows = results.collect()

    assert {row.table_name for row in rows} == {"qms_inspections"}
    assert [(row.rule_name, row.severity, row.failed_rows) for row in rows] == [
        ("qms_blank_row", "REJECT", 3),
        ("qms_unparseable_date", "REJECT", 0),
        ("qms_unknown_plant", "REJECT", 0),
        ("qms_unknown_result", "REJECT", 0),
        ("qms_invalid_quantity", "REJECT", 0),
        ("qms_rejected_exceeds_inspected", "REJECT", 4),
        ("qms_duplicate_inspection_id", "REJECT", 2),
    ]
