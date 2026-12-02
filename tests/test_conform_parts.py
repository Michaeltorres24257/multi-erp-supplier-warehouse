"""Tests for conformed parts and the commodity crosswalk.

Seed 42 is the materialized silver tables. Those frames are the input.
Counts, the crosswalk, and the truth commodities are Phase 4 spec
section 4.3. The hand-built frames are a commodity disagreement and an
unmapped category. Truth is read only from this test.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

from lakeview.conform_parts import build_conformed_parts, load_commodity_crosswalk

_EXTRACT = date(2026, 11, 20)

_COLUMNS = [
    "part_id",
    "description",
    "commodity",
    "canonical_uom",
    "sap_matnr",
    "oracle_item_id",
    "oracle_item_number",
    "in_sap",
    "in_oracle",
    "_dq_warnings",
    "_extract_date",
]

_SAP_SCHEMA = StructType(
    [
        StructField("matnr", StringType()),
        StructField("description", StringType()),
        StructField("material_group", StringType()),
        StructField("mfr_part_number", StringType()),
        StructField("canonical_uom", StringType()),
        StructField("_extract_date", DateType()),
    ]
)

_ORACLE_SCHEMA = StructType(
    [
        StructField("item_id", LongType()),
        StructField("item_number", StringType()),
        StructField("description", StringType()),
        StructField("item_category", StringType()),
        StructField("mfr_part_number", StringType()),
        StructField("canonical_uom", StringType()),
        StructField("_extract_date", DateType()),
    ]
)


def _silver(
    silver_tables: dict[str, DataFrame],
) -> tuple[DataFrame, DataFrame]:
    """Silver SAP and Oracle parts for the landing extract.

    These are the session copies of the silver tables. Building them
    again from bronze would rerun the same functions.
    """
    return silver_tables["sap_parts"], silver_tables["oracle_parts"]


def _unmapped_codes(
    parts: DataFrame,
    code_column: str,
    source_system: str,
    crosswalk: DataFrame,
) -> int:
    """How many distinct codes in ``parts`` the crosswalk does not list."""
    mapped = crosswalk.filter(F.col("source_system") == F.lit(source_system)).select(
        F.col("source_code").alias(code_column)
    )
    return (
        parts.select(code_column)
        .distinct()
        .join(mapped, code_column, how="left_anti")
        .count()
    )


@pytest.mark.slow
def test_seed_parts_crosswalk_and_no_warnings(
    spark: SparkSession,
    silver_tables: dict[str, DataFrame],
) -> None:
    """290 SAP plus 219 Oracle, minus the 109 shared numbers, is 400.

    Each manufacturer part number is one row. 109 of those rows are in
    both ERPs. The crosswalk has the 16 reviewed rows, and every group
    and category in this extract is one of them. Seed 42 has no
    disagreement and no missing code, so every warning array is empty.
    A shared part shows Oracle's description. A SAP-only part keeps
    SAP's. ``matnr`` stays text.
    """
    sap, oracle = _silver(silver_tables)
    crosswalk = load_commodity_crosswalk(spark)
    conformed = build_conformed_parts(sap, oracle, crosswalk)

    assert crosswalk.columns == ["source_system", "source_code", "commodity"]
    assert crosswalk.count() == 16
    assert crosswalk.select("source_system", "source_code").distinct().count() == 16
    systems = {
        row.source_system
        for row in crosswalk.select("source_system").distinct().collect()
    }
    assert systems == {"SAP", "ORACLE"}
    assert _unmapped_codes(sap, "material_group", "SAP", crosswalk) == 0
    assert _unmapped_codes(oracle, "item_category", "ORACLE", crosswalk) == 0

    assert conformed.columns == _COLUMNS
    assert conformed.count() == 400
    assert conformed.select("part_id").distinct().count() == 400

    both = conformed.filter(F.col("in_sap") & F.col("in_oracle"))
    sap_only = conformed.filter(F.col("in_sap") & ~F.col("in_oracle"))
    oracle_only = conformed.filter(~F.col("in_sap") & F.col("in_oracle"))
    assert both.count() == 109
    assert sap_only.count() == 181
    assert oracle_only.count() == 110

    assert conformed.filter(F.col("_dq_warnings").isNull()).count() == 0
    assert conformed.filter(F.size(F.col("_dq_warnings")) > 0).count() == 0

    dtypes = dict(conformed.dtypes)
    assert dtypes["sap_matnr"] == "string"
    assert dtypes["oracle_item_id"] == "bigint"
    assert dtypes["in_sap"] == "boolean"
    assert dtypes["in_oracle"] == "boolean"
    assert dtypes["_dq_warnings"] == "array<string>"
    assert dtypes["_extract_date"] == "date"

    dates = [row._extract_date for row in conformed.select("_extract_date").distinct().collect()]
    assert dates == [_EXTRACT]

    shared_text = both.join(
        oracle.select(
            F.col("mfr_part_number"),
            F.col("description").alias("oracle_description"),
        ),
        F.col("part_id") == F.col("mfr_part_number"),
        how="inner",
    )
    assert shared_text.count() == 109
    assert (
        shared_text.filter(
            ~F.col("description").eqNullSafe(F.col("oracle_description"))
        ).count()
        == 0
    )

    sap_text = sap_only.join(
        sap.select(
            F.col("mfr_part_number"),
            F.col("description").alias("sap_description"),
            F.col("canonical_uom").alias("sap_uom"),
        ),
        F.col("part_id") == F.col("mfr_part_number"),
        how="inner",
    )
    assert sap_text.count() == sap_only.count()
    assert (
        sap_text.filter(
            ~F.col("description").eqNullSafe(F.col("sap_description"))
            | ~F.col("canonical_uom").eqNullSafe(F.col("sap_uom"))
        ).count()
        == 0
    )


@pytest.mark.slow
def test_commodity_matches_truth(
    spark: SparkSession,
    landing: Path,
    silver_tables: dict[str, DataFrame],
) -> None:
    """Every conformed commodity is the commodity truth recorded for that part.

    Truth is the check, not an input. A wrong crosswalk row would show
    up here as a part whose commodity does not match ``parts.csv``.
    """
    sap, oracle = _silver(silver_tables)
    conformed = build_conformed_parts(sap, oracle, load_commodity_crosswalk(spark))

    truth_path = landing.parent / "_truth" / "parts.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True).option("inferSchema", False).csv(truth_uri)
    )
    compared = conformed.select("part_id", "commodity").join(
        truth.select(
            F.col("part_id"),
            F.col("commodity").alias("truth_commodity"),
        ),
        "part_id",
        how="full_outer",
    )

    assert truth.count() == 400
    assert compared.filter(F.col("commodity").isNull()).count() == 0
    assert compared.filter(F.col("truth_commodity").isNull()).count() == 0
    assert (
        compared.filter(~F.col("commodity").eqNullSafe(F.col("truth_commodity"))).count()
        == 0
    )


def test_commodity_disagreement_warns(spark: SparkSession) -> None:
    """SAP fasteners and Oracle bar stock on one part number is a conflict.

    Both codes are in the crosswalk, so the part is not unmapped. The
    commodity is null: we do not know which ERP is right. The warning
    says they disagree. The description is Oracle's full text. The
    units agree, so the unit stays EA and there is no unit warning.
    """
    sap = spark.createDataFrame(
        [
            (
                "000000000000100001",
                "HEX HEAD BOLT, 1/4-28, A286",
                "FAST01",
                "P-CONFLICT",
                "EA",
                _EXTRACT,
            )
        ],
        schema=_SAP_SCHEMA,
    )
    oracle = spark.createDataFrame(
        [
            (
                150001,
                "LV-1",
                "Round Bar, 1.00 in, Aluminum 7075-T6",
                "RAW.METALS",
                "P-CONFLICT",
                "EA",
                _EXTRACT,
            )
        ],
        schema=_ORACLE_SCHEMA,
    )

    conformed = build_conformed_parts(sap, oracle, load_commodity_crosswalk(spark))
    row = conformed.collect()[0]

    assert conformed.count() == 1
    assert row.part_id == "P-CONFLICT"
    assert row.description == "Round Bar, 1.00 in, Aluminum 7075-T6"
    assert row.commodity is None
    assert row.canonical_uom == "EA"
    assert row.sap_matnr == "000000000000100001"
    assert row.oracle_item_id == 150001
    assert row.oracle_item_number == "LV-1"
    assert row.in_sap is True
    assert row.in_oracle is True
    assert list(row._dq_warnings) == ["commodity_conflict"]
    assert row["_extract_date"] == _EXTRACT


def test_unmapped_category_warns(spark: SparkSession) -> None:
    """A category the crosswalk does not list leaves the commodity null.

    The warning is ``commodity_unmapped`` because the commodity is null.
    A second part has a mapped SAP group and an unmapped Oracle
    category. That commodity is the SAP one, so it is not unmapped and
    it is not a conflict: a null category is not a second commodity.
    """
    sap = spark.createDataFrame(
        [
            (
                "000000000000100002",
                "O-RING",
                "SEAL01",
                "P-ONE-SIDED",
                "EA",
                _EXTRACT,
            )
        ],
        schema=_SAP_SCHEMA,
    )
    oracle = spark.createDataFrame(
        [
            (
                150002,
                "LV-2",
                "Mystery fitting",
                "NOT.A.CATEGORY",
                "P-UNMAPPED",
                "EA",
                _EXTRACT,
            ),
            (
                150003,
                "LV-3",
                "O-Ring, AS568-012, Viton",
                "NOT.A.CATEGORY",
                "P-ONE-SIDED",
                "EA",
                _EXTRACT,
            ),
        ],
        schema=_ORACLE_SCHEMA,
    )

    conformed = build_conformed_parts(sap, oracle, load_commodity_crosswalk(spark))
    rows = {row.part_id: row for row in conformed.collect()}

    assert set(rows) == {"P-UNMAPPED", "P-ONE-SIDED"}

    unmapped = rows["P-UNMAPPED"]
    assert unmapped.description == "Mystery fitting"
    assert unmapped.commodity is None
    assert unmapped.canonical_uom == "EA"
    assert unmapped.sap_matnr is None
    assert unmapped.oracle_item_id == 150002
    assert unmapped.oracle_item_number == "LV-2"
    assert unmapped.in_sap is False
    assert unmapped.in_oracle is True
    assert list(unmapped._dq_warnings) == ["commodity_unmapped"]

    one_sided = rows["P-ONE-SIDED"]
    assert one_sided.description == "O-Ring, AS568-012, Viton"
    assert one_sided.commodity == "SEALS"
    assert one_sided.in_sap is True
    assert one_sided.in_oracle is True
    assert list(one_sided._dq_warnings) == []


def test_uom_disagreement_warns(spark: SparkSession) -> None:
    """The same commodity with two canonical units is a unit conflict.

    Both codes map to fasteners, so the commodity stays FASTENERS and
    there is no commodity warning. The unit is null, and
    ``uom_conflict`` records that the ERPs disagree.
    """
    sap = spark.createDataFrame(
        [
            (
                "000000000000100003",
                "HEX HEAD BOLT",
                "FAST01",
                "P-UOM",
                "EA",
                _EXTRACT,
            )
        ],
        schema=_SAP_SCHEMA,
    )
    oracle = spark.createDataFrame(
        [
            (
                150004,
                "LV-4",
                "Hex Head Bolt, 1/4-28, A286",
                "HARDWARE.FASTENERS",
                "P-UOM",
                "LB",
                _EXTRACT,
            )
        ],
        schema=_ORACLE_SCHEMA,
    )

    row = build_conformed_parts(
        sap, oracle, load_commodity_crosswalk(spark)
    ).collect()[0]

    assert row.commodity == "FASTENERS"
    assert row.canonical_uom is None
    assert row.description == "Hex Head Bolt, 1/4-28, A286"
    assert list(row._dq_warnings) == ["uom_conflict"]
