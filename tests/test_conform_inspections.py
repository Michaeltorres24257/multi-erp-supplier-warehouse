"""Tests for inspection links.

Seed 42 is the materialized silver tables, plus conformed suppliers
built from those tables. Those frames are the input. Counts, the truth
supplier, the true PO line, and the zero-quantity lines are Phase 4
spec section 4.4. The hand-built frames are two sellers whose names
both start with the typed text. Truth is read only from this test.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

from lakeview.conform_inspections import build_inspection_links
from lakeview.conform_suppliers import build_conformed_suppliers

_EXTRACT = date(2026, 11, 20)

_COLUMNS = [
    "inspection_id",
    "supplier_id",
    "part_id",
    "source_system",
    "po_number",
    "po_line_key",
    "link_method",
    "link_note",
    "_extract_date",
]

_METHOD_COUNTS = {
    "PO_LINE": 1699,
    "PO_LINE_QUARANTINED": 6,
    "PART_SINGLE_SUPPLIER": 104,
    "PART_AND_NAME": 88,
    "UNRESOLVED": 2,
}

_INSPECTION_SCHEMA = StructType(
    [
        StructField("inspection_id", StringType()),
        StructField("supplier_text", StringType()),
        StructField("po_number", StringType()),
        StructField("part_ref", StringType()),
        StructField("plant_code", StringType()),
        StructField("_extract_date", DateType()),
    ]
)

_SAP_LINE_SCHEMA = StructType(
    [
        StructField("po_number", StringType()),
        StructField("po_line", StringType()),
        StructField("lifnr", StringType()),
        StructField("matnr", StringType()),
    ]
)

_ORACLE_LINE_SCHEMA = StructType(
    [
        StructField("po_number", StringType()),
        StructField("po_line_id", LongType()),
        StructField("vendor_id", LongType()),
        StructField("item_id", LongType()),
    ]
)

_QUARANTINE_SCHEMA = StructType(
    [
        StructField("po_number", StringType()),
        StructField("po_line", StringType()),
        StructField("matnr", StringType()),
        StructField("_dq_rule", StringType()),
    ]
)

_SAP_PART_SCHEMA = StructType(
    [
        StructField("matnr", StringType()),
        StructField("mfr_part_number", StringType()),
    ]
)

_ORACLE_PART_SCHEMA = StructType(
    [
        StructField("item_id", LongType()),
        StructField("item_number", StringType()),
        StructField("mfr_part_number", StringType()),
    ]
)

_SUPPLIER_SCHEMA = StructType(
    [
        StructField("supplier_id", StringType()),
        StructField("sap_lifnr", StringType()),
        StructField("oracle_vendor_id", LongType()),
        StructField("sap_name", StringType()),
        StructField("oracle_name", StringType()),
    ]
)


def _held(frame: DataFrame) -> DataFrame:
    """The same rows, with none of ``frame``'s upstream plan.

    The supplier frame is a recipe on the silver tables. Leaving that
    recipe attached to the link joins copies it into every branch. The
    suppliers are one small table, so the driver can hold them and the
    link then runs on that copy.
    """
    return frame.sparkSession.createDataFrame(frame.collect(), schema=frame.schema)


def _links_for(silver_tables: dict[str, DataFrame]) -> DataFrame:
    """Inspection links for the landing extract.

    The silver tables are already short copies, including the SAP PO
    quarantine. Suppliers are conformed before the link, because a
    line's vendor is read through that key, and that frame is held so
    the link plan starts from the copy.
    """
    suppliers = build_conformed_suppliers(
        silver_tables["sap_suppliers"],
        silver_tables["oracle_suppliers"],
        silver_tables["ref_supplier_xref_overrides"],
    )
    return build_inspection_links(
        silver_tables["qms_inspections"],
        silver_tables["sap_po_lines"],
        silver_tables["oracle_po_lines"],
        silver_tables["sap_po_lines_quarantine"],
        silver_tables["sap_parts"],
        silver_tables["oracle_parts"],
        _held(suppliers),
    )


@pytest.fixture(scope="module")
def links(silver_tables: dict[str, DataFrame]) -> Iterator[DataFrame]:
    """Seed-42 links, computed once for this module."""
    frame = _links_for(silver_tables)
    frame.cache()
    frame.count()
    yield frame
    frame.unpersist()


def _method_counts(frame: DataFrame) -> dict[str, int]:
    """``link_method`` to the number of inspections it linked."""
    rows = frame.groupBy("link_method").agg(F.count("*").alias("n")).collect()
    return {row.link_method: row.n for row in rows}


def _truth_csv(spark: SparkSession, landing: Path, name: str) -> DataFrame:
    """One truth file. The pipeline is not allowed to open this path."""
    path = landing.parent / "_truth" / name
    uri = "file:///" + path.resolve().as_posix()
    return spark.read.option("header", True).option("inferSchema", False).csv(uri)


def _truth_inspections(spark: SparkSession, landing: Path) -> DataFrame:
    """Each inspection's true supplier, part, system, and PO line.

    Truth supplier ids are the generator's ids. The warehouse key is
    ``SAP-<lifnr>`` when the supplier has a SAP vendor, otherwise
    ``ORA-<vendor_id>``. The PO line key is SAP's five-digit item
    (``line_no * 10``) or Oracle's ``PO_LINE_ID``, which is
    ``(50000 + the PO sequence) * 10 + line_no``. ``truth_line_key`` is
    the manifest's ``EBELN/EBELP`` form, and only for SAP lines.
    """
    inspections = _truth_csv(spark, landing, "inspections.csv").select(
        "inspection_id",
        "receipt_id",
    )
    receipts = _truth_csv(spark, landing, "receipts.csv").select(
        "receipt_id",
        "system",
        "po_id",
        "line_no",
    )
    po_lines = _truth_csv(spark, landing, "po_lines.csv").select(
        "system",
        "po_id",
        "line_no",
        "source_po_number",
        F.col("supplier_id").alias("truth_supplier_key"),
        F.col("part_id").alias("truth_part_id"),
    )
    suppliers = _truth_csv(spark, landing, "suppliers.csv").select(
        F.col("supplier_id").alias("truth_supplier_key"),
        "sap_lifnr",
        "oracle_vendor_id",
    )
    # Each expression is applied once and then read back by name. Reusing
    # one Column object in two places makes Spark analyze it twice.
    joined = (
        inspections.join(receipts, "receipt_id", how="inner")
        .join(po_lines, ["system", "po_id", "line_no"], how="inner")
        .join(suppliers, "truth_supplier_key", how="inner")
        .withColumn(
            "_sap_item",
            F.lpad(
                (F.col("line_no").cast("int") * F.lit(10)).cast("string"),
                5,
                "0",
            ),
        )
        .withColumn(
            "_oracle_item",
            (
                (
                    F.lit(50000)
                    + F.regexp_extract(F.col("po_id"), r"-(\d+)$", 1).cast("long")
                )
                * F.lit(10)
                + F.col("line_no").cast("long")
            ).cast("string"),
        )
        .withColumn(
            "truth_po_line_key",
            F.when(F.col("system") == F.lit("A"), F.col("_sap_item")).otherwise(
                F.col("_oracle_item")
            ),
        )
        .withColumn(
            "truth_line_key",
            F.when(
                F.col("system") == F.lit("A"),
                F.concat(F.col("source_po_number"), F.lit("/"), F.col("_sap_item")),
            ),
        )
        .withColumn(
            "truth_supplier_id",
            F.when(
                F.col("sap_lifnr").isNotNull() & (F.col("sap_lifnr") != F.lit("")),
                F.concat(F.lit("SAP-"), F.col("sap_lifnr")),
            ).otherwise(F.concat(F.lit("ORA-"), F.col("oracle_vendor_id"))),
        )
        .withColumn(
            "truth_system",
            F.when(F.col("system") == F.lit("A"), F.lit("SAP")).otherwise(
                F.lit("ORACLE")
            ),
        )
    )
    return joined.select(
        "inspection_id",
        "truth_supplier_id",
        "truth_part_id",
        "truth_system",
        F.col("source_po_number").alias("truth_po_number"),
        "truth_po_line_key",
        "truth_line_key",
    )


@pytest.mark.slow
def test_seed_has_1899_links_and_the_method_counts(links: DataFrame) -> None:
    """1,899 clean inspections, one row each, in the five method counts.

    1,699 follow a clean PO line and 6 follow a rejected SAP line. Of
    the 194 with no PO number, 104 have one seller of that part, 88
    match one seller by name, and 2 stay unresolved. The one clean line
    whose vendor is not in the master keeps the line and a null
    supplier. The two unresolved notes are the ambiguous name and the
    typo that matches nobody. ``po_line_key`` stays text.
    """
    assert links.columns == _COLUMNS
    assert links.count() == 1899
    assert links.select("inspection_id").distinct().count() == 1899
    assert _method_counts(links) == _METHOD_COUNTS

    dtypes = dict(links.dtypes)
    assert dtypes["supplier_id"] == "string"
    assert dtypes["part_id"] == "string"
    assert dtypes["po_number"] == "string"
    assert dtypes["po_line_key"] == "string"
    assert dtypes["link_note"] == "string"
    assert dtypes["_extract_date"] == "date"
    dates = [row._extract_date for row in links.select("_extract_date").distinct().collect()]
    assert dates == [_EXTRACT]

    po_line = links.filter(F.col("link_method") == F.lit("PO_LINE"))
    unknown_vendor = po_line.filter(F.col("supplier_id").isNull())
    known_vendor = po_line.filter(F.col("supplier_id").isNotNull())
    assert unknown_vendor.count() == 1
    assert unknown_vendor.filter(F.col("po_line_key").isNull()).count() == 0
    assert (
        unknown_vendor.filter(F.col("link_note") != F.lit("supplier not in vendor master")).count()
        == 0
    )
    assert known_vendor.filter(F.col("link_note").isNotNull()).count() == 0

    no_po = links.filter(
        F.col("link_method").isin(
            "PART_SINGLE_SUPPLIER",
            "PART_AND_NAME",
            "UNRESOLVED",
        )
    )
    assert no_po.count() == 194
    assert no_po.filter(F.col("po_number").isNotNull()).count() == 0
    assert no_po.filter(F.col("po_line_key").isNotNull()).count() == 0

    named = links.filter(
        F.col("link_method").isin("PART_SINGLE_SUPPLIER", "PART_AND_NAME")
    )
    assert named.filter(F.col("supplier_id").isNull()).count() == 0

    unresolved = links.filter(F.col("link_method") == F.lit("UNRESOLVED"))
    notes = sorted(row.link_note for row in unresolved.select("link_note").collect())
    assert notes == ["ambiguous name: 2 candidates", "no supplier match"]
    assert unresolved.filter(F.col("supplier_id").isNotNull()).count() == 0


@pytest.mark.slow
def test_links_match_truth(
    spark: SparkSession,
    landing: Path,
    links: DataFrame,
) -> None:
    """Every non-null supplier is the true one, and every PO line is the true line.

    Truth runs inspection to receipt to PO line to supplier. A supplier
    id in the output that is not that supplier is a wrong link. Null
    suppliers are the unknown vendor, the quarantined lines, and the two
    unresolved names, so they are not scored. A PO_LINE row whose number
    or line key differs from truth is a wrong line. Seed 42 has 0 wrong.
    """
    truth = _truth_inspections(spark, landing)
    compared = links.join(truth, "inspection_id", how="left")

    missing_truth = compared.filter(F.col("truth_supplier_id").isNull())
    wrong_supplier = compared.filter(
        F.col("supplier_id").isNotNull()
        & ~F.col("supplier_id").eqNullSafe(F.col("truth_supplier_id"))
    )
    wrong_part = compared.filter(~F.col("part_id").eqNullSafe(F.col("truth_part_id")))
    wrong_system = compared.filter(
        ~F.col("source_system").eqNullSafe(F.col("truth_system"))
    )
    po_line = compared.filter(F.col("link_method") == F.lit("PO_LINE"))
    wrong_line = po_line.filter(
        ~F.col("po_number").eqNullSafe(F.col("truth_po_number"))
        | ~F.col("po_line_key").eqNullSafe(F.col("truth_po_line_key"))
    )

    assert missing_truth.count() == 0
    assert wrong_supplier.count() == 0
    assert wrong_part.count() == 0
    assert wrong_system.count() == 0
    assert po_line.count() == 1699
    assert wrong_line.count() == 0


@pytest.mark.slow
def test_quarantined_links_are_the_zero_quantity_lines(
    spark: SparkSession,
    landing: Path,
    manifest: dict,
    links: DataFrame,
) -> None:
    """The six quarantined links are the clean inspections on those lines.

    The manifest keys are ``EBELN/EBELP``. A clean inspection whose true
    line is one of them is a quarantined link, and every quarantined
    link is one of them. The supplier is null. The note is the rule that
    rejected the line.
    """
    zero_keys = manifest["sources"]["erp_a_sap"]["defects"]["zero_quantity"]["keys"]
    truth = _truth_inspections(spark, landing)
    on_zero = (
        truth.filter(F.col("truth_line_key").isin(zero_keys))
        .select("inspection_id")
        .join(links.select("inspection_id"), "inspection_id", how="inner")
    )
    quarantined = links.filter(F.col("link_method") == F.lit("PO_LINE_QUARANTINED"))
    q_ids = quarantined.select("inspection_id")
    output_key = F.concat(F.col("po_number"), F.lit("/"), F.col("po_line_key"))

    assert quarantined.count() == 6
    assert q_ids.join(on_zero, "inspection_id", how="left_anti").count() == 0
    assert on_zero.join(q_ids, "inspection_id", how="left_anti").count() == 0
    assert quarantined.filter(~output_key.isin(zero_keys)).count() == 0
    assert quarantined.filter(F.col("supplier_id").isNotNull()).count() == 0
    assert (
        quarantined.filter(F.col("link_note") != F.lit("sap_po_zero_quantity")).count()
        == 0
    )


def test_ambiguous_name_is_unresolved(spark: SparkSession) -> None:
    """Two sellers whose names start with the typed text is not a match.

    Three suppliers sell BOLT-1. ``Oakridge Foundry`` is a whole-word
    prefix of two of those names and not of the third. Taking either of
    the two would be a guess. The inspection stays unresolved, the note
    counts those two candidates, and the supplier is null. The row is
    the only output row.
    """
    inspections = spark.createDataFrame(
        [("QI-AMBIG", "Oakridge Foundry", None, "BOLT-1", "1000", _EXTRACT)],
        schema=_INSPECTION_SCHEMA,
    )
    sap_lines = spark.createDataFrame(
        [
            ("4500000001", "00010", "0000000001", "000000000000000100"),
            ("4500000002", "00010", "0000000002", "000000000000000100"),
            ("4500000003", "00010", "0000000003", "000000000000000100"),
        ],
        schema=_SAP_LINE_SCHEMA,
    )
    sap_parts = spark.createDataFrame(
        [("000000000000000100", "BOLT-1")],
        schema=_SAP_PART_SCHEMA,
    )
    suppliers = spark.createDataFrame(
        [
            ("SAP-0000000001", "0000000001", None, "Oakridge Foundry North", None),
            ("SAP-0000000002", "0000000002", None, "Oakridge Foundry South", None),
            ("SAP-0000000003", "0000000003", None, "Prairie Castings", None),
        ],
        schema=_SUPPLIER_SCHEMA,
    )
    empty_oracle_lines = spark.createDataFrame([], schema=_ORACLE_LINE_SCHEMA)
    empty_oracle_parts = spark.createDataFrame([], schema=_ORACLE_PART_SCHEMA)
    empty_quarantine = spark.createDataFrame([], schema=_QUARANTINE_SCHEMA)

    linked = build_inspection_links(
        inspections,
        sap_lines,
        empty_oracle_lines,
        empty_quarantine,
        sap_parts,
        empty_oracle_parts,
        suppliers,
    )
    rows = linked.collect()

    assert len(rows) == 1
    row = rows[0]
    assert row.inspection_id == "QI-AMBIG"
    assert row.supplier_id is None
    assert row.part_id == "BOLT-1"
    assert row.source_system == "SAP"
    assert row.po_number is None
    assert row.po_line_key is None
    assert row.link_method == "UNRESOLVED"
    assert row.link_note == "ambiguous name: 2 candidates"
    assert row._extract_date == _EXTRACT
    assert linked.columns == _COLUMNS
