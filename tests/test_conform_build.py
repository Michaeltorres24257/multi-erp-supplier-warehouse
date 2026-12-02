"""End-to-end conform build, one call, checked against sections 1 and 3.

The fixture runs :func:`build_conformed` once on the materialized silver
tables. The checks are the table counts, both summaries, and the truth
comparisons. Truth is read only from this test.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.conform_build import (
    DATED_SILVER_TABLES,
    REFERENCE_SILVER_TABLES,
    ConformedBuild,
    build_conformed,
)
from lakeview.matching import SAP_NAME1_WIDTH

# Every test reads the materialized silver tables through ``conformed``.
pytestmark = pytest.mark.slow

# Section 1 grains.
_SUPPLIERS = 60
_PARTS = 400
_CROSSWALK = 16
_INSPECTIONS = 1899

# Section 3 supplier rules, in the order the spec lists them.
_SUPPLIER_METHODS = {
    "NAME_EXACT": 16,
    "NAME_TRUNCATED": 3,
    "STEWARD_OVERRIDE": 3,
    "SAP_ONLY": 22,
    "ORACLE_ONLY": 16,
}

# Section 3 link rules, in the order the spec lists them.
_LINK_METHODS = {
    "PO_LINE": 1699,
    "PO_LINE_QUARANTINED": 6,
    "PART_SINGLE_SUPPLIER": 104,
    "PART_AND_NAME": 88,
    "UNRESOLVED": 2,
}


def _held(frame: DataFrame) -> DataFrame:
    """The same rows, with none of ``frame``'s upstream plan.

    Each assertion counts. Leaving the link recipe attached would rerun
    it for every count. These results are a few thousand rows, so the
    driver can hold them.
    """
    return frame.sparkSession.createDataFrame(frame.collect(), frame.schema)


def _counts(summary: DataFrame, method: str, total: str) -> dict[str, int]:
    """``method`` column to the summary's total."""
    return {row[method]: row[total] for row in summary.collect()}


def _silver_inputs(silver_tables: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """The silver tables :func:`build_conformed` reads, and no others.

    The quarantine frame is a ``dq`` table. It is passed beside this
    dict, not inside it.
    """
    names = (*DATED_SILVER_TABLES, *REFERENCE_SILVER_TABLES)
    return {name: silver_tables[name] for name in names}


@pytest.fixture(scope="module")
def conformed(
    spark: SparkSession,
    silver_tables: dict[str, DataFrame],
) -> ConformedBuild:
    """One conformed build for every test in this module.

    The four tables and both summaries are copied into short frames so
    later counts do not plan the link again. The inputs are already the
    session's silver copies.
    """
    built = build_conformed(
        spark,
        _silver_inputs(silver_tables),
        silver_tables["sap_po_lines_quarantine"],
    )
    # Summaries read the tables above them. Caching first means the
    # summary collect uses that copy instead of planning the link again.
    # The cache is dropped once the short frames exist.
    frames = [
        built.conformed_suppliers,
        built.conformed_parts,
        built.ref_commodity_crosswalk,
        built.inspection_links,
        built.supplier_summary,
        built.inspection_summary,
    ]
    for frame in frames:
        frame.cache()
    try:
        held = [_held(frame) for frame in frames]
    finally:
        for frame in frames:
            frame.unpersist()
    return ConformedBuild(
        conformed_suppliers=held[0],
        conformed_parts=held[1],
        ref_commodity_crosswalk=held[2],
        inspection_links=held[3],
        supplier_summary=held[4],
        inspection_summary=held[5],
    )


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


def test_section_1_grains(conformed: ConformedBuild) -> None:
    """One row per real supplier, part, crosswalk code, and inspection.

    60 suppliers, 400 manufacturer part numbers, 16 crosswalk codes, and
    1,899 clean inspections. The id of each grain is unique, and each
    crosswalk key (system plus code) appears once.
    """
    suppliers = conformed.conformed_suppliers
    parts = conformed.conformed_parts
    crosswalk = conformed.ref_commodity_crosswalk
    links = conformed.inspection_links

    assert suppliers.count() == _SUPPLIERS
    assert suppliers.select("supplier_id").distinct().count() == _SUPPLIERS
    assert parts.count() == _PARTS
    assert parts.select("part_id").distinct().count() == _PARTS
    assert crosswalk.count() == _CROSSWALK
    assert (
        crosswalk.select("source_system", "source_code").distinct().count()
        == _CROSSWALK
    )
    assert links.count() == _INSPECTIONS
    assert links.select("inspection_id").distinct().count() == _INSPECTIONS


def test_supplier_summary_and_section_3_counts(
    silver_tables: dict[str, DataFrame],
    conformed: ConformedBuild,
) -> None:
    """44 SAP and 38 Oracle vendors, 22 of them the same company.

    The five method counts are 16 exact, 3 truncated, 3 steward, 22
    SAP-only, and 16 Oracle-only. 13 SAP names are stored at the NAME1
    width, and the 3 truncation matches are names of that width.
    """
    suppliers = conformed.conformed_suppliers
    summary = _counts(conformed.supplier_summary, "match_method", "suppliers")
    both = F.col("sap_lifnr").isNotNull() & F.col("oracle_vendor_id").isNotNull()
    truncated = suppliers.filter(F.col("match_method") == F.lit("NAME_TRUNCATED"))
    sap_names = silver_tables["sap_suppliers"]

    assert summary == _SUPPLIER_METHODS
    assert suppliers.filter(F.col("sap_lifnr").isNotNull()).count() == 44
    assert suppliers.filter(F.col("oracle_vendor_id").isNotNull()).count() == 38
    assert suppliers.filter(both).count() == 22
    assert sap_names.filter(F.length("supplier_name") == SAP_NAME1_WIDTH).count() == 13
    assert truncated.count() == 3
    assert truncated.filter(F.length("sap_name") != SAP_NAME1_WIDTH).count() == 0


def test_part_section_3_counts(conformed: ConformedBuild) -> None:
    """290 SAP materials and 219 Oracle items, 109 of them one part number."""
    parts = conformed.conformed_parts
    both = F.col("in_sap") & F.col("in_oracle")

    assert parts.filter(F.col("in_sap")).count() == 290
    assert parts.filter(F.col("in_oracle")).count() == 219
    assert parts.filter(both).count() == 109


def test_inspection_summary_and_section_3_counts(
    manifest: dict,
    conformed: ConformedBuild,
) -> None:
    """1,899 inspections, split by the evidence that linked them.

    1,705 have a PO number: 930 SAP and 775 Oracle. 1,699 of those reach
    a clean line and 6 a rejected line. One clean line's vendor is not
    in the SAP vendor master. Of the 194 with no PO number, 104 have one
    seller, 88 match one seller by name, and 2 stay unresolved. No
    part reference maps to two parts, so every ``part_id`` is filled.
    50 of the 53 typo'd supplier names resolve through their PO number.
    """
    links = conformed.inspection_links
    summary = _counts(conformed.inspection_summary, "link_method", "inspections")
    with_po = links.filter(F.col("po_number").isNotNull())
    systems = {
        row.source_system: row.n
        for row in with_po.groupBy("source_system").agg(F.count("*").alias("n")).collect()
    }
    typo_ids = manifest["sources"]["qms"]["defects"]["unmatchable_supplier_name"]["keys"]
    typos = links.filter(F.col("inspection_id").isin(typo_ids))
    unknown_vendor = links.filter(
        (F.col("link_method") == F.lit("PO_LINE")) & F.col("supplier_id").isNull()
    )

    assert summary == _LINK_METHODS
    assert with_po.count() == 1705
    assert systems == {"SAP": 930, "ORACLE": 775}
    assert links.filter(F.col("po_number").isNull()).count() == 194
    assert unknown_vendor.count() == 1
    assert links.filter(F.col("part_id").isNull()).count() == 0
    assert len(typo_ids) == 53
    assert typos.filter(F.col("link_method") == F.lit("PO_LINE")).count() == 50


def test_suppliers_match_truth(
    spark: SparkSession,
    landing: Path,
    conformed: ConformedBuild,
) -> None:
    """Every linked pair is a true shared supplier, and every true pair is linked.

    A pair in the output that truth does not have is a false merge. A
    truth pair missing from the output is a miss. Seed 42 has 22 shared
    suppliers and no false merges. Truth is the check, not an input.
    """
    matched = conformed.conformed_suppliers.filter(
        F.col("sap_lifnr").isNotNull() & F.col("oracle_vendor_id").isNotNull()
    ).select("sap_lifnr", "oracle_vendor_id")

    truth = _truth_csv(spark, landing, "suppliers.csv")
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


def test_part_commodities_match_truth(
    spark: SparkSession,
    landing: Path,
    conformed: ConformedBuild,
) -> None:
    """Every conformed commodity is the commodity truth recorded for that part.

    Truth is the check, not an input. A wrong crosswalk row would show
    up here as a part whose commodity does not match ``parts.csv``.
    """
    truth = _truth_csv(spark, landing, "parts.csv")
    compared = conformed.conformed_parts.select("part_id", "commodity").join(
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


def test_inspection_links_match_truth(
    spark: SparkSession,
    landing: Path,
    conformed: ConformedBuild,
) -> None:
    """Every non-null supplier is the true one, and every PO line is the true line.

    A supplier id that is not the inspection's true supplier is a wrong
    link. Null suppliers are the unknown vendor, the quarantined lines,
    and the two unresolved names, so they are not scored. A PO_LINE row
    whose number or line key differs from truth is a wrong line. A
    part reference that mapped to two parts would leave ``part_id``
    null and fail the part comparison. Seed 42 has 0 wrong.
    """
    truth = _truth_inspections(spark, landing)
    compared = conformed.inspection_links.join(truth, "inspection_id", how="left")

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


def test_quarantined_links_are_the_zero_quantity_lines(
    spark: SparkSession,
    landing: Path,
    manifest: dict,
    conformed: ConformedBuild,
) -> None:
    """The six quarantined links are the clean inspections on those lines.

    The manifest keys are ``EBELN/EBELP``. A clean inspection whose true
    line is one of them is a quarantined link, and every quarantined
    link is one of them.
    """
    links = conformed.inspection_links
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
