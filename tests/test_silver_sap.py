"""Tests for silver SAP purchase orders, goods movements, and receipts.

The landing extract (seed 42) is read as bronze. Suppliers, units, and
FX rates are built with the section 4.3 functions, then the silver SAP
builders run. Counts, defect keys, and rule totals are the section 3,
4.4, and 4.5 numbers. The truth files are the ones ``generate`` wrote
beside this landing folder. Pipeline code does not read them.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import NamedTuple

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.dq import rule_results
from lakeview.silver_master import build_sap_suppliers
from lakeview.silver_reference import build_ref_fx_rates, build_ref_uom_conversions
from lakeview.silver_sap import (
    build_sap_goods_movements,
    build_sap_po_lines,
    build_sap_receipts,
    sap_goods_movement_rules,
    sap_po_line_rules,
)

_CLEAN_COLUMNS = [
    "po_number",
    "po_line",
    "lifnr",
    "matnr",
    "plant",
    "po_date",
    "currency",
    "ordered_qty",
    "canonical_uom",
    "unit_price",
    "usd_per_unit",
    "unit_price_usd",
    "promised_date",
    "is_cancelled",
    "_extract_date",
    "_dq_warnings",
]

_QUARANTINE_COLUMNS = [
    *_CLEAN_COLUMNS[:-1],
    "_dq_rule",
    "_dq_reason",
    "_dq_failed_rules",
]

# Join flags the build uses and must not return. Not imported from the
# module: they are an output contract, not part of the public API.
_HELPER_COLUMNS_ABSENT = ("_has_header", "factor", "_supplier_exists")


class SapPoLines(NamedTuple):
    """The built frames plus the unit table the truth tolerance joins."""

    clean: DataFrame
    quarantine: DataFrame
    ref_uom: DataFrame


def _line_keys(df: DataFrame) -> set[str]:
    """``po_number/po_line`` for every row, the manifest's key shape."""
    return {
        f"{row.po_number}/{row.po_line}"
        for row in df.select("po_number", "po_line").collect()
    }


@pytest.fixture(scope="session")
def sap_po_lines(bronze: dict[str, DataFrame]) -> SapPoLines:
    """Build the PO lines once from the seed-42 bronze extract.

    The two frames are cached so each test does not recompute the joins.
    """
    ref_uom = build_ref_uom_conversions(bronze["ref_uom_conversions"])
    clean, quarantine = build_sap_po_lines(
        bronze["sap_ekpo"],
        bronze["sap_ekko"],
        build_sap_suppliers(bronze["sap_lfa1"]),
        ref_uom,
        build_ref_fx_rates(bronze["ref_fx_rates"]),
    )
    clean.cache()
    quarantine.cache()
    clean.count()
    quarantine.count()
    return SapPoLines(clean=clean, quarantine=quarantine, ref_uom=ref_uom)


def test_po_line_counts_and_columns(
    sap_po_lines: SapPoLines, bronze: dict[str, DataFrame]
) -> None:
    """2,274 clean lines, 15 quarantined, and every EKPO row is in one of them.

    The column lists are the section 4.4 outputs. Helper columns used only
    to evaluate the rules are not part of either frame.
    """
    clean = sap_po_lines.clean
    quarantine = sap_po_lines.quarantine

    assert clean.count() == 2274
    assert quarantine.count() == 15
    assert clean.count() + quarantine.count() == 2289
    assert bronze["sap_ekpo"].count() == 2289
    assert clean.columns == _CLEAN_COLUMNS
    assert quarantine.columns == _QUARANTINE_COLUMNS

    dtypes = dict(clean.dtypes)
    assert dtypes["po_number"] == "string"
    assert dtypes["po_line"] == "string"
    assert dtypes["lifnr"] == "string"
    assert dtypes["matnr"] == "string"
    assert dtypes["po_date"] == "date"
    assert dtypes["ordered_qty"] == "double"
    assert dtypes["unit_price"] == "double"
    assert dtypes["usd_per_unit"] == "double"
    assert dtypes["unit_price_usd"] == "double"
    assert dtypes["promised_date"] == "date"
    assert dtypes["is_cancelled"] == "boolean"
    assert dtypes["_extract_date"] == "date"

    lifnr_lengths = [
        row.n for row in clean.select(F.length("lifnr").alias("n")).distinct().collect()
    ]
    matnr_lengths = [
        row.n for row in clean.select(F.length("matnr").alias("n")).distinct().collect()
    ]
    po_line_lengths = [
        row.n
        for row in clean.select(F.length("po_line").alias("n")).distinct().collect()
    ]
    assert lifnr_lengths == [10]
    assert matnr_lengths == [18]
    assert po_line_lengths == [5]


def test_zero_quantity_lines_match_the_manifest(
    sap_po_lines: SapPoLines, manifest: dict
) -> None:
    """Every quarantined line failed the zero-quantity rule, and no other line did.

    The keys are ``EBELN/EBELP``. A cast of the line number to an integer
    would drop the leading zeros and miss the manifest.
    """
    quarantine = sap_po_lines.quarantine
    other_rules = quarantine.filter(F.col("_dq_rule") != F.lit("sap_po_zero_quantity"))

    assert other_rules.count() == 0
    assert _line_keys(quarantine) == set(
        manifest["sources"]["erp_a_sap"]["defects"]["zero_quantity"]["keys"]
    )


def test_missing_promised_dates_match_the_manifest(
    sap_po_lines: SapPoLines, manifest: dict
) -> None:
    """27 clean lines warn for a missing promised date, and those are the planted ones.

    ``00000000`` parses to null and stays in silver. On-time delivery cannot
    use the date, and the spend still counts.
    """
    warned = sap_po_lines.clean.filter(
        F.array_contains(F.col("_dq_warnings"), F.lit("sap_po_missing_promised_date"))
    )

    assert warned.count() == 27
    assert _line_keys(warned) == set(
        manifest["sources"]["erp_a_sap"]["defects"]["null_delivery_date"]["keys"]
    )


def test_unknown_suppliers_match_the_manifest(
    sap_po_lines: SapPoLines, manifest: dict
) -> None:
    """3 clean lines warn for a vendor that is not in LFA1.

    The distinct PO numbers are the orphan headers. The lines stay in
    silver (ADR-018).
    """
    warned = sap_po_lines.clean.filter(
        F.array_contains(F.col("_dq_warnings"), F.lit("sap_po_unknown_supplier"))
    )
    po_numbers = {row.po_number for row in warned.select("po_number").distinct().collect()}

    assert warned.count() == 3
    assert po_numbers == set(
        manifest["sources"]["erp_a_sap"]["defects"]["orphan_vendor_po"]["keys"]
    )


def test_rule_results_match_the_spec(sap_po_lines: SapPoLines) -> None:
    """One audit row per rule, with the section 4.4 fail counts in rule order."""
    results = rule_results(
        sap_po_lines.clean,
        sap_po_lines.quarantine,
        "sap_po_lines",
        sap_po_line_rules(),
    )
    rows = results.collect()

    assert [(row.rule_name, row.failed_rows) for row in rows] == [
        ("sap_po_missing_header", 0),
        ("sap_po_unknown_uom", 0),
        ("sap_po_zero_quantity", 15),
        ("sap_po_missing_fx_rate", 0),
        ("sap_po_invalid_price", 0),
        ("sap_po_missing_promised_date", 27),
        ("sap_po_unknown_supplier", 3),
    ]
    assert [row.severity for row in rows] == [
        "REJECT",
        "REJECT",
        "REJECT",
        "REJECT",
        "REJECT",
        "WARN",
        "WARN",
    ]


def test_clean_lines_match_truth_within_source_precision(
    spark: SparkSession,
    landing: Path,
    bronze: dict[str, DataFrame],
    sap_po_lines: SapPoLines,
) -> None:
    """Every clean line matches truth within the rounding bound from ADR-020.

    ``MENGE`` is stored to three decimals, so the quantity can move by half
    a thousandth of a source unit, which is ``0.0005 × factor`` in canonical
    units. ``NETPR`` is stored to two decimals per ``PEINH`` source units, so
    the unit price can move by ``0.005 / (PEINH × factor)``. The extra
    ``1e-9`` covers binary float. The factor and ``PEINH`` are read back
    from the unit table and bronze: silver does not keep them.

    Truth is matched on system A, ``source_po_number`` = ``po_number``, and
    ``lpad(line_no * 10, 5, '0')`` = ``po_line``.
    """
    truth_path = landing.parent / "_truth" / "po_lines.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(truth_uri)
    )
    truth_lines = truth.filter(F.col("system") == F.lit("A")).select(
        F.col("source_po_number"),
        F.lpad(
            (F.col("line_no").cast("int") * F.lit(10)).cast("string"),
            5,
            "0",
        ).alias("po_line"),
        F.col("qty").cast("double").alias("truth_qty"),
        F.col("unit_price").cast("double").alias("truth_price"),
    )
    sap_units = sap_po_lines.ref_uom.filter(F.col("source_system") == F.lit("SAP"))
    matched = (
        sap_po_lines.clean.alias("c")
        .join(
            bronze["sap_ekpo"].alias("ekpo"),
            (F.col("c.po_number") == F.col("ekpo.ebeln"))
            & (F.col("c.po_line") == F.col("ekpo.ebelp")),
            how="inner",
        )
        .join(
            sap_units.alias("uom"),
            F.col("ekpo.meins") == F.col("uom.source_uom"),
            how="inner",
        )
        .join(
            truth_lines.alias("t"),
            (F.col("c.po_number") == F.col("t.source_po_number"))
            & (F.col("c.po_line") == F.col("t.po_line")),
            how="inner",
        )
        .select(
            F.col("c.ordered_qty").alias("ordered_qty"),
            F.col("c.unit_price").alias("unit_price"),
            F.col("t.truth_qty").alias("truth_qty"),
            F.col("t.truth_price").alias("truth_price"),
            F.col("uom.multiply_by").alias("factor"),
            F.col("ekpo.peinh").cast("double").alias("peinh"),
        )
    )
    qty_within = F.abs(F.col("ordered_qty") - F.col("truth_qty")) <= (
        F.lit(0.0005) * F.col("factor")
    )
    price_within = F.abs(F.col("unit_price") - F.col("truth_price")) <= (
        F.lit(0.005) / (F.col("peinh") * F.col("factor")) + F.lit(1e-9)
    )
    within = matched.filter(qty_within & price_within)

    assert matched.count() == sap_po_lines.clean.count()
    assert within.count() == sap_po_lines.clean.count()


def test_peinh_price_is_per_price_unit(spark: SparkSession) -> None:
    """NETPR 47.37 for PEINH 100 is 0.4737 per piece, not 47.37.

    MENGE 8400 ST stays 8400 EA because the ST factor is 1. Dividing only
    by the factor would leave the price per hundred pieces. The USD rate
    on this row is 2, so the USD price is twice the PO-currency price.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    ekpo = spark.createDataFrame(
        [
            (
                "4500000001",
                "00010",
                "000000000000100011",
                "1000",
                "8400.000",
                "ST",
                "47.37",
                "100",
                "20250626",
                "",
                date(2026, 11, 20),
            )
        ],
        [
            "ebeln",
            "ebelp",
            "matnr",
            "werks",
            "menge",
            "meins",
            "netpr",
            "peinh",
            "eindt",
            "loekz",
            "_extract_date",
        ],
    )
    ekko = spark.createDataFrame(
        [("4500000001", "0000100027", "20250530", "USD")],
        ["ebeln", "lifnr", "bedat", "waers"],
    )
    suppliers = spark.createDataFrame([("0000100027",)], ["lifnr"])
    ref_uom = spark.createDataFrame(
        [("SAP", "ST", "EA", 1.0)],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )
    ref_fx = spark.createDataFrame(
        [("2025-05", "USD", 2.0)],
        ["rate_month", "currency", "usd_per_unit"],
    )

    clean, quarantine = build_sap_po_lines(ekpo, ekko, suppliers, ref_uom, ref_fx)
    row = clean.collect()[0]

    assert quarantine.count() == 0
    assert row.po_line == "00010"
    assert row.ordered_qty == pytest.approx(8400)
    assert row.unit_price == pytest.approx(0.4737)
    assert row.unit_price_usd == pytest.approx(0.9474)
    assert row.canonical_uom == "EA"
    assert row.po_date == date(2025, 5, 30)
    assert row.is_cancelled is False
    assert set(_HELPER_COLUMNS_ABSENT).isdisjoint(clean.columns)


def _one_priced_line(
    spark: SparkSession, netpr: str, peinh: str
) -> tuple[DataFrame, DataFrame]:
    """One EKPO line whose header, unit, quantity, and FX rate all match.

    Only ``netpr`` and ``peinh`` vary, so the price rule is the only
    REJECT that can fire. Bronze stores both as text.
    """
    ekpo = spark.createDataFrame(
        [
            (
                "4500000001",
                "00010",
                "000000000000100011",
                "1000",
                "8400.000",
                "ST",
                netpr,
                peinh,
                "20250626",
                "",
                date(2026, 11, 20),
            )
        ],
        [
            "ebeln",
            "ebelp",
            "matnr",
            "werks",
            "menge",
            "meins",
            "netpr",
            "peinh",
            "eindt",
            "loekz",
            "_extract_date",
        ],
    )
    ekko = spark.createDataFrame(
        [("4500000001", "0000100027", "20250530", "USD")],
        ["ebeln", "lifnr", "bedat", "waers"],
    )
    suppliers = spark.createDataFrame([("0000100027",)], ["lifnr"])
    ref_uom = spark.createDataFrame(
        [("SAP", "ST", "EA", 1.0)],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )
    ref_fx = spark.createDataFrame(
        [("2025-05", "USD", 2.0)],
        ["rate_month", "currency", "usd_per_unit"],
    )
    return build_sap_po_lines(ekpo, ekko, suppliers, ref_uom, ref_fx)


def test_zero_peinh_is_quarantined(spark: SparkSession) -> None:
    """PEINH 0 is a rejected price. The build does not raise.

    ANSI mode raises DIVIDE_BY_ZERO on a plain division by zero, which
    would fail every line in the job. try_divide returns null, and
    sap_po_invalid_price quarantines that one line (ADR-020).
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    clean, quarantine = _one_priced_line(spark, netpr="47.37", peinh="0")
    row = quarantine.collect()[0]

    assert clean.count() == 0
    assert quarantine.count() == 1
    assert row._dq_rule == "sap_po_invalid_price"


def test_blank_netpr_is_quarantined(spark: SparkSession) -> None:
    """A blank NETPR parses to null and is rejected as an invalid price.

    The same rule covers a zero price unit and a missing price. The line
    is otherwise complete, so no earlier REJECT takes the row.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    clean, quarantine = _one_priced_line(spark, netpr="", peinh="100")
    row = quarantine.collect()[0]

    assert clean.count() == 0
    assert quarantine.count() == 1
    assert row._dq_rule == "sap_po_invalid_price"


def test_zero_uom_factor_is_quarantined(spark: SparkSession) -> None:
    """A factor of 0 is an unknown unit. The build does not raise.

    ANSI mode raises DIVIDE_BY_ZERO on a plain division by zero, which
    would fail every line in the job. try_divide returns null instead.
    The bad factor is the cause, so the unit rule is ``_dq_rule``. The
    canonical quantity is 0 and the price is null, so the quantity and
    price rules fail too and are listed with it. The header, the vendor,
    and the May USD rate all match, so those rules do not.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    ekpo = spark.createDataFrame(
        [
            (
                "4500000001",
                "00010",
                "000000000000100011",
                "1000",
                "8400.000",
                "ST",
                "47.37",
                "100",
                "20250626",
                "",
                date(2026, 11, 20),
            )
        ],
        [
            "ebeln",
            "ebelp",
            "matnr",
            "werks",
            "menge",
            "meins",
            "netpr",
            "peinh",
            "eindt",
            "loekz",
            "_extract_date",
        ],
    )
    ekko = spark.createDataFrame(
        [("4500000001", "0000100027", "20250530", "USD")],
        ["ebeln", "lifnr", "bedat", "waers"],
    )
    suppliers = spark.createDataFrame([("0000100027",)], ["lifnr"])
    ref_uom = spark.createDataFrame(
        [("SAP", "ST", "EA", 0.0)],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )
    ref_fx = spark.createDataFrame(
        [("2025-05", "USD", 2.0)],
        ["rate_month", "currency", "usd_per_unit"],
    )

    clean, quarantine = build_sap_po_lines(ekpo, ekko, suppliers, ref_uom, ref_fx)
    row = quarantine.collect()[0]

    assert clean.count() == 0
    assert quarantine.count() == 1
    assert row._dq_rule == "sap_po_unknown_uom"
    assert list(row._dq_failed_rules) == [
        "sap_po_unknown_uom",
        "sap_po_zero_quantity",
        "sap_po_invalid_price",
    ]
    assert row.unit_price is None
    assert row.ordered_qty == pytest.approx(0)


_MOVEMENT_CLEAN_COLUMNS = [
    "material_doc",
    "doc_year",
    "doc_line",
    "movement_type",
    "movement_category",
    "po_number",
    "po_line",
    "matnr",
    "plant",
    "quantity",
    "canonical_uom",
    "posting_date",
    "_extract_date",
    "_dq_warnings",
]

_MOVEMENT_QUARANTINE_COLUMNS = [
    *_MOVEMENT_CLEAN_COLUMNS[:-1],
    "_dq_rule",
    "_dq_reason",
    "_dq_failed_rules",
]

_RECEIPT_COLUMNS = [
    "po_number",
    "po_line",
    "receipt_date",
    "net_quantity",
    "_extract_date",
]


class SapGoods(NamedTuple):
    """Clean movements, the rows removed, and the receipts netted from the clean set."""

    clean: DataFrame
    quarantine: DataFrame
    receipts: DataFrame


@pytest.fixture(scope="session")
def sap_goods(bronze: dict[str, DataFrame]) -> SapGoods:
    """Build movements and receipts once from the seed-42 bronze extract.

    The frames are cached so each test does not recompute the join or the net.
    """
    clean, quarantine = build_sap_goods_movements(
        bronze["sap_mseg"],
        build_ref_uom_conversions(bronze["ref_uom_conversions"]),
    )
    receipts = build_sap_receipts(clean)
    clean.cache()
    quarantine.cache()
    receipts.cache()
    clean.count()
    quarantine.count()
    receipts.count()
    return SapGoods(clean=clean, quarantine=quarantine, receipts=receipts)


def test_goods_movement_counts_and_columns(
    sap_goods: SapGoods, bronze: dict[str, DataFrame]
) -> None:
    """2,423 clean movement lines, 36 quarantined, and every MSEG row is in one of them.

    The column lists are the section 4.5 outputs plus the data-quality
    fields ``apply_rules`` adds. The source-file column used only to order
    duplicates, and the unit factor, are not part of either frame.
    """
    clean = sap_goods.clean
    quarantine = sap_goods.quarantine

    assert clean.count() == 2423
    assert quarantine.count() == 36
    assert clean.count() + quarantine.count() == 2459
    assert bronze["sap_mseg"].count() == 2459
    assert clean.columns == _MOVEMENT_CLEAN_COLUMNS
    assert quarantine.columns == _MOVEMENT_QUARANTINE_COLUMNS
    assert "factor" not in clean.columns
    assert "_source_file" not in clean.columns

    dtypes = dict(clean.dtypes)
    assert dtypes["material_doc"] == "string"
    assert dtypes["doc_year"] == "string"
    assert dtypes["doc_line"] == "string"
    assert dtypes["po_number"] == "string"
    assert dtypes["po_line"] == "string"
    assert dtypes["matnr"] == "string"
    assert dtypes["quantity"] == "double"
    assert dtypes["posting_date"] == "date"
    assert dtypes["_extract_date"] == "date"

    doc_line_lengths = [
        row.n
        for row in clean.select(F.length("doc_line").alias("n")).distinct().collect()
    ]
    assert doc_line_lengths == [4]


def test_duplicate_material_docs_match_the_manifest(
    sap_goods: SapGoods, manifest: dict
) -> None:
    """Every quarantined movement is one of the planted duplicate documents.

    The manifest lists ``MBLNR``. A numeric cast would not change these
    particular numbers, and the comparison stays on the text key anyway.
    """
    quarantined = {
        row.material_doc
        for row in sap_goods.quarantine.select("material_doc").collect()
    }

    assert quarantined == set(
        manifest["sources"]["erp_a_sap"]["defects"]["duplicate_goods_movements"]["keys"]
    )


def test_movement_category_counts(sap_goods: SapGoods) -> None:
    """The clean lines are receipts, reversals, and returns, and nothing else.

    2,325 + 42 + 56 = 2,423. A return stays a return here. Netting it out
    of the delivered quantity happens only in receipts, and only for
    reversals (ADR-012).
    """
    counts = {
        row.movement_category: row.n
        for row in sap_goods.clean.groupBy("movement_category")
        .count()
        .select("movement_category", F.col("count").alias("n"))
        .collect()
    }

    assert counts == {
        "RECEIPT": 2325,
        "RECEIPT_REVERSAL": 42,
        "RETURN_TO_VENDOR": 56,
    }


def test_goods_movement_rule_results(sap_goods: SapGoods) -> None:
    """The three movement rules fail nothing. The 36 duplicates are their own rule.

    ``sap_mseg_duplicate_row`` is not a :class:`Rule`. ``split_duplicates``
    writes it, so the audit names it in ``extra_rule_names``.
    """
    results = rule_results(
        sap_goods.clean,
        sap_goods.quarantine,
        "sap_goods_movements",
        sap_goods_movement_rules(),
        extra_rule_names=["sap_mseg_duplicate_row"],
    )
    rows = results.collect()

    assert [(row.rule_name, row.severity, row.failed_rows) for row in rows] == [
        ("sap_mseg_unknown_movement_type", "REJECT", 0),
        ("sap_mseg_unknown_uom", "REJECT", 0),
        ("sap_mseg_missing_posting_date", "REJECT", 0),
        ("sap_mseg_duplicate_row", "REJECT", 36),
    ]


def test_receipts_match_truth(
    spark: SparkSession, landing: Path, sap_goods: SapGoods
) -> None:
    """2,283 receipts match truth for system A, with no row left on either side.

    Truth ``po_id`` ``A-000123`` is SAP ``4500000123`` (4500000000 + 123).
    Truth ``line_no`` 1 is SAP ``00010`` (``lpad(line_no * 10, 5, '0')``).
    The quantity may differ by up to 0.01 because ``MENGE`` is stored to
    three decimals and then multiplied back by the unit factor. A full
    outer join reports a truth row with no receipt, a receipt with no
    truth row, or a quantity outside that bound.
    """
    truth_path = landing.parent / "_truth" / "receipts.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(truth_uri)
    )
    po_number = (
        F.lit(4500000000).cast("long")
        + F.split(F.col("po_id"), "-").getItem(1).cast("long")
    ).cast("string")
    truth_lines = truth.filter(F.col("system") == F.lit("A")).select(
        po_number.alias("po_number"),
        F.lpad(
            (F.col("line_no").cast("int") * F.lit(10)).cast("string"),
            5,
            "0",
        ).alias("po_line"),
        F.to_date(F.col("receipt_date")).alias("receipt_date"),
        F.col("qty").cast("double").alias("truth_qty"),
    )
    silver = sap_goods.receipts.select(
        F.col("po_number").alias("s_po"),
        F.col("po_line").alias("s_line"),
        F.col("receipt_date").alias("s_date"),
        F.col("net_quantity").alias("s_qty"),
    )
    truth_keys = truth_lines.select(
        F.col("po_number").alias("t_po"),
        F.col("po_line").alias("t_line"),
        F.col("receipt_date").alias("t_date"),
        F.col("truth_qty").alias("t_qty"),
    )
    joined = silver.join(
        truth_keys,
        (F.col("s_po") == F.col("t_po"))
        & (F.col("s_line") == F.col("t_line"))
        & (F.col("s_date") == F.col("t_date")),
        how="full_outer",
    )
    # ``|`` binds tighter than ``>``, so the quantity comparison is grouped.
    mismatch = joined.filter(
        F.col("s_po").isNull()
        | F.col("t_po").isNull()
        | (F.abs(F.col("s_qty") - F.col("t_qty")) > F.lit(0.01))
    )

    assert sap_goods.receipts.count() == 2283
    assert sap_goods.receipts.columns == _RECEIPT_COLUMNS
    assert joined.count() == 2283
    assert mismatch.count() == 0


def _receipt_movements(
    spark: SparkSession,
    rows: list[tuple[str, str, date, str, float]],
) -> DataFrame:
    """A few clean movement lines, the columns receipts group and sum.

    ``_extract_date`` is one date on every row. Receipts group by it.
    These cases are about the quantity net, not about a second extract.
    """
    movements = spark.createDataFrame(
        rows,
        ["po_number", "po_line", "posting_date", "movement_category", "quantity"],
    )
    return movements.withColumn("_extract_date", F.lit(date(2026, 11, 20)))


def test_reversal_and_repost_leaves_one_receipt(spark: SparkSession) -> None:
    """101 of 10, 102 of 10, and 101 of 10 on the same day net to one receipt of 10.

    The reversal cancels the first receipt. The second receipt is what
    was delivered.
    """
    movements = _receipt_movements(
        spark,
        [
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT", 10.0),
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT_REVERSAL", 10.0),
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT", 10.0),
        ],
    )

    rows = build_sap_receipts(movements).collect()

    assert len(rows) == 1
    assert rows[0].po_number == "4500000123"
    assert rows[0].po_line == "00010"
    assert rows[0].receipt_date == date(2025, 6, 6)
    assert rows[0].net_quantity == pytest.approx(10)


def test_fully_reversed_receipt_is_omitted(spark: SparkSession) -> None:
    """101 of 10 and 102 of 10 on the same day leave no receipt row.

    The day nets to zero: the goods were reversed and not received again.
    """
    movements = _receipt_movements(
        spark,
        [
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT", 10.0),
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT_REVERSAL", 10.0),
        ],
    )

    assert build_sap_receipts(movements).count() == 0


def test_return_to_vendor_is_not_subtracted(spark: SparkSession) -> None:
    """101 of 10 and 122 of 3 on the same day is a receipt of 10.

    The return stays out of the net. It is a quality event, not a change
    to the delivered quantity (ADR-012).
    """
    movements = _receipt_movements(
        spark,
        [
            ("4500000123", "00010", date(2025, 6, 6), "RECEIPT", 10.0),
            ("4500000123", "00010", date(2025, 6, 6), "RETURN_TO_VENDOR", 3.0),
        ],
    )

    rows = build_sap_receipts(movements).collect()

    assert len(rows) == 1
    assert rows[0].net_quantity == pytest.approx(10)


def test_goods_movement_rules_on_a_small_frame(spark: SparkSession) -> None:
    """Duplicates, the three rejects, and the unit factor, on rows built by hand.

    The two copies of document 5000000001 differ. ``a.csv`` sorts before
    ``b.csv``, so the quantity of 10 is kept and the quantity of 4 is the
    duplicate. An Oracle ``ST`` row with a different factor is in the unit
    table; matching it would invent a second line and fail the counts.
    ``KG`` uses the table's 2.20462, not a factor written in the transform.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    extract = date(2026, 11, 20)
    mseg = spark.createDataFrame(
        [
            (
                "5000000001", "2025", "0001", "101", "4500000123", "00010",
                "000000000000100011", "1000", "10.000", "ST", "20250606",
                extract, "a.csv",
            ),
            (
                "5000000001", "2025", "0001", "101", "4500000123", "00010",
                "000000000000100011", "1000", "4.000", "ST", "20250606",
                extract, "b.csv",
            ),
            (
                "5000000002", "2025", "0001", "102", "4500000123", "00020",
                "000000000000100011", "1000", "3.000", "KG", "20250607",
                extract, "a.csv",
            ),
            (
                "5000000003", "2025", "0001", "122", "4500000123", "00030",
                "000000000000100011", "1000", "1.000", "M", "20250608",
                extract, "a.csv",
            ),
            (
                "5000000004", "2025", "0001", "999", "4500000123", "00010",
                "000000000000100011", "1000", "1.000", "ST", "20250606",
                extract, "a.csv",
            ),
            (
                "5000000005", "2025", "0001", "101", "4500000123", "00010",
                "000000000000100011", "1000", "1.000", "ZZ", "20250606",
                extract, "a.csv",
            ),
            (
                "5000000006", "2025", "0001", "101", "4500000123", "00010",
                "000000000000100011", "1000", "1.000", "ST", "00000000",
                extract, "a.csv",
            ),
        ],
        [
            "mblnr", "mjahr", "zeile", "bwart", "ebeln", "ebelp", "matnr",
            "werks", "menge", "meins", "budat", "_extract_date", "_source_file",
        ],
    )
    ref_uom = spark.createDataFrame(
        [
            ("SAP", "ST", "EA", 1.0),
            ("SAP", "KG", "LB", 2.20462),
            ("SAP", "M", "FT", 3.28084),
            ("ORACLE", "ST", "EA", 99.0),
        ],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )

    clean, quarantine = build_sap_goods_movements(mseg, ref_uom)
    kept = {row.material_doc: row for row in clean.collect()}
    rejected = {row.material_doc: row for row in quarantine.collect()}

    assert clean.count() + quarantine.count() == 7
    assert kept["5000000001"].quantity == pytest.approx(10)
    assert kept["5000000001"].movement_category == "RECEIPT"
    assert kept["5000000001"].po_line == "00010"
    assert kept["5000000001"].doc_line == "0001"
    assert len(kept["5000000001"].matnr) == 18
    assert kept["5000000002"].movement_category == "RECEIPT_REVERSAL"
    assert kept["5000000002"].quantity == pytest.approx(3 * 2.20462)
    assert kept["5000000002"].canonical_uom == "LB"
    assert kept["5000000003"].movement_category == "RETURN_TO_VENDOR"
    assert kept["5000000003"].quantity == pytest.approx(3.28084)
    assert kept["5000000003"].canonical_uom == "FT"
    assert rejected["5000000001"]._dq_rule == "sap_mseg_duplicate_row"
    assert rejected["5000000001"].quantity == pytest.approx(4)
    assert rejected["5000000004"]._dq_rule == "sap_mseg_unknown_movement_type"
    assert rejected["5000000004"].movement_category is None
    assert rejected["5000000005"]._dq_rule == "sap_mseg_unknown_uom"
    assert rejected["5000000006"]._dq_rule == "sap_mseg_missing_posting_date"
    assert rejected["5000000006"].posting_date is None
    assert set(clean.columns).isdisjoint({"factor", "_source_file"})
