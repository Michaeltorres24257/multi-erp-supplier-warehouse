"""Tests for silver Oracle purchase-order lines and receipts.

The landing extract (seed 42) is read as bronze. Units and FX rates are
built with the section 4.3 functions, then the silver Oracle builders
run. Counts, superseded headers, receipt defects, and rule totals are
the section 3, 4.6, and 4.7 numbers. The truth file is the one
``generate`` wrote beside this landing folder. Pipeline code does not
read it.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import NamedTuple

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from lakeview.dq import rule_results
from lakeview.silver_oracle import (
    build_oracle_po_lines,
    build_oracle_receiving_transactions,
    oracle_po_line_rules,
    oracle_receiving_rules,
)
from lakeview.silver_reference import build_ref_fx_rates, build_ref_uom_conversions

_CLEAN_COLUMNS = [
    "po_header_id",
    "po_number",
    "po_line_id",
    "line_number",
    "vendor_id",
    "item_id",
    "po_date",
    "currency",
    "ordered_qty",
    "canonical_uom",
    "unit_price",
    "usd_per_unit",
    "unit_price_usd",
    "promised_date",
    "is_cancelled",
    "authorization_status",
    "_extract_date",
    "_dq_warnings",
]

_QUARANTINE_COLUMNS = [
    *_CLEAN_COLUMNS[:-1],
    "_dq_rule",
    "_dq_reason",
    "_dq_failed_rules",
]

# Sort keys and the unit factor. Not part of either returned frame.
_HELPERS_ABSENT = ("factor", "_source_file", "last_update_date")

_LINE_SCHEMA = StructType(
    [
        StructField("PO_LINE_ID", LongType()),
        StructField("LINE_NUM", IntegerType()),
        StructField("ITEM_ID", LongType()),
        StructField("QUANTITY", DoubleType()),
        StructField("UNIT_MEAS_LOOKUP_CODE", StringType()),
        StructField("UNIT_PRICE", DoubleType()),
        StructField("PROMISED_DATE", StringType()),
        StructField("CANCEL_FLAG", StringType()),
    ]
)

_ORDER_SCHEMA = StructType(
    [
        StructField("po_header_id", LongType()),
        StructField("segment1", StringType()),
        StructField("vendor_id", LongType()),
        StructField("currency_code", StringType()),
        StructField("authorization_status", StringType()),
        StructField("creation_date", StringType()),
        StructField("last_update_date", StringType()),
        StructField("lines", ArrayType(_LINE_SCHEMA)),
        StructField("_source_file", StringType()),
        StructField("_extract_date", DateType()),
    ]
)


class OraclePoLines(NamedTuple):
    """The built frames for the seed-42 extract."""

    clean: DataFrame
    quarantine: DataFrame


_RCV_CLEAN_COLUMNS = [
    "transaction_id",
    "transaction_type",
    "po_header_id",
    "po_line_id",
    "quantity",
    "canonical_uom",
    "transaction_date",
    "_extract_date",
    "_dq_warnings",
]

_RCV_QUARANTINE_COLUMNS = [
    *_RCV_CLEAN_COLUMNS[:-1],
    "_dq_rule",
    "_dq_reason",
    "_dq_failed_rules",
]

# The order date, the match flag, and the unit factor. Not part of either
# returned frame. The receipt's own unit name is not a silver column either.
_RCV_HELPERS_ABSENT = ("factor", "po_date", "_has_po_line", "unit_of_measure")

_RCV_SCHEMA = StructType(
    [
        StructField("transaction_id", LongType()),
        StructField("transaction_type", StringType()),
        StructField("po_header_id", LongType()),
        StructField("po_line_id", LongType()),
        StructField("quantity", DoubleType()),
        StructField("unit_of_measure", StringType()),
        StructField("transaction_date", StringType()),
        StructField("_extract_date", DateType()),
    ]
)


class OracleReceiving(NamedTuple):
    """The built receipt frames for the seed-42 extract."""

    clean: DataFrame
    quarantine: DataFrame


def _orders(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    """A few bronze PO versions. Nested line fields stay UPPER_CASE."""
    return spark.createDataFrame(rows, _ORDER_SCHEMA)


def _line(
    po_line_id: int,
    quantity: float,
    unit_price: float = 10.0,
    unit_code: str = "Each",
) -> tuple:
    """One nested line. ``LINE_NUM`` 1, not cancelled, promised mid-June."""
    return (
        po_line_id,
        1,
        2001,
        quantity,
        unit_code,
        unit_price,
        "2025-06-15T00:00:00-06:00",
        "N",
    )


def _header(
    quantity: float,
    last_update: str,
    status: str,
    source_file: str,
    unit_price: float = 10.0,
) -> tuple:
    """One PO version. The older call site is listed first on purpose."""
    return (
        50001,
        "700001",
        1001,
        "USD",
        status,
        "2025-05-29T22:30:00-06:00",
        last_update,
        [_line(500011, quantity, unit_price=unit_price)],
        source_file,
        date(2026, 11, 20),
    )


def _refs(
    spark: SparkSession, factor: float, usd_per_unit: float
) -> tuple[DataFrame, DataFrame]:
    """Unit and FX rows for a hand-built PO.

    The SAP ``Each`` row uses a different factor. Matching it would
    invent a second line. ``Ea`` is the item code, not the name on the
    PO, so it must not match ``Each``.
    """
    ref_uom = spark.createDataFrame(
        [
            ("ORACLE", "Each", "EA", factor),
            ("ORACLE", "Ea", "EA", 50.0),
            ("SAP", "Each", "EA", 99.0),
        ],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )
    ref_fx = spark.createDataFrame(
        [("2025-05", "USD", usd_per_unit)],
        ["rate_month", "currency", "usd_per_unit"],
    )
    return ref_uom, ref_fx


@pytest.fixture(scope="session")
def oracle_po_lines(bronze: dict[str, DataFrame]) -> OraclePoLines:
    """Build the PO lines once from the seed-42 bronze extract.

    The two frames are cached so each test does not recompute the joins.
    """
    clean, quarantine = build_oracle_po_lines(
        bronze["oracle_purchase_orders"],
        build_ref_uom_conversions(bronze["ref_uom_conversions"]),
        build_ref_fx_rates(bronze["ref_fx_rates"]),
    )
    clean.cache()
    quarantine.cache()
    clean.count()
    quarantine.count()
    return OraclePoLines(clean=clean, quarantine=quarantine)


@pytest.fixture(scope="session")
def oracle_receiving(
    bronze: dict[str, DataFrame], oracle_po_lines: OraclePoLines
) -> OracleReceiving:
    """Build the receipts once from the seed-42 bronze extract.

    The PO side is the clean silver lines, so a superseded version cannot
    supply the order date. The frames are cached so each test does not
    recompute the joins.
    """
    clean, quarantine = build_oracle_receiving_transactions(
        bronze["oracle_rcv_transactions"],
        oracle_po_lines.clean,
        build_ref_uom_conversions(bronze["ref_uom_conversions"]),
    )
    clean.cache()
    quarantine.cache()
    clean.count()
    quarantine.count()
    return OracleReceiving(clean=clean, quarantine=quarantine)


def test_exploded_lines_are_conserved(
    oracle_po_lines: OraclePoLines, bronze: dict[str, DataFrame]
) -> None:
    """1,736 exploded lines, 1,664 clean, 72 quarantined, and nothing left over.

    The column lists are the section 4.6 outputs plus the data-quality
    fields ``apply_rules`` adds. The update timestamp, the source file,
    and the unit factor are not part of either frame.
    """
    clean = oracle_po_lines.clean
    quarantine = oracle_po_lines.quarantine
    exploded = bronze["oracle_purchase_orders"].select(F.explode("lines"))

    assert exploded.count() == 1736
    assert clean.count() == 1664
    assert quarantine.count() == 72
    assert clean.count() + quarantine.count() == exploded.count()
    assert clean.columns == _CLEAN_COLUMNS
    assert quarantine.columns == _QUARANTINE_COLUMNS
    assert set(_HELPERS_ABSENT).isdisjoint(clean.columns)
    assert set(_HELPERS_ABSENT).isdisjoint(quarantine.columns)

    dtypes = dict(clean.dtypes)
    assert dtypes["po_header_id"] == "bigint"
    assert dtypes["po_number"] == "string"
    assert dtypes["po_line_id"] == "bigint"
    assert dtypes["line_number"] == "int"
    assert dtypes["vendor_id"] == "bigint"
    assert dtypes["item_id"] == "bigint"
    assert dtypes["po_date"] == "date"
    assert dtypes["ordered_qty"] == "double"
    assert dtypes["unit_price"] == "double"
    assert dtypes["usd_per_unit"] == "double"
    assert dtypes["unit_price_usd"] == "double"
    assert dtypes["promised_date"] == "date"
    assert dtypes["is_cancelled"] == "boolean"
    assert dtypes["authorization_status"] == "string"
    assert dtypes["_extract_date"] == "date"


def test_superseded_headers_match_the_manifest(
    oracle_po_lines: OraclePoLines, manifest: dict
) -> None:
    """The quarantined lines are the 26 planted older PO versions.

    The manifest lists ``PO_HEADER_ID``. Several lines of one header share
    that id, so the row count is 72 and the distinct id count is 26.
    """
    quarantined = {
        row.po_header_id
        for row in oracle_po_lines.quarantine.select("po_header_id").distinct().collect()
    }

    assert quarantined == set(
        manifest["sources"]["erp_b_oracle"]["defects"]["po_multiple_versions"]["keys"]
    )
    assert len(quarantined) == 26


def test_quarantine_is_the_in_process_versions(oracle_po_lines: OraclePoLines) -> None:
    """Every older version is IN PROCESS, and no kept line still is.

    The generator marks the earlier export IN PROCESS and the later one
    APPROVED. A null status would not equal IN PROCESS, so the quarantine
    count has to match the status count, not a filter of the other values.
    """
    quarantine = oracle_po_lines.quarantine
    in_process = F.col("authorization_status") == F.lit("IN PROCESS")

    assert quarantine.filter(in_process).count() == quarantine.count()
    assert oracle_po_lines.clean.filter(in_process).count() == 0


def test_clean_lines_match_truth(
    spark: SparkSession, landing: Path, oracle_po_lines: OraclePoLines
) -> None:
    """1,664 clean lines match truth for system B, with no row left on either side.

    Truth ``source_po_number`` is Oracle ``SEGMENT1`` (``po_number``).
    Truth ``line_no`` is ``LINE_NUM`` (``line_number``). The quantity is
    the canonical quantity. Oracle factors in this extract are 1, and the
    source quantity is a whole number, so the two quantities are equal.
    A full outer join reports a truth row with no line, a line with no
    truth row, or a quantity that differs.
    """
    truth_path = landing.parent / "_truth" / "po_lines.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(truth_uri)
    )
    truth_lines = truth.filter(F.col("system") == F.lit("B")).select(
        F.col("source_po_number").alias("t_po"),
        F.col("line_no").cast("int").alias("t_line"),
        F.col("qty").cast("double").alias("t_qty"),
    )
    silver = oracle_po_lines.clean.select(
        F.col("po_number").alias("s_po"),
        F.col("line_number").alias("s_line"),
        F.col("ordered_qty").alias("s_qty"),
    )
    joined = silver.join(
        truth_lines,
        (F.col("s_po") == F.col("t_po")) & (F.col("s_line") == F.col("t_line")),
        how="full_outer",
    )
    # ``eqNullSafe`` treats two nulls as equal, so a null quantity does not
    # hide from the mismatch count. ``~`` binds tighter than ``|``, so that
    # comparison stays one term.
    mismatch = joined.filter(
        F.col("s_po").isNull()
        | F.col("t_po").isNull()
        | ~F.col("s_qty").eqNullSafe(F.col("t_qty"))
    )

    assert oracle_po_lines.clean.count() == 1664
    assert truth_lines.count() == 1664
    assert joined.count() == 1664
    assert mismatch.count() == 0


def test_rule_results_match_the_spec(oracle_po_lines: OraclePoLines) -> None:
    """The four line rules fail nothing. The 72 old versions are their own rule.

    ``oracle_po_superseded_version`` is not a :class:`Rule`.
    ``split_duplicates`` writes it, so the audit names it in
    ``extra_rule_names``.
    """
    results = rule_results(
        oracle_po_lines.clean,
        oracle_po_lines.quarantine,
        "oracle_po_lines",
        oracle_po_line_rules(),
        extra_rule_names=["oracle_po_superseded_version"],
    )
    rows = results.collect()

    assert [(row.rule_name, row.severity, row.failed_rows) for row in rows] == [
        ("oracle_po_unknown_uom", "REJECT", 0),
        ("oracle_po_zero_quantity", "REJECT", 0),
        ("oracle_po_missing_fx_rate", "REJECT", 0),
        ("oracle_po_invalid_price", "REJECT", 0),
        ("oracle_po_superseded_version", "REJECT", 72),
    ]


def test_newer_version_is_kept_when_it_is_not_first(spark: SparkSession) -> None:
    """The later last_update_date wins even when that row is read second.

    The older version is first in the frame and its file name sorts first
    (``a.csv`` before ``b.csv``). Either of those orders would keep the
    quantity of 5. The newer timestamp is what keeps the quantity of 12.
    The creation timestamp is 22:30 at offset -06:00, and the PO date stays
    May 29: a UTC conversion would make it May 30. The USD rate on this
    row is 2, so the USD price is twice the PO-currency price.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    orders = _orders(
        spark,
        [
            _header(
                quantity=5.0,
                last_update="2025-05-28T10:00:00-06:00",
                status="IN PROCESS",
                source_file="a.csv",
            ),
            _header(
                quantity=12.0,
                last_update="2025-05-29T15:00:00-06:00",
                status="APPROVED",
                source_file="b.csv",
            ),
        ],
    )
    ref_uom, ref_fx = _refs(spark, factor=1.0, usd_per_unit=2.0)

    clean, quarantine = build_oracle_po_lines(orders, ref_uom, ref_fx)
    kept = clean.collect()[0]
    old = quarantine.collect()[0]

    assert clean.count() == 1
    assert quarantine.count() == 1
    assert kept.ordered_qty == pytest.approx(12)
    assert kept.authorization_status == "APPROVED"
    assert kept.po_number == "700001"
    assert kept.line_number == 1
    assert kept.canonical_uom == "EA"
    assert kept.unit_price == pytest.approx(10)
    assert kept.unit_price_usd == pytest.approx(20)
    assert kept.po_date == date(2025, 5, 29)
    assert kept.promised_date == date(2025, 6, 15)
    assert kept.is_cancelled is False
    assert old.ordered_qty == pytest.approx(5)
    assert old.authorization_status == "IN PROCESS"
    assert old._dq_rule == "oracle_po_superseded_version"
    assert set(_HELPERS_ABSENT).isdisjoint(clean.columns)


def test_zero_uom_factor_is_quarantined(spark: SparkSession) -> None:
    """A factor of 0 is an unknown unit. The build does not raise.

    ANSI mode raises DIVIDE_BY_ZERO on a plain division by zero, which
    would fail every line in the job. try_divide returns null instead.
    The bad factor is the cause, so the unit rule is ``_dq_rule``. The
    canonical quantity is 0 and the price is null, so the quantity and
    price rules fail too and are listed with it.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    orders = _orders(
        spark,
        [
            _header(
                quantity=8.0,
                last_update="2025-05-29T15:00:00-06:00",
                status="APPROVED",
                source_file="a.csv",
                unit_price=3.5,
            )
        ],
    )
    ref_uom, ref_fx = _refs(spark, factor=0.0, usd_per_unit=1.0)

    clean, quarantine = build_oracle_po_lines(orders, ref_uom, ref_fx)
    row = quarantine.collect()[0]

    assert clean.count() == 0
    assert quarantine.count() == 1
    assert row._dq_rule == "oracle_po_unknown_uom"
    assert list(row._dq_failed_rules) == [
        "oracle_po_unknown_uom",
        "oracle_po_zero_quantity",
        "oracle_po_invalid_price",
    ]
    assert row.unit_price is None
    assert row.ordered_qty == pytest.approx(0)


def test_receiving_transactions_are_conserved(
    oracle_receiving: OracleReceiving, bronze: dict[str, DataFrame]
) -> None:
    """1,697 clean receipts, 5 quarantined, and 1,702 in total.

    The column lists are the section 4.7 outputs plus the data-quality
    fields ``apply_rules`` adds. The order date, the match flag, and the
    unit factor are not part of either frame.
    """
    clean = oracle_receiving.clean
    quarantine = oracle_receiving.quarantine
    incoming = bronze["oracle_rcv_transactions"].count()

    assert incoming == 1702
    assert clean.count() == 1697
    assert quarantine.count() == 5
    assert clean.count() + quarantine.count() == incoming
    assert clean.columns == _RCV_CLEAN_COLUMNS
    assert quarantine.columns == _RCV_QUARANTINE_COLUMNS
    assert set(_RCV_HELPERS_ABSENT).isdisjoint(clean.columns)
    assert set(_RCV_HELPERS_ABSENT).isdisjoint(quarantine.columns)

    dtypes = dict(clean.dtypes)
    assert dtypes["transaction_id"] == "bigint"
    assert dtypes["transaction_type"] == "string"
    assert dtypes["po_header_id"] == "bigint"
    assert dtypes["po_line_id"] == "bigint"
    assert dtypes["quantity"] == "double"
    assert dtypes["canonical_uom"] == "string"
    assert dtypes["transaction_date"] == "date"
    assert dtypes["_extract_date"] == "date"


def test_receipts_before_po_match_the_manifest(
    oracle_receiving: OracleReceiving, manifest: dict
) -> None:
    """The five quarantined transactions are the planted early receipts.

    The manifest lists ``TRANSACTION_ID``. Every quarantined row failed
    the date rule. An unknown line or an unknown unit would name a
    different rule.
    """
    quarantine = oracle_receiving.quarantine
    quarantined = {
        row.transaction_id
        for row in quarantine.select("transaction_id").collect()
    }

    assert quarantined == set(
        manifest["sources"]["erp_b_oracle"]["defects"]["receipt_before_po"]["keys"]
    )
    assert quarantine.filter(
        F.col("_dq_rule") != F.lit("oracle_rcv_before_po_date")
    ).count() == 0


def test_clean_counts_by_transaction_type(oracle_receiving: OracleReceiving) -> None:
    """Clean receipts are 1,648 receives and 49 returns to vendor.

    The five quarantined rows are receives, so they are not in these
    counts. 1,648 + 49 is the 1,697 clean rows.
    """
    counts = {
        row.transaction_type: row["count"]
        for row in oracle_receiving.clean.groupBy("transaction_type").count().collect()
    }

    assert counts == {"RECEIVE": 1648, "RETURN TO VENDOR": 49}


def test_receiving_rule_results(oracle_receiving: OracleReceiving) -> None:
    """Unknown line and unknown unit fail nothing. Five receipts are early.

    The order is the rule list: the missing line, then the unit, then
    the date. The date rule is the one with the five rows.
    """
    results = rule_results(
        oracle_receiving.clean,
        oracle_receiving.quarantine,
        "oracle_receiving_transactions",
        oracle_receiving_rules(),
    )
    rows = results.collect()

    assert [(row.rule_name, row.severity, row.failed_rows) for row in rows] == [
        ("oracle_rcv_unknown_po_line", "REJECT", 0),
        ("oracle_rcv_unknown_uom", "REJECT", 0),
        ("oracle_rcv_before_po_date", "REJECT", 5),
    ]


def _truth_receipts(spark: SparkSession, landing: Path) -> DataFrame:
    """System B truth receipts, keyed the way Oracle numbers a line.

    ``po_id`` ``B-000123`` and ``line_no`` become
    ``po_line_id = (50000 + 123) * 10 + line_no``. That is the surrogate
    on the receipt and on the silver PO line. The quantity is already in
    canonical units.
    """
    truth_path = landing.parent / "_truth" / "receipts.csv"
    truth_uri = "file:///" + truth_path.resolve().as_posix()
    truth = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(truth_uri)
    )
    po_n = F.split(F.col("po_id"), "-").getItem(1).cast("long")
    po_line_id = (F.lit(50000).cast("long") + po_n) * F.lit(10) + F.col(
        "line_no"
    ).cast("long")
    return truth.filter(F.col("system") == F.lit("B")).select(
        po_line_id.alias("po_line_id"),
        F.to_date(F.col("receipt_date")).alias("receipt_date"),
        F.col("qty").cast("double").alias("quantity"),
    )


def test_clean_receives_match_truth(
    spark: SparkSession, landing: Path, oracle_receiving: OracleReceiving
) -> None:
    """Every clean RECEIVE matches a truth receipt. Five truth rows do not.

    The match is ``po_line_id``, the receipt date, and the quantity. The
    five truth rows with no clean match are the quarantined transactions.
    The planted defect moved their dates earlier, so that second check is
    the line and the quantity, not the date. Returns are not receipts and
    are not in the truth file.
    """
    truth = _truth_receipts(spark, landing)
    receives = oracle_receiving.clean.filter(
        F.col("transaction_type") == F.lit("RECEIVE")
    ).select(
        F.col("po_line_id").alias("s_line"),
        F.col("transaction_date").alias("s_date"),
        F.col("quantity").alias("s_qty"),
    )
    truth_keys = truth.select(
        F.col("po_line_id").alias("t_line"),
        F.col("receipt_date").alias("t_date"),
        F.col("quantity").alias("t_qty"),
    )
    # ``&`` binds tighter than ``==``, so each comparison is grouped.
    same_receipt = (
        (F.col("s_line") == F.col("t_line"))
        & (F.col("s_date") == F.col("t_date"))
        & (F.col("s_qty") == F.col("t_qty"))
    )
    matched = receives.join(truth_keys, same_receipt, how="inner")
    unmatched_truth = truth.join(
        receives.select(
            F.col("s_line").alias("po_line_id"),
            F.col("s_date").alias("receipt_date"),
            F.col("s_qty").alias("quantity"),
        ),
        ["po_line_id", "receipt_date", "quantity"],
        how="left_anti",
    )
    quarantined = oracle_receiving.quarantine.select("po_line_id", "quantity")
    # exceptAll is a multiset difference, so two receipts of the same
    # line and quantity still have to pair one for one.
    left_over = unmatched_truth.select("po_line_id", "quantity").exceptAll(
        quarantined
    )
    missing = quarantined.exceptAll(
        unmatched_truth.select("po_line_id", "quantity")
    )

    assert receives.count() == 1648
    assert matched.count() == receives.count()
    assert unmatched_truth.count() == 5
    assert left_over.count() == 0
    assert missing.count() == 0


def test_same_day_receive_stays_and_return_before_po_stays(
    spark: SparkSession,
) -> None:
    """The date rule is strict, local, and only for RECEIVE.

    The PO date is 2025-05-29. A RECEIVE at 22:30 offset -06:00 that
    evening is that same local day, so it stays, and the stored date is
    May 29. A UTC conversion would make it May 30.

    A RECEIVE at 22:30 the evening before is 04:30 UTC on the PO date,
    which is not before the order. The local day is May 28, so the row
    is quarantined. A RETURN TO VENDOR on May 1 stays: the rule names
    RECEIVE only.

    The Oracle factor is 2. A SAP ``Each`` row uses 99, and ``Ea`` is the
    item code. The quantity uses the Oracle name. A unit with no Oracle
    row, and a line with no silver PO, take the cause rules.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    extract = date(2026, 11, 20)
    receipts = spark.createDataFrame(
        [
            (
                1,
                "RECEIVE",
                50001,
                500011,
                3.0,
                "Each",
                "2025-05-29T22:30:00-06:00",
                extract,
            ),
            (
                2,
                "RETURN TO VENDOR",
                50001,
                500011,
                1.0,
                "Each",
                "2025-05-01T08:00:00-06:00",
                extract,
            ),
            (
                3,
                "RECEIVE",
                50001,
                500011,
                4.0,
                "Each",
                "2025-05-28T22:30:00-06:00",
                extract,
            ),
            (
                4,
                "RECEIVE",
                50001,
                500011,
                5.0,
                "Box",
                "2025-05-29T10:00:00-06:00",
                extract,
            ),
            (
                5,
                "RECEIVE",
                50001,
                999999,
                3.0,
                "Each",
                "2025-05-01T08:00:00-06:00",
                extract,
            ),
        ],
        _RCV_SCHEMA,
    )
    po_lines = spark.createDataFrame(
        [(500011, date(2025, 5, 29))],
        StructType(
            [
                StructField("po_line_id", LongType()),
                StructField("po_date", DateType()),
            ]
        ),
    )
    ref_uom = spark.createDataFrame(
        [
            ("ORACLE", "Each", "EA", 2.0),
            ("ORACLE", "Ea", "EA", 50.0),
            ("SAP", "Each", "EA", 99.0),
        ],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )

    clean, quarantine = build_oracle_receiving_transactions(
        receipts, po_lines, ref_uom
    )
    kept = {row.transaction_id: row for row in clean.collect()}
    rejected = {row.transaction_id: row for row in quarantine.collect()}

    assert set(kept) == {1, 2}
    assert kept[1].transaction_date == date(2025, 5, 29)
    assert kept[1].quantity == pytest.approx(6)
    assert kept[1].canonical_uom == "EA"
    assert kept[1].transaction_type == "RECEIVE"
    assert kept[2].transaction_date == date(2025, 5, 1)
    assert kept[2].transaction_type == "RETURN TO VENDOR"
    assert kept[2].quantity == pytest.approx(2)

    assert set(rejected) == {3, 4, 5}
    assert rejected[3].transaction_date == date(2025, 5, 28)
    assert rejected[3]._dq_rule == "oracle_rcv_before_po_date"
    assert list(rejected[3]._dq_failed_rules) == ["oracle_rcv_before_po_date"]
    assert rejected[4]._dq_rule == "oracle_rcv_unknown_uom"
    assert list(rejected[4]._dq_failed_rules) == ["oracle_rcv_unknown_uom"]
    assert rejected[5]._dq_rule == "oracle_rcv_unknown_po_line"
    assert list(rejected[5]._dq_failed_rules) == ["oracle_rcv_unknown_po_line"]
    assert set(_RCV_HELPERS_ABSENT).isdisjoint(clean.columns)
    assert set(_RCV_HELPERS_ABSENT).isdisjoint(quarantine.columns)
