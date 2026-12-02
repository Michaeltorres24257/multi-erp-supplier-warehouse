"""Gold star-schema checks, written before the SQL.

Each model skips until ``sql/gold/<model>.sql`` has been run into the
local lakehouse. Truth is read only from this test. The pipeline never
reads ``_truth/``.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakeview.config import SCHEMA_DQ, SCHEMA_GOLD
from lakeview.gold import GOLD_MODELS, run_gold_models

# Section 1 grains, including the unknown member on each dimension.
_DIM_DATE_ROWS = 1095
_DIM_PLANT_ROWS = 3
_DIM_SUPPLIER_ROWS = 61
_DIM_PART_ROWS = 401
_FACT_PO_LINE_ROWS = 3938
_FACT_RECEIPT_ROWS = 3931
_FACT_INSPECTION_ROWS = 1899

# Section 5.6 status, past due, on time, unknown suppliers, and spend.
_CANCELLED = 110
_CLOSED = 3404
_OPEN = 424
_PAST_DUE = 175
_ON_TIME = 2359
_ON_TIME_DEFINED = 3379
_UNKNOWN_PO_SUPPLIERS = 3
_ORDERED_SPEND = 57534477.68
_SPEND_TOLERANCE = 0.01

# Section 5.5 shared manufacturer part numbers.
_PARTS_IN_BOTH = 109

# Section 5.7 receipt events: SAP net receipts, then Oracle RECEIVE.
# 14 SAP receipts sit on zero-quantity lines that never reached the fact.
_SAP_RECEIPTS = 2283
_ORACLE_RECEIPTS = 1648
_NULL_PO_LINE_RECEIPTS = 14

# Section 5.8 inspections with no supplier in the dimension.
_UNKNOWN_INSPECTION_SUPPLIERS = 9

# The as-of date the past-due count uses, and the Saturday after it.
_AS_OF = "2026-11-20"
_AS_OF_KEY = 20261120
_WEEKEND = "2026-11-21"


def _require(lakehouse: dict[str, int], model: str) -> None:
    """Skip this model until its file has been built.

    The lakehouse fixture stops at the first missing SQL file, so a
    model later in the dependency order is absent even when its file
    exists. Membership in the dict is the signal the spec names.
    """
    if model not in lakehouse:
        pytest.skip(f"sql/gold/{model}.sql not written yet")


def _gold(spark: SparkSession, model: str) -> DataFrame:
    """The table the runner wrote for one model."""
    return spark.table(f"gold.{model}")


def _assert_unique(frame: DataFrame, key: str) -> None:
    """One row per surrogate key.

    A repeated key would attach two grains to one surrogate, and a fact
    would not know which row it points at.
    """
    assert frame.select(key).distinct().count() == frame.count()


def _counts_by(frame: DataFrame, column: str) -> dict[str, int]:
    """Value of ``column`` to the number of rows with that value."""
    rows = frame.groupBy(column).count().collect()
    return {row[column]: row["count"] for row in rows}


def _calendar_row(frame: DataFrame, iso_day: str):
    """The one ``dim_date`` row for a calendar day.

    ``to_date`` accepts either a date or a date string, so the check
    does not depend on which type the SELECT produced.
    """
    rows = frame.filter(
        F.to_date(F.col("date")) == F.lit(iso_day).cast("date")
    ).collect()
    assert len(rows) == 1
    return rows[0]


def _truth_on_time(spark: SparkSession, landing: Path) -> DataFrame:
    """Truth ``on_time``, keyed like ``fact_po_line``.

    Truth ``system`` A is SAP and B is Oracle. ``source_po_number`` is
    the PO number that ERP stored.

    SAP ``line_ref`` is EBELP: the truth line number times 10, written
    as five digits. That is the same line identity the silver SAP tests
    use. Oracle ``line_ref`` is ``po_line_id``. Truth stores Oracle
    ``LINE_NUM`` (``line_number``), and ``silver.oracle_po_lines`` has
    both that number and ``po_line_id``.

    ``on_time`` is blank when the line never finished. Those rows stay
    null. A finished line is the text ``True`` or ``False`` the truth
    writer stored for a Python bool.
    """
    path = landing.parent / "_truth" / "po_lines.csv"
    uri = "file:///" + path.resolve().as_posix()
    truth = (
        spark.read.option("header", True).option("inferSchema", False).csv(uri)
    )
    on_time = (
        F.when(F.col("on_time") == F.lit("True"), F.lit(True))
        .when(F.col("on_time") == F.lit("False"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
        .alias("truth_on_time")
    )
    sap = truth.filter(F.col("system") == F.lit("A")).select(
        F.lit("SAP").alias("source_system"),
        F.col("source_po_number").cast("string").alias("po_number"),
        F.lpad(
            (F.col("line_no").cast("int") * F.lit(10)).cast("string"),
            5,
            "0",
        ).alias("line_ref"),
        on_time,
    )
    oracle_lines = spark.table("silver.oracle_po_lines").select(
        F.col("po_number").cast("string").alias("po_number"),
        F.col("line_number").cast("int").alias("line_no"),
        F.col("po_line_id").cast("string").alias("line_ref"),
    )
    oracle_truth = truth.filter(F.col("system") == F.lit("B")).select(
        F.col("source_po_number").cast("string").alias("po_number"),
        F.col("line_no").cast("int").alias("line_no"),
        on_time,
    )
    oracle = oracle_truth.join(
        oracle_lines, ["po_number", "line_no"], "inner"
    ).select(
        F.lit("ORACLE").alias("source_system"),
        F.col("po_number"),
        F.col("line_ref"),
        F.col("truth_on_time"),
    )
    return sap.unionByName(oracle)


@pytest.mark.slow
class TestDimDate:
    """Section 5.2. One row per day from the silver date span."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "dim_date")

    def test_row_count(self, spark: SparkSession) -> None:
        """2025-01-01 through 2027-12-31 is 1,095 days. None of those years is a leap year."""
        assert _gold(spark, "dim_date").count() == _DIM_DATE_ROWS

    def test_date_key_is_unique(self, spark: SparkSession) -> None:
        """``date_key`` is the integer ``yyyyMMdd``. Two days cannot share it."""
        _assert_unique(_gold(spark, "dim_date"), "date_key")

    def test_as_of_day_is_a_weekday(self, spark: SparkSession) -> None:
        """2026-11-20 is a Friday: key 20261120, and not a weekend."""
        row = _calendar_row(_gold(spark, "dim_date"), _AS_OF)
        assert row.date_key == _AS_OF_KEY
        assert row.is_weekend is False

    def test_next_day_is_a_weekend(self, spark: SparkSession) -> None:
        """2026-11-21 is a Saturday."""
        row = _calendar_row(_gold(spark, "dim_date"), _WEEKEND)
        assert row.is_weekend is True


@pytest.mark.slow
class TestDimPlant:
    """Section 5.3. East plant, West plant, and Unknown."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "dim_plant")

    def test_row_count(self, spark: SparkSession) -> None:
        """Two plants plus the unknown member."""
        assert _gold(spark, "dim_plant").count() == _DIM_PLANT_ROWS

    def test_plant_key_is_unique(self, spark: SparkSession) -> None:
        """A fact's ``plant_key`` has to point at one plant."""
        _assert_unique(_gold(spark, "dim_plant"), "plant_key")


@pytest.mark.slow
class TestDimSupplier:
    """Section 5.4. One row per conformed supplier, plus Unknown."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "dim_supplier")

    def test_row_count(self, spark: SparkSession) -> None:
        """60 real suppliers plus the unknown member."""
        assert _gold(spark, "dim_supplier").count() == _DIM_SUPPLIER_ROWS

    def test_supplier_key_is_unique(self, spark: SparkSession) -> None:
        """``xxhash64(supplier_id)`` is one key per supplier, and -1 is the unknown member."""
        _assert_unique(_gold(spark, "dim_supplier"), "supplier_key")

    def test_exactly_one_unknown_member(self, spark: SparkSession) -> None:
        """Facts that miss a supplier point at the single -1 row (ADR-025)."""
        unknown = _gold(spark, "dim_supplier").filter(
            F.col("supplier_key") == F.lit(-1)
        )
        assert unknown.count() == 1

    def test_display_name_is_not_all_upper_case(self, spark: SparkSession) -> None:
        """``supplier_display_name`` is the report spelling, including Unknown.

        SAP stores NAME1 in upper case. The display column is not that
        text, so a scorecard does not show ``BLUEWATER``. The unknown
        member reads ``Unknown supplier``.
        """
        frame = _gold(spark, "dim_supplier")
        assert "supplier_display_name" in frame.columns
        all_upper = frame.filter(
            F.col("supplier_display_name").isNotNull()
            & (
                F.col("supplier_display_name")
                == F.upper(F.col("supplier_display_name"))
            )
            & (
                F.col("supplier_display_name")
                != F.lower(F.col("supplier_display_name"))
            )
        )
        assert all_upper.count() == 0
        unknown = frame.filter(F.col("supplier_key") == F.lit(-1)).collect()
        assert len(unknown) == 1
        assert unknown[0].supplier_display_name == "Unknown supplier"


@pytest.mark.slow
class TestDimPart:
    """Section 5.5. One row per manufacturer part number, plus Unknown."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "dim_part")

    def test_row_count(self, spark: SparkSession) -> None:
        """400 parts plus the unknown member."""
        assert _gold(spark, "dim_part").count() == _DIM_PART_ROWS

    def test_part_key_is_unique(self, spark: SparkSession) -> None:
        """``xxhash64(part_id)`` is one key per part."""
        _assert_unique(_gold(spark, "dim_part"), "part_key")

    def test_shared_parts(self, spark: SparkSession) -> None:
        """109 manufacturer part numbers are stocked in both ERPs."""
        both = _gold(spark, "dim_part").filter(F.col("in_sap") & F.col("in_oracle"))
        assert both.count() == _PARTS_IN_BOTH

    def test_commodity_is_never_null(self, spark: SparkSession) -> None:
        """A missing commodity is the bucket ``UNKNOWN``, so a report can group every part."""
        missing = _gold(spark, "dim_part").filter(F.col("commodity").isNull())
        assert missing.count() == 0


@pytest.mark.slow
class TestFactPoLine:
    """Section 5.6. One row per SAP or Oracle PO line."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "fact_po_line")

    def test_row_count(self, spark: SparkSession) -> None:
        """Every silver PO line, from both ERPs."""
        assert _gold(spark, "fact_po_line").count() == _FACT_PO_LINE_ROWS

    def test_po_line_key_is_unique(self, spark: SparkSession) -> None:
        """``xxhash64(source_system, po_number, line_ref)`` is the line grain."""
        _assert_unique(_gold(spark, "fact_po_line"), "po_line_key")

    def test_line_status_counts(self, spark: SparkSession) -> None:
        """110 cancelled, 3,404 closed, 424 open.

        Closed includes the 17 SAP lines that finish only because received
        quantity may fall 0.01 short of ordered quantity (ADR-026). That
        closed count is the tolerance check.
        """
        assert _counts_by(_gold(spark, "fact_po_line"), "line_status") == {
            "CANCELLED": _CANCELLED,
            "CLOSED": _CLOSED,
            "OPEN": _OPEN,
        }

    def test_past_due_count(self, spark: SparkSession) -> None:
        """Open lines whose promised date is before 2026-11-20."""
        past_due = _gold(spark, "fact_po_line").filter(F.col("is_past_due"))
        assert past_due.count() == _PAST_DUE

    def test_on_time_rate(self, spark: SparkSession) -> None:
        """2,359 of 3,379 closed lines with a promised date are on time (69.8%).

        ``is_on_time`` is null unless the line is closed and has a promised
        date. The rate is on-time lines divided by those defined lines.
        """
        defined = _gold(spark, "fact_po_line").filter(F.col("is_on_time").isNotNull())
        defined_rows = defined.count()
        on_time_rows = defined.filter(F.col("is_on_time")).count()
        assert defined_rows == _ON_TIME_DEFINED
        assert on_time_rows == _ON_TIME
        assert round(100 * on_time_rows / defined_rows, 1) == 69.8

    def test_unknown_supplier_count(self, spark: SparkSession) -> None:
        """Three lines have no conformed supplier. They still count, at key -1."""
        unknown = _gold(spark, "fact_po_line").filter(
            F.col("supplier_key") == F.lit(-1)
        )
        assert unknown.count() == _UNKNOWN_PO_SUPPLIERS

    def test_ordered_spend(self, spark: SparkSession) -> None:
        """Non-cancelled extended amount, within one cent.

        Cancelled lines are not spend. The tolerance covers binary
        rounding on the sum, not a different definition.
        """
        spend = (
            _gold(spark, "fact_po_line")
            .filter(F.col("line_status") != F.lit("CANCELLED"))
            .select(F.sum("extended_amount_usd").alias("spend"))
            .collect()[0]
            .spend
        )
        assert spend is not None
        assert abs(float(spend) - _ORDERED_SPEND) <= _SPEND_TOLERANCE

    def test_on_time_matches_truth(
        self, spark: SparkSession, landing: Path
    ) -> None:
        """``is_on_time`` equals truth ``on_time`` wherever both are defined.

        The match is source system, PO number, and line. Both defined
        means the fact flag is not null and the truth flag is not blank.
        That is the 3,379 completed lines with a promised date.
        """
        fact = _gold(spark, "fact_po_line").select(
            F.col("source_system").cast("string").alias("source_system"),
            F.col("po_number").cast("string").alias("po_number"),
            F.col("line_ref").cast("string").alias("line_ref"),
            F.col("is_on_time"),
        )
        both = fact.join(
            _truth_on_time(spark, landing),
            ["source_system", "po_number", "line_ref"],
            "inner",
        ).filter(
            F.col("is_on_time").isNotNull() & F.col("truth_on_time").isNotNull()
        )
        disagree = both.filter(~F.col("is_on_time").eqNullSafe(F.col("truth_on_time")))
        assert both.count() == _ON_TIME_DEFINED
        assert disagree.count() == 0


@pytest.mark.slow
class TestFactReceipt:
    """Section 5.7. One row per receipt event."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "fact_receipt")

    def test_row_count(self, spark: SparkSession) -> None:
        """2,283 SAP net receipts plus 1,648 Oracle RECEIVE transactions."""
        frame = _gold(spark, "fact_receipt")
        assert frame.count() == _FACT_RECEIPT_ROWS
        assert _counts_by(frame, "source_system") == {
            "SAP": _SAP_RECEIPTS,
            "ORACLE": _ORACLE_RECEIPTS,
        }

    def test_receipt_key_is_unique(self, spark: SparkSession) -> None:
        """One surrogate per receipt event."""
        _assert_unique(_gold(spark, "fact_receipt"), "receipt_key")

    def test_po_line_key_exists_on_fact_po_line(self, spark: SparkSession) -> None:
        """A non-null ``po_line_key`` is a line in ``fact_po_line``.

        A receipt whose PO line was quarantined keeps a null key. Null
        means the line is not in the fact, not an unknown member.
        """
        linked = _gold(spark, "fact_receipt").filter(F.col("po_line_key").isNotNull())
        missing = linked.join(
            _gold(spark, "fact_po_line").select("po_line_key"),
            "po_line_key",
            how="left_anti",
        )
        assert missing.count() == 0

    def test_null_po_line_keys_are_zero_quantity_lines(
        self, spark: SparkSession, manifest: dict
    ) -> None:
        """14 SAP receipts have no PO line in the fact.

        Those lines were quarantined for zero quantity. The goods
        arrived, so the receipt stays (ADR-018). The manifest keys are
        ``EBELN/EBELP``. The fact has no PO number, so the line is read
        back from ``silver.sap_receipts`` through ``receipt_key``.
        """
        unlinked = _gold(spark, "fact_receipt").filter(F.col("po_line_key").isNull())
        assert unlinked.count() == _NULL_PO_LINE_RECEIPTS
        assert _counts_by(unlinked, "source_system") == {"SAP": _NULL_PO_LINE_RECEIPTS}
        assert (
            unlinked.filter(
                (F.col("supplier_key") != F.lit(-1))
                | (F.col("part_key") != F.lit(-1))
                | (F.col("plant_key") != F.lit(-1))
            ).count()
            == 0
        )

        zero_keys = manifest["sources"]["erp_a_sap"]["defects"]["zero_quantity"]["keys"]
        line_key = F.concat(F.col("po_number"), F.lit("/"), F.col("po_line"))
        receipt_ref = F.concat_ws(
            "|",
            F.col("po_number"),
            F.col("po_line"),
            F.col("receipt_date").cast("string"),
        )
        on_zero = (
            spark.table("silver.sap_receipts")
            .filter(F.col("_extract_date") == F.lit(_AS_OF).cast("date"))
            .filter(line_key.isin(list(zero_keys)))
            .select(
                "po_number",
                "po_line",
                F.xxhash64(F.lit("SAP"), receipt_ref).alias("receipt_key"),
            )
        )
        matched = unlinked.join(on_zero.select("receipt_key"), "receipt_key", "inner")
        assert on_zero.count() == _NULL_PO_LINE_RECEIPTS
        assert matched.count() == _NULL_PO_LINE_RECEIPTS
        assert unlinked.join(on_zero, "receipt_key", "left_anti").count() == 0
        assert on_zero.join(unlinked, "receipt_key", "left_anti").count() == 0


@pytest.mark.slow
class TestFactInspection:
    """Section 5.8. One row per QMS inspection."""

    @pytest.fixture(autouse=True)
    def _require_sql(self, lakehouse: dict[str, int]) -> None:
        _require(lakehouse, "fact_inspection")

    def test_row_count(self, spark: SparkSession) -> None:
        """Every clean inspection."""
        assert _gold(spark, "fact_inspection").count() == _FACT_INSPECTION_ROWS

    def test_inspection_key_is_unique(self, spark: SparkSession) -> None:
        """``xxhash64(inspection_id)`` is one key per inspection."""
        _assert_unique(_gold(spark, "fact_inspection"), "inspection_key")

    def test_unknown_supplier_count(self, spark: SparkSession) -> None:
        """Nine inspections have no supplier.

        Six sit on quarantined PO lines, two never resolved, and one
        vendor is not in the master. All nine use key -1.
        """
        unknown = _gold(spark, "fact_inspection").filter(
            F.col("supplier_key") == F.lit(-1)
        )
        assert unknown.count() == _UNKNOWN_INSPECTION_SUPPLIERS

    def test_linked_po_lines_exist(self, spark: SparkSession) -> None:
        """A non-null ``po_line_key`` is a line in ``fact_po_line``.

        An inspection with no PO link keeps a null key. Null means
        unlinked, not the unknown member.
        """
        linked = _gold(spark, "fact_inspection").filter(
            F.col("po_line_key").isNotNull()
        )
        missing = linked.join(
            _gold(spark, "fact_po_line").select("po_line_key"),
            "po_line_key",
            how="left_anti",
        )
        assert missing.count() == 0


# Two checks of the same grain. The later timestamp is the run the report
# must show. The earlier numbers are there so a query that keeps the first
# run, or both runs, fails.
_DAY = date(2026, 11, 20)
_PRIOR_DAY = date(2026, 11, 19)
_EARLY = datetime(2026, 11, 21, 1, 0, 0)
_LATE = datetime(2026, 11, 21, 8, 0, 0)
_EARLY_PRIOR = datetime(2026, 11, 20, 1, 0, 0)
_LATE_PRIOR = datetime(2026, 11, 20, 9, 0, 0)

_RULE_SCHEMA = StructType(
    [
        StructField("table_name", StringType()),
        StructField("rule_name", StringType()),
        StructField("severity", StringType()),
        StructField("failed_rows", LongType()),
        StructField("extract_date", DateType()),
        StructField("checked_at", TimestampType()),
    ]
)
_LOAD_SCHEMA = StructType(
    [
        StructField("table_name", StringType()),
        StructField("extract_date", DateType()),
        StructField("file_rows", LongType()),
        StructField("loaded_rows", LongType()),
        StructField("status", StringType()),
        StructField("checked_at", TimestampType()),
        StructField("expected_rows", LongType()),
    ]
)


def _replace_table(frame: DataFrame, table: str) -> None:
    """Overwrite one local table. A second call must not append a copy."""
    (
        frame.write.format("parquet")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )


def _as_date(value: date | datetime) -> date:
    """Spark may return a date or a midnight timestamp. The test wants a date."""
    if isinstance(value, datetime):
        return value.date()
    return value


def test_rule_summary_keeps_the_later_run(spark: SparkSession) -> None:
    """Two checks of the same rule leave one row, and it is the later check.

    Three keys, six stored rows. The earlier failed counts (10, 2, and 1)
    must not come back. A different extract date is its own key, so the
    19 November row stays beside the 20 November row.
    """
    assert "dq_rule_summary" in GOLD_MODELS
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_DQ}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_GOLD}")
    source = spark.createDataFrame(
        [
            ("sap_po_lines", "zero_quantity", "REJECT", 10, _DAY, _EARLY),
            ("sap_po_lines", "zero_quantity", "REJECT", 15, _DAY, _LATE),
            ("sap_po_lines", "missing_price", "WARN", 2, _DAY, _EARLY),
            ("sap_po_lines", "missing_price", "WARN", 4, _DAY, _LATE),
            ("sap_po_lines", "zero_quantity", "REJECT", 1, _PRIOR_DAY, _EARLY_PRIOR),
            ("sap_po_lines", "zero_quantity", "REJECT", 8, _PRIOR_DAY, _LATE_PRIOR),
        ],
        schema=_RULE_SCHEMA,
    )
    _replace_table(source, f"{SCHEMA_DQ}.rule_results")
    assert spark.table(f"{SCHEMA_DQ}.rule_results").count() == 6

    counts = run_gold_models(
        spark,
        "2026-11-20",
        table_format="parquet",
        models=("dq_rule_summary",),
    )
    assert counts == {"dq_rule_summary": 3}

    frame = spark.table(f"{SCHEMA_GOLD}.dq_rule_summary")
    assert set(frame.columns) == {
        "table_name",
        "rule_name",
        "severity",
        "failed_rows",
        "extract_date",
        "checked_at",
    }
    found = {
        (row.table_name, row.rule_name, _as_date(row.extract_date)): row
        for row in frame.collect()
    }
    assert set(found) == {
        ("sap_po_lines", "zero_quantity", _DAY),
        ("sap_po_lines", "missing_price", _DAY),
        ("sap_po_lines", "zero_quantity", _PRIOR_DAY),
    }
    zero = found[("sap_po_lines", "zero_quantity", _DAY)]
    assert zero.failed_rows == 15
    assert zero.severity == "REJECT"
    assert zero.checked_at == _LATE
    missing_price = found[("sap_po_lines", "missing_price", _DAY)]
    assert missing_price.failed_rows == 4
    assert missing_price.severity == "WARN"
    assert missing_price.checked_at == _LATE
    prior = found[("sap_po_lines", "zero_quantity", _PRIOR_DAY)]
    assert prior.failed_rows == 8
    assert prior.checked_at == _LATE_PRIOR


def test_load_summary_keeps_the_later_run(spark: SparkSession) -> None:
    """Two audits of the same load leave one row, and it is the later audit.

    Three keys, six stored rows. The earlier statuses must not come back:
    the SAP load that failed first passed on the rerun, and the Oracle
    load that passed first failed on the rerun.
    """
    assert "dq_load_summary" in GOLD_MODELS
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_DQ}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_GOLD}")
    source = spark.createDataFrame(
        [
            ("sap_po_lines", _DAY, 100, 90, "FAILED", _EARLY, 100),
            ("sap_po_lines", _DAY, 100, 100, "PASSED", _LATE, 100),
            ("oracle_po_lines", _DAY, 40, 40, "PASSED", _EARLY, 40),
            ("oracle_po_lines", _DAY, 40, 38, "FAILED", _LATE, 40),
            ("sap_po_lines", _PRIOR_DAY, 10, 10, "FAILED", _EARLY_PRIOR, 12),
            ("sap_po_lines", _PRIOR_DAY, 12, 12, "PASSED", _LATE_PRIOR, 12),
        ],
        schema=_LOAD_SCHEMA,
    )
    _replace_table(source, f"{SCHEMA_DQ}.load_audit")
    assert spark.table(f"{SCHEMA_DQ}.load_audit").count() == 6

    counts = run_gold_models(
        spark,
        "2026-11-20",
        table_format="parquet",
        models=("dq_load_summary",),
    )
    assert counts == {"dq_load_summary": 3}

    frame = spark.table(f"{SCHEMA_GOLD}.dq_load_summary")
    assert set(frame.columns) == {
        "table_name",
        "extract_date",
        "file_rows",
        "expected_rows",
        "loaded_rows",
        "status",
        "checked_at",
    }
    found = {
        (row.table_name, _as_date(row.extract_date)): row for row in frame.collect()
    }
    assert set(found) == {
        ("sap_po_lines", _DAY),
        ("oracle_po_lines", _DAY),
        ("sap_po_lines", _PRIOR_DAY),
    }
    sap = found[("sap_po_lines", _DAY)]
    assert (sap.file_rows, sap.expected_rows, sap.loaded_rows) == (100, 100, 100)
    assert sap.status == "PASSED"
    assert sap.checked_at == _LATE
    oracle = found[("oracle_po_lines", _DAY)]
    assert (oracle.file_rows, oracle.expected_rows, oracle.loaded_rows) == (40, 40, 38)
    assert oracle.status == "FAILED"
    assert oracle.checked_at == _LATE
    prior = found[("sap_po_lines", _PRIOR_DAY)]
    assert (prior.file_rows, prior.expected_rows, prior.loaded_rows) == (12, 12, 12)
    assert prior.status == "PASSED"
    assert prior.checked_at == _LATE_PRIOR
