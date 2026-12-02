"""Tests for the silver text parsers.

Each case is a tiny hand-built frame. The values are the ones in Phase 3
spec section 2 and section 4.2: SAP empty dates become null without
raising, an Oracle evening timestamp keeps the plant's calendar day, each
spreadsheet date format parses, bad numbers become null, and blank text
becomes null.
"""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.errors import NumberFormatException
from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

from lakeview.parsing import (
    clean_text,
    iso_date,
    oracle_local_date,
    oracle_timestamp,
    qms_date,
    sap_date,
    to_double,
    to_int,
    to_long,
)


def _parse(spark: SparkSession, values: list[str | None], parser) -> list:
    """Parse one column and return Python values in input order.

    Spark does not keep row order, so the id is there only to sort the
    collected rows back into the order of ``values``.
    """
    frame = spark.createDataFrame(
        [(index, value) for index, value in enumerate(values)],
        ["row_id", "raw"],
    )
    rows = (
        frame.select(parser("raw").alias("parsed"), "row_id")
        .orderBy("row_id")
        .collect()
    )
    return [row.parsed for row in rows]


def test_sap_date_parses_yyyymmdd_and_empty_dates_are_null(
    spark: SparkSession,
) -> None:
    """``yyyyMMdd`` becomes a date. SAP's empty date and other junk are null.

    ANSI mode is on so this fails if the parser uses ``to_date`` with a
    format: ``to_date('00000000', 'yyyyMMdd')`` raises. ``try_to_timestamp``
    returns null for that value, for a blank, and for a date that cannot
    exist.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(
        spark,
        ["20250626", "00000000", "", None, "20251399"],
        sap_date,
    ) == [
        date(2025, 6, 26),
        None,
        None,
        None,
        None,
    ]


def test_oracle_local_date_is_the_day_written_in_the_text(
    spark: SparkSession,
) -> None:
    """An evening Central timestamp stays on that plant's calendar day.

    The session is UTC for this assertion and restored afterwards. Other
    tests share this Spark session, and its default zone is the machine
    zone, not UTC.
    """
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        frame = spark.createDataFrame(
            [("2025-05-29T22:30:00-06:00",)],
            ["raw"],
        )
        row = frame.select(
            oracle_local_date("raw").alias("local_date"),
            # to_date(to_timestamp("2025-05-29T22:30:00-06:00")) gives
            # 2025-05-30 in a UTC session. 22:30 at offset -06:00 is
            # 04:30 UTC the next morning. The plant date is the day
            # written in the first 10 characters, so the parser must
            # not take the date from that timestamp.
            F.to_date(F.to_timestamp("raw")).alias("utc_date"),
        ).collect()[0]
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)

    assert row.local_date == date(2025, 5, 29)
    assert row.utc_date == date(2025, 5, 30)


def test_oracle_local_date_blank_and_invalid_are_null(spark: SparkSession) -> None:
    """Blank or non-date text is null, and the job does not raise.

    ``to_date`` of a blank string raises when ANSI mode is on. Reading the
    first 10 characters through ``try_to_timestamp`` returns null instead.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(spark, ["", None, "not-a-timestamp"], oracle_local_date) == [
        None,
        None,
        None,
    ]


def test_oracle_timestamp_is_the_instant_for_ordering(spark: SparkSession) -> None:
    """The parsed timestamp is the UTC instant, not the plant's calendar day.

    22:30 at offset -06:00 is 04:30 the next morning UTC. Ordering PO
    versions uses that instant. The business date stays May 29 via
    ``oracle_local_date``. The check formats the timestamp in the UTC
    session: a collected Python datetime follows the machine zone, so
    comparing that object would depend on where the test runs.
    """

    def utc_text(col: str) -> Column:
        return F.date_format(oracle_timestamp(col), "yyyy-MM-dd HH:mm:ss")

    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        parsed = _parse(
            spark,
            ["2025-05-29T22:30:00-06:00", "not-a-timestamp", None],
            utc_text,
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)

    assert parsed == ["2025-05-30 04:30:00", None, None]


def test_qms_date_accepts_each_spreadsheet_format(spark: SparkSession) -> None:
    """Each workbook format parses, and an impossible or blank date is null.

    ``03-Aug-99`` parses as 2099-08-03. Spark's ``yy`` pattern maps 00-99
    onto 2000-2099. Inspection dates in this extract are years 25 and 26,
    so that window does not move a real row.
    """
    assert _parse(
        spark,
        [
            "11/03/2026",
            "2026-11-03",
            "03-Nov-26",
            "03-Aug-99",
            "13/45/2025",
            "",
            None,
        ],
        qms_date,
    ) == [
        date(2026, 11, 3),
        date(2026, 11, 3),
        date(2026, 11, 3),
        date(2099, 8, 3),
        None,
        None,
        None,
    ]


def test_iso_date_parses_yyyy_mm_dd_and_invalid_dates_are_null(
    spark: SparkSession,
) -> None:
    """``yyyy-MM-dd`` becomes a date. Blank and invalid text are null.

    ANSI mode is on so this fails if the parser uses ``to_date`` with a
    format: a blank cell raises there. ``try_to_timestamp`` returns null.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(
        spark,
        ["2026-06-15", "", None, "2026-13-40", "06/15/2026"],
        iso_date,
    ) == [
        date(2026, 6, 15),
        None,
        None,
        None,
        None,
    ]


def test_to_double_parses_a_decimal_and_rejects_text(spark: SparkSession) -> None:
    """A numeric string becomes a double. Non-numeric text becomes null."""
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(spark, ["4750.000", "abc", None], to_double) == [
        4750.0,
        None,
        None,
    ]


def test_plain_cast_of_text_raises_in_ansi_mode(spark: SparkSession) -> None:
    """``cast("double")`` on ``abc`` raises, which is why silver uses ``try_cast``.

    One bad cell would fail the whole job. ``to_double`` returns null for
    the same input.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    frame = spark.createDataFrame([("abc",)], ["raw"])

    with pytest.raises(NumberFormatException):
        frame.select(F.col("raw").cast("double")).collect()

    assert _parse(spark, ["abc"], to_double) == [None]


def test_to_int_parses_a_whole_number_and_rejects_text(spark: SparkSession) -> None:
    """A whole number parses. Non-numeric text becomes null."""
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(spark, ["12", "abc", None], to_int) == [12, None, None]


def test_to_long_holds_a_value_past_32_bits(spark: SparkSession) -> None:
    """A bigint parses. ``3000000000`` does not fit in a 32-bit int.

    Invalid text becomes null. ANSI mode is on so a plain ``cast`` of
    ``abc`` would raise instead of returning null.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    assert _parse(spark, ["3000000000", "abc", None], to_long) == [
        3000000000,
        None,
        None,
    ]
    assert _parse(spark, ["3000000000"], to_int) == [None]


def test_clean_text_trims_and_blanks_become_null(spark: SparkSession) -> None:
    """Surrounding spaces are removed. A whitespace-only cell is null."""
    assert _parse(spark, ["  x ", "   ", None], clean_text) == ["x", None, None]
