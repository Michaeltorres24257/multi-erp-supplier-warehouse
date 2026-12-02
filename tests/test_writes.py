"""Tests for the daily partitioned Delta write.

Local Spark has no Delta Lake, so these tests do not write a table and
do not reproduce ``DELTA_METADATA_MISMATCH``. They record the
``DataFrameWriter`` calls ``write_daily_partition`` makes, and they
reject an ``extract_date`` that is not ``YYYY-MM-DD`` before that value
can be interpolated into ``replaceWhere``.
"""

from __future__ import annotations

import pytest

from lakeview.writes import write_daily_partition

_TABLE = "lakeview.silver.conformed_suppliers"

# Shape failures, a calendar failure, and a predicate that would overwrite
# every date if it were pasted between the quotes. ``20261120`` is a real
# day that ``date.fromisoformat`` accepts on Python 3.11, and it is still
# rejected: the SQL string is the dashed form.
_BAD_DATES: tuple[object, ...] = (
    "2026/11/20",
    "20261120",
    "2026-11-20 ",
    "2026-11-20' OR '1'='1",
    "",
    "2026-02-31",
    "2026-13-01",
    "20-11-2026",
    None,
)


class _Writer:
    """Stand-in for ``DataFrameWriter``. Records the chain, writes nothing."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []

    def format(self, fmt: str) -> _Writer:
        self.calls.append(("format", fmt))
        return self

    def mode(self, mode: str) -> _Writer:
        self.calls.append(("mode", mode))
        return self

    def option(self, key: str, value: str) -> _Writer:
        self.calls.append(("option", key, value))
        return self

    def saveAsTable(self, table: str) -> None:
        self.calls.append(("saveAsTable", table))


class _Frame:
    """The write only touches ``frame.write``."""

    def __init__(self, writer: _Writer) -> None:
        self.write = writer


class _Catalog:
    def __init__(self, exists: bool) -> None:
        self.exists = exists
        self.calls: list[str] = []

    def tableExists(self, table: str) -> bool:
        self.calls.append(table)
        return self.exists


class _Spark:
    def __init__(self, exists: bool) -> None:
        self.catalog = _Catalog(exists)


def test_first_run_creates_the_table_without_options() -> None:
    """A missing table is created. No ``replaceWhere``, no schema option.

    ``mergeSchema`` applies when there is a table to evolve. The first
    load has nothing to merge with, so the chain stops at ``saveAsTable``.
    """
    writer = _Writer()
    spark = _Spark(exists=False)
    write_daily_partition(spark, _Frame(writer), _TABLE, "2026-11-20")
    assert spark.catalog.calls == [_TABLE]
    assert writer.calls == [
        ("format", "delta"),
        ("saveAsTable", _TABLE),
    ]


def test_later_run_replaces_one_date_and_merges_schema() -> None:
    """An existing table overwrites one date and allows a new column.

    The ``replaceWhere`` string is the exact predicate, including the
    quotes around the date. ``mergeSchema`` is the string ``"true"``.
    ``overwriteSchema`` is not set: that option replaces the table.
    """
    writer = _Writer()
    spark = _Spark(exists=True)
    write_daily_partition(spark, _Frame(writer), _TABLE, "2026-11-20")
    assert spark.catalog.calls == [_TABLE]
    assert writer.calls == [
        ("format", "delta"),
        ("mode", "overwrite"),
        ("option", "replaceWhere", "_extract_date = '2026-11-20'"),
        ("option", "mergeSchema", "true"),
        ("saveAsTable", _TABLE),
    ]


@pytest.mark.parametrize("extract_date", _BAD_DATES)
def test_extract_date_must_be_yyyy_mm_dd(extract_date: object) -> None:
    """A bad date raises before it can be pasted into the predicate.

    The table exists, so a missing check would take the ``replaceWhere``
    path. The writer and the catalog stay untouched.
    """
    writer = _Writer()
    spark = _Spark(exists=True)
    with pytest.raises(ValueError):
        write_daily_partition(spark, _Frame(writer), _TABLE, extract_date)
    assert writer.calls == []
    assert spark.catalog.calls == []
