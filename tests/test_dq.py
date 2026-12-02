"""Tests for the silver data-quality framework.

Each case is a tiny hand-built frame. The checks are the ones in Phase 3
spec section 4.1: a REJECT leaves silver, a WARN stays and is flagged, the
first failing REJECT is the row's rule, a null condition is not a failure,
duplicate keeping is deterministic, rule counts match the stored arrays,
and every input row is either clean or quarantined.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.dq import Rule, apply_rules, rule_results, split_duplicates


def _ordered(df: DataFrame, *columns: str) -> list:
    """Collect rows in a stable order. Spark does not keep input order."""
    return df.orderBy(*columns).collect()


def test_reject_moves_the_row(spark: SparkSession) -> None:
    """A row that fails a REJECT is quarantined and is not in the clean frame.

    The clean row still carries ``_dq_warnings``, as an empty array, because
    later code always reads that column. Quarantine does not carry it.
    """
    df = spark.createDataFrame([(1, 0), (2, 5)], ["id", "qty"])
    rules = [
        Rule(
            "zero_quantity",
            "REJECT",
            F.col("qty") <= 0,
            "quantity is zero or negative",
        )
    ]

    clean, quarantine = apply_rules(df, rules)

    assert clean.columns == ["id", "qty", "_dq_warnings"]
    clean_rows = _ordered(clean, "id")
    assert [(row.id, list(row._dq_warnings)) for row in clean_rows] == [(2, [])]

    assert quarantine.columns == [
        "id",
        "qty",
        "_dq_rule",
        "_dq_reason",
        "_dq_failed_rules",
    ]
    quarantined = _ordered(quarantine, "id")
    assert len(quarantined) == 1
    assert quarantined[0].id == 1
    assert quarantined[0]._dq_rule == "zero_quantity"
    assert quarantined[0]._dq_reason == "quantity is zero or negative"
    assert list(quarantined[0]._dq_failed_rules) == ["zero_quantity"]


def test_warn_keeps_the_row_and_flags_it(spark: SparkSession) -> None:
    """A WARN leaves the row in silver and records the rule name.

    Two warnings stay in list order. A row that fails neither gets an empty
    array, not null, so a reader can explode the column without a special case.
    Nothing is quarantined.
    """
    df = spark.createDataFrame(
        [(1, None, None), (2, "2026-01-02", "V1")],
        ["id", "promised", "lifnr"],
    )
    rules = [
        Rule("missing_date", "WARN", F.col("promised").isNull(), "no promised date"),
        Rule(
            "unknown_supplier",
            "WARN",
            F.col("lifnr").isNull(),
            "supplier is not on the purchase order",
        ),
    ]

    clean, quarantine = apply_rules(df, rules)

    assert quarantine.count() == 0
    assert quarantine.columns == [
        "id",
        "promised",
        "lifnr",
        "_dq_rule",
        "_dq_reason",
        "_dq_failed_rules",
    ]
    clean_rows = _ordered(clean, "id")
    assert [row.id for row in clean_rows] == [1, 2]
    assert list(clean_rows[0]._dq_warnings) == ["missing_date", "unknown_supplier"]
    assert list(clean_rows[1]._dq_warnings) == []


def test_two_reject_rules_record_the_first_and_list_both(
    spark: SparkSession,
) -> None:
    """The first failing REJECT in list order is ``_dq_rule``.

    ``_dq_failed_rules`` still lists every REJECT that failed, in that same
    order. A row that fails only the second rule must not be labeled with
    the first rule's name.
    """
    df = spark.createDataFrame(
        [("bad", "bad"), ("ok", "bad"), ("bad", "ok")],
        ["a", "b"],
    )
    rules = [
        Rule("first_rule", "REJECT", F.col("a") == "bad", "a is bad"),
        Rule("second_rule", "REJECT", F.col("b") == "bad", "b is bad"),
    ]

    clean, quarantine = apply_rules(df, rules)

    assert clean.count() == 0
    by_key = {(row.a, row.b): row for row in quarantine.collect()}
    both = by_key[("bad", "bad")]
    assert both._dq_rule == "first_rule"
    assert both._dq_reason == "a is bad"
    assert list(both._dq_failed_rules) == ["first_rule", "second_rule"]

    only_second = by_key[("ok", "bad")]
    assert only_second._dq_rule == "second_rule"
    assert only_second._dq_reason == "b is bad"
    assert list(only_second._dq_failed_rules) == ["second_rule"]

    only_first = by_key[("bad", "ok")]
    assert only_first._dq_rule == "first_rule"
    assert list(only_first._dq_failed_rules) == ["first_rule"]


def test_null_condition_is_not_a_failure(spark: SparkSession) -> None:
    """A null condition does not fail the row.

    ``qty < 0`` is null when ``qty`` is null. That row stays in silver.
    Only the row whose condition is true is quarantined.
    """
    df = spark.createDataFrame([(1, None), (2, -1), (3, 5)], "id INT, qty INT")
    rules = [Rule("negative_qty", "REJECT", F.col("qty") < 0, "quantity is negative")]

    clean, quarantine = apply_rules(df, rules)

    assert [row.id for row in _ordered(clean, "id")] == [1, 3]
    quarantined = _ordered(quarantine, "id")
    assert [row.id for row in quarantined] == [2]
    assert quarantined[0]._dq_rule == "negative_qty"


def test_split_duplicates_keeps_one_deterministic_row(spark: SparkSession) -> None:
    """Row number 1 by ``order_by`` is kept; the other copy is quarantined.

    The kept label is ``earlier`` even though that row is not first in the
    input. The sort key decides, so the same input keeps the same row.
    """
    df = spark.createDataFrame(
        [("K1", 2, "later"), ("K1", 1, "earlier"), ("K2", 5, "only")],
        ["business_key", "sort_key", "label"],
    )

    def _split() -> tuple[DataFrame, DataFrame]:
        return split_duplicates(
            df,
            ["business_key"],
            [F.col("sort_key").asc()],
            "duplicate_key",
            "more than one row for this key",
        )

    kept, duplicates = _split()
    kept_again, _duplicates_again = _split()

    assert kept.columns == ["business_key", "sort_key", "label"]
    assert [row.label for row in _ordered(kept, "business_key")] == ["earlier", "only"]
    assert [row.label for row in _ordered(kept_again, "business_key")] == [
        "earlier",
        "only",
    ]

    assert duplicates.columns == [
        "business_key",
        "sort_key",
        "label",
        "_dq_rule",
        "_dq_reason",
        "_dq_failed_rules",
    ]
    duplicate_rows = _ordered(duplicates, "label")
    assert len(duplicate_rows) == 1
    assert duplicate_rows[0].label == "later"
    assert duplicate_rows[0]._dq_rule == "duplicate_key"
    assert duplicate_rows[0]._dq_reason == "more than one row for this key"
    assert list(duplicate_rows[0]._dq_failed_rules) == ["duplicate_key"]


def test_rule_results_counts_each_rule_once(spark: SparkSession) -> None:
    """Counts are read from the stored arrays, once, including zeros.

    The rule conditions point at a column that is not on these frames.
    Evaluating them would fail analysis, so a passing test means the count
    came from ``_dq_failed_rules`` and ``_dq_warnings``. A REJECT name sitting
    in the warnings array is not added to the REJECT count, and a WARN name
    in quarantine is not added to the WARN count. ``duplicate_row`` is an
    extra name from ``split_duplicates`` and is counted as a REJECT.
    """
    quarantine = spark.createDataFrame(
        [
            (1, ["zero_qty", "missing_uom"]),
            (2, ["zero_qty", "missing_date"]),
            (3, ["duplicate_row"]),
        ],
        "id INT, _dq_failed_rules ARRAY<STRING>",
    )
    clean = spark.createDataFrame(
        [
            (4, ["missing_date", "zero_qty"]),
            (5, ["missing_date", "unknown_supplier"]),
            (6, []),
        ],
        "id INT, _dq_warnings ARRAY<STRING>",
    )
    # Conditions are never evaluated. ``ordered_qty`` is not on either frame.
    unused = F.col("ordered_qty") <= 0
    rules = [
        Rule("zero_qty", "REJECT", unused, "quantity is zero"),
        Rule("missing_uom", "REJECT", unused, "unit of measure is unknown"),
        Rule("missing_date", "WARN", unused, "promised date is missing"),
        Rule("unknown_supplier", "WARN", unused, "supplier is unknown"),
        Rule("missing_fx", "REJECT", unused, "no exchange rate"),
    ]

    results = rule_results(
        clean,
        quarantine,
        "sap_po_lines",
        rules,
        extra_rule_names=["duplicate_row"],
    )

    assert results.columns == ["table_name", "rule_name", "severity", "failed_rows"]
    assert results.schema["failed_rows"].dataType.simpleString() == "bigint"
    got = [
        (row.table_name, row.rule_name, row.severity, row.failed_rows)
        for row in results.collect()
    ]
    assert got == [
        ("sap_po_lines", "zero_qty", "REJECT", 2),
        ("sap_po_lines", "missing_uom", "REJECT", 1),
        ("sap_po_lines", "missing_date", "WARN", 2),
        ("sap_po_lines", "unknown_supplier", "WARN", 1),
        ("sap_po_lines", "missing_fx", "REJECT", 0),
        ("sap_po_lines", "duplicate_row", "REJECT", 1),
    ]


def test_conservation_clean_plus_quarantine_equals_input(
    spark: SparkSession,
) -> None:
    """Input rows equal clean rows plus quarantined rows, with no overlap.

    A row that fails two REJECT rules counts once. A row that fails a REJECT
    and a WARN is quarantined only: the warning does not also keep it.
    ``split_duplicates`` obeys the same identity.
    """
    df = spark.createDataFrame(
        [
            (1, 0, None),
            (2, 5, None),
            (3, 5, "2026-01-01"),
            (4, -1, "2026-01-01"),
        ],
        "id INT, qty INT, promised STRING",
    )
    rules = [
        Rule(
            "zero_quantity",
            "REJECT",
            F.col("qty").isNull() | (F.col("qty") <= 0),
            "quantity is missing or not positive",
        ),
        Rule("also_bad", "REJECT", F.col("qty") < 0, "quantity is negative"),
        Rule("missing_date", "WARN", F.col("promised").isNull(), "no promised date"),
    ]

    clean, quarantine = apply_rules(df, rules)

    assert clean.count() + quarantine.count() == df.count()
    clean_ids = {row.id for row in clean.select("id").collect()}
    quarantine_ids = {row.id for row in quarantine.select("id").collect()}
    assert clean_ids.isdisjoint(quarantine_ids)
    assert clean_ids | quarantine_ids == {1, 2, 3, 4}
    assert clean_ids == {2, 3}
    assert quarantine_ids == {1, 4}

    warnings = {row.id: list(row._dq_warnings) for row in clean.collect()}
    assert warnings[2] == ["missing_date"]
    assert warnings[3] == []
    negative = quarantine.filter(F.col("id") == 4).collect()[0]
    assert list(negative._dq_failed_rules) == ["zero_quantity", "also_bad"]
    assert "_dq_warnings" not in quarantine.columns

    dupes = spark.createDataFrame(
        [("K1", "a"), ("K1", "b"), ("K2", "c")],
        ["business_key", "label"],
    )
    kept, duplicates = split_duplicates(
        dupes,
        ["business_key"],
        [F.col("label").asc()],
        "duplicate_key",
        "more than one row for this key",
    )
    assert kept.count() + duplicates.count() == dupes.count()
    kept_labels = {row.label for row in kept.select("label").collect()}
    duplicate_labels = {row.label for row in duplicates.select("label").collect()}
    assert kept_labels.isdisjoint(duplicate_labels)
    assert kept_labels | duplicate_labels == {"a", "b", "c"}
