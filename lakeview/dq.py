"""Silver data-quality rules: reject, warn, and count what failed.

Every input row must leave in exactly one place: the clean frame, or the
quarantine frame with the rule that rejected it (ADR-017). A warning flags
a row that is incomplete but still real business data, so it stays in silver.

Rules are applied with Spark expressions. A null condition is not a failure:
``qty < 0`` is null when ``qty`` is null, and that row stays unless a rule
explicitly tests ``isNull``. That is why the SAP zero-quantity rule has to
say "null or <= 0" itself.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

Severity = Literal["REJECT", "WARN"]

_SEVERITIES = ("REJECT", "WARN")

_RESULTS_SCHEMA = StructType(
    [
        StructField("table_name", StringType(), nullable=False),
        StructField("rule_name", StringType(), nullable=False),
        StructField("severity", StringType(), nullable=False),
        StructField("failed_rows", LongType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class Rule:
    """One named check. A true ``condition`` means the row fails the rule.

    ``reason`` is the sentence stored on a rejected row, so quarantine shows
    why the row was removed without opening the rule list.
    """

    name: str
    severity: Severity
    condition: Column
    reason: str


def _check_severity(rule: Rule) -> None:
    """Reject a severity that is neither REJECT nor WARN.

    Anything else would match no branch in :func:`apply_rules` and the check
    would disappear. A dropped rule keeps bad rows in silver with no flag.
    """
    if rule.severity not in _SEVERITIES:
        raise ValueError(
            f"Rule {rule.name!r} has severity {rule.severity!r}; "
            "use 'REJECT' or 'WARN'."
        )


def _is_failure(rule: Rule) -> Column:
    """True only when the condition is true.

    ``coalesce(..., False)`` turns a null condition into "does not fail".
    A comparison against a null value is null in SQL, not true, so a null
    quantity does not satisfy ``qty <= 0`` unless the rule says ``isNull``.
    """
    return F.coalesce(rule.condition, F.lit(False))


def _empty_string_array() -> Column:
    """An empty ``array<string>`` with a real element type.

    ``array()`` with no arguments is ``array<void>``. Warnings and failed-rule
    lists are arrays of names, including the empty list for a clean row.
    """
    return F.array().cast("array<string>")


def _failing_names(rules: Sequence[Rule]) -> Column:
    """Names of the rules in ``rules`` that fail, in list order.

    ``when`` without ``otherwise`` is null on a pass. ``array_compact`` drops
    those nulls and leaves the failing names in the order the caller listed.
    """
    if not rules:
        return _empty_string_array()
    slots = [F.when(_is_failure(rule), F.lit(rule.name)) for rule in rules]
    return F.array_compact(F.array(*slots))


def _first_failure(rules: Sequence[Rule]) -> tuple[Column, Column]:
    """Name and reason of the earliest failing rule, or null if none fail.

    The loop walks the list backwards so an earlier failure overwrites a
    later one. The first REJECT in the caller's list is the row's
    ``_dq_rule``; its ``reason`` is the one sentence quarantine stores.
    """
    name = F.lit(None).cast("string")
    reason = F.lit(None).cast("string")
    for rule in reversed(tuple(rules)):
        failed = _is_failure(rule)
        name = F.when(failed, F.lit(rule.name)).otherwise(name)
        reason = F.when(failed, F.lit(rule.reason)).otherwise(reason)
    return name, reason


def _any_failure(rules: Sequence[Rule]) -> Column:
    """True when any rule in ``rules`` fails. No rules means nothing fails."""
    if not rules:
        return F.lit(False)
    failed = _is_failure(rules[0])
    for rule in rules[1:]:
        failed = failed | _is_failure(rule)
    return failed


def apply_rules(
    df: DataFrame, rules: Sequence[Rule]
) -> tuple[DataFrame, DataFrame]:
    """Split ``df`` into clean rows and rejected rows.

    A REJECT sends the row to quarantine with ``_dq_rule`` (the first failing
    REJECT, in list order), ``_dq_reason``, and ``_dq_failed_rules`` (every
    failing REJECT). A WARN leaves the row in the clean frame;
    ``_dq_warnings`` lists the failing WARN names, or an empty array when
    none failed. Rejected rows do not get ``_dq_warnings``: they are already
    out of silver, and the reject reason is the disposition.

    Every input row is in exactly one of the two frames. A row that fails
    two REJECT rules is still one quarantined row.
    """
    rule_list = tuple(rules)
    for rule in rule_list:
        _check_severity(rule)

    reject_rules = [rule for rule in rule_list if rule.severity == "REJECT"]
    warn_rules = [rule for rule in rule_list if rule.severity == "WARN"]
    rejected = _any_failure(reject_rules)
    rule_name, rule_reason = _first_failure(reject_rules)

    clean = df.withColumn("_dq_warnings", _failing_names(warn_rules)).filter(~rejected)
    quarantine = (
        df.withColumn("_dq_rule", rule_name)
        .withColumn("_dq_reason", rule_reason)
        .withColumn("_dq_failed_rules", _failing_names(reject_rules))
        .filter(rejected)
    )
    return clean, quarantine


def split_duplicates(
    df: DataFrame,
    keys: list[str],
    order_by: list[Column],
    rule_name: str,
    reason: str,
) -> tuple[DataFrame, DataFrame]:
    """Keep one row per ``keys`` and quarantine the other copies.

    ``row_number`` 1 in ``order_by`` stays. The rest go to the second frame
    with this duplicate check as their only failed rule, same shape as a
    REJECT from :func:`apply_rules`, so the two quarantine frames can be
    stacked later.

    The kept row is stable only when ``order_by`` is unique inside each key.
    Spark's tie break is not stable across runs, and this function does not
    add one: a hidden tie-break would hide an order that is not deterministic.
    Callers order by the source file and then every business column.
    """
    window = Window.partitionBy(*keys).orderBy(*order_by)
    # Dropped before either frame is returned, so it never lands in silver.
    ranked = df.withColumn("_dq_keeper_rank", F.row_number().over(window))
    keepers = ranked.filter(F.col("_dq_keeper_rank") == 1).drop("_dq_keeper_rank")
    duplicates = (
        ranked.filter(F.col("_dq_keeper_rank") > 1)
        .drop("_dq_keeper_rank")
        .withColumn("_dq_rule", F.lit(rule_name))
        .withColumn("_dq_reason", F.lit(reason))
        .withColumn("_dq_failed_rules", F.array(F.lit(rule_name)))
    )
    return keepers, duplicates


def _audit_rules(
    rules: Sequence[Rule], extra_rule_names: Sequence[str]
) -> list[tuple[str, str]]:
    """``(rule_name, severity)`` in the order the audit should list them.

    Duplicate checks from :func:`split_duplicates` are not ``Rule`` objects.
    They quarantine rows, so they are REJECTs. A name already covered by
    ``rules`` is listed once: the results table is one row per rule.
    """
    listed: list[tuple[str, str]] = []
    seen: set[str] = set()
    for rule in rules:
        _check_severity(rule)
        listed.append((rule.name, rule.severity))
        seen.add(rule.name)
    for name in extra_rule_names:
        if name in seen:
            continue
        listed.append((name, "REJECT"))
        seen.add(name)
    return listed


def _empty_results(spark: SparkSession) -> DataFrame:
    """Zero rules still return the results columns, with no rows."""
    return spark.createDataFrame([], _RESULTS_SCHEMA)


def rule_results(
    clean_df: DataFrame,
    quarantine_df: DataFrame,
    table: str,
    rules: Sequence[Rule],
    extra_rule_names: Sequence[str] = (),
) -> DataFrame:
    """One row per rule: ``table_name, rule_name, severity, failed_rows``.

    Counts come from the arrays already stored on the rows, not from running
    each condition again. Re-running would be able to disagree with the
    frames that were actually written. REJECT hits are rows whose
    ``_dq_failed_rules`` contains the name; WARN hits are rows whose
    ``_dq_warnings`` contains it. A rule that matched nothing is still
    returned, with ``failed_rows`` 0, so a passing check shows up in the audit.

    Both frames are unioned and aggregated once. One ``sum`` per rule in that
    single aggregation counts every rule without a separate scan each.
    ``extra_rule_names`` are the duplicate rules produced by
    :func:`split_duplicates`.
    """
    declared = _audit_rules(tuple(rules), tuple(extra_rule_names))
    if not declared:
        return _empty_results(clean_df.sparkSession)

    # Blank the array that does not apply on that side, so a REJECT name is
    # counted only from quarantine and a WARN name only from clean.
    empty = _empty_string_array()
    combined = clean_df.select(
        empty.alias("_dq_failed_rules"),
        F.coalesce(F.col("_dq_warnings"), empty).alias("_dq_warnings"),
    ).unionByName(
        quarantine_df.select(
            F.coalesce(F.col("_dq_failed_rules"), empty).alias("_dq_failed_rules"),
            _empty_string_array().alias("_dq_warnings"),
        )
    )

    totals = []
    for index, (name, severity) in enumerate(declared):
        source = "_dq_failed_rules" if severity == "REJECT" else "_dq_warnings"
        # array_contains counts the row once even if the name were repeated.
        hit = F.array_contains(F.col(source), F.lit(name))
        # sum of an empty frame is null. A rule that saw no rows failed 0.
        totals.append(
            F.coalesce(
                F.sum(F.when(hit, F.lit(1)).otherwise(F.lit(0))),
                F.lit(0),
            )
            .cast("long")
            .alias(f"_n{index}")
        )
    counted = combined.agg(*totals)

    # The aggregation returns one row. Expand it to one output row per rule.
    # This explode is over the rule list, not over the source rows.
    as_rows = F.array(
        *[
            F.struct(
                F.lit(name).alias("rule_name"),
                F.lit(severity).alias("severity"),
                F.col(f"_n{index}").alias("failed_rows"),
            )
            for index, (name, severity) in enumerate(declared)
        ]
    )
    return counted.select(
        F.lit(table).alias("table_name"),
        F.explode(as_rows).alias("_rule"),
    ).select(
        F.col("table_name"),
        F.col("_rule.rule_name").alias("rule_name"),
        F.col("_rule.severity").alias("severity"),
        F.col("_rule.failed_rows").alias("failed_rows"),
    )
