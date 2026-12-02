"""Silver quality inspections from the spreadsheet export.

Bronze is one row per spreadsheet line, still text. That includes empty
rows and a repeated inspection id. Silver is one typed inspection. A row
that cannot be used is quarantined with the rule that rejected it
(ADR-017).

Blanks go first. Every empty row has a null inspection id, so a duplicate
check before that would treat the empty rows as copies of one inspection.
Duplicates go next, while the columns are still bronze text, so a repeated
id is not also counted by a later rule. Typing and the five value rules
run only on the rows that remain.

Plant and result spellings are mapped here. A spelling that is not in the
map stays null, and a rule rejects that null. Supplier text is only
trimmed. Phase 4 matches the name the plant typed.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakeview.dq import Rule, apply_rules, split_duplicates
from lakeview.parsing import clean_text, qms_date, to_int

# Unmapped values are rejected by a rule, never guessed.
PLANT_CODES: dict[str, str] = {
    "East": "1000",
    "East Plant": "1000",
    "NF": "1000",
    "Plant 1000": "1000",
    "West": "204",
    "West Plant": "204",
    "Wichita": "204",
    "Plant 204": "204",
}

RESULT_CODES: dict[str, str] = {
    "pass": "PASS",
    "accepted": "PASS",
    "conditional": "CONDITIONAL",
    "cond. accept": "CONDITIONAL",
    "uai": "CONDITIONAL",
    "fail": "FAIL",
    "rejected": "FAIL",
    "reject": "FAIL",
}

_DUPLICATE_RULE = "qms_duplicate_inspection_id"


def _business_columns(df: DataFrame) -> list[str]:
    """Spreadsheet columns, in file order.

    ``_source_file``, ``_extract_date``, and ``_ingested_at`` start with
    ``_``. They are load lineage, not business fields. A blank row is one
    where every other column is empty. A column this module adds later
    (``_dq_warnings``) starts with ``_`` as well, so it is not a business
    column either.
    """
    return [name for name in df.columns if not name.startswith("_")]


def _cell_is_blank(name: str) -> Column:
    """True when this cell is null or only whitespace.

    ``trim`` of null is null, and ``null == ''`` is null, not true. The
    ``isNull`` term is what makes an empty cell count as blank. ``|``
    binds tighter than ``==``, so the comparison is grouped.
    """
    text = F.col(name)
    return text.isNull() | (F.trim(text) == F.lit(""))


def _all_blank(columns: Sequence[str]) -> Column:
    """True when every column is blank. No columns means there is no data."""
    if not columns:
        return F.lit(True)
    blank = _cell_is_blank(columns[0])
    for name in columns[1:]:
        blank = blank & _cell_is_blank(name)
    return blank


def qms_blank_row(business_columns: Sequence[str]) -> Rule:
    """REJECT a spreadsheet row whose every business column is empty.

    One filled cell keeps the row: a missing PO number is still an
    inspection. The check runs on bronze text, before the duplicate
    split. The empty rows share a null ``inspection_id``, and the
    duplicate rule would otherwise keep one of them and call the rest
    copies.
    """
    return Rule(
        name="qms_blank_row",
        severity="REJECT",
        condition=_all_blank(business_columns),
        reason=(
            "Every business column is empty, so this spreadsheet row is "
            "not an inspection."
        ),
    )


def qms_inspection_rules() -> list[Rule]:
    """The five value checks, in the order section 4.8 lists them.

    Each one rejects an inspection that cannot be used. An unparseable
    date has no day. An unknown plant or result was not in the map, and
    the map does not guess. A null or negative quantity is not a count.
    Rejected pieces cannot exceed the pieces that were inspected.

    A null comparison is not a failure, so the quantity rule says
    ``isNull`` itself. ``|`` binds tighter than ``<``, so each comparison
    is grouped. The exceeds rule is last: a null quantity fails the
    quantity rule first, and a null comparison would not.
    """
    inspected = F.col("qty_inspected")
    rejected = F.col("qty_rejected")
    return [
        Rule(
            name="qms_unparseable_date",
            severity="REJECT",
            condition=F.col("inspection_date").isNull(),
            reason=(
                "Inspection date is missing or not a date the spreadsheet "
                "formats can parse."
            ),
        ),
        Rule(
            name="qms_unknown_plant",
            severity="REJECT",
            condition=F.col("plant_code").isNull(),
            reason="Plant text does not map to plant 1000 or 204.",
        ),
        Rule(
            name="qms_unknown_result",
            severity="REJECT",
            condition=F.col("result").isNull(),
            reason="Result text does not map to PASS, CONDITIONAL, or FAIL.",
        ),
        Rule(
            name="qms_invalid_quantity",
            severity="REJECT",
            condition=(
                inspected.isNull()
                | (inspected < F.lit(0))
                | rejected.isNull()
                | (rejected < F.lit(0))
            ),
            reason="Inspected or rejected quantity is missing or negative.",
        ),
        Rule(
            name="qms_rejected_exceeds_inspected",
            severity="REJECT",
            condition=rejected > inspected,
            reason="Rejected quantity is greater than inspected quantity.",
        ),
    ]


def _map_code(col: Column, codes: dict[str, str]) -> Column:
    """Canonical code for trimmed text, ignoring case.

    The cell is compared after ``trim`` and ``lower``. Dictionary keys
    are lower-cased the same way, so ``Pass`` and `` pass `` hit one
    entry. A spelling that is not in ``codes`` stays null, and a rule
    rejects that null. It is not guessed.

    This is a chain of ``when``, not ``map[key]``. In ANSI mode the
    bracket operator raises when the key is missing, which would fail
    the job on one unknown spelling instead of quarantining that row.
    """
    text = F.lower(F.trim(col))
    # No match leaves the null this starts as. Keys are distinct after
    # lower-casing, so which spelling is tested first does not matter.
    mapped = F.lit(None).cast("string")
    for spelling, canonical in codes.items():
        mapped = F.when(
            text == F.lit(spelling.lower()), F.lit(canonical)
        ).otherwise(mapped)
    return mapped


def _typed_inspections(df: DataFrame) -> DataFrame:
    """Spreadsheet text as the section 4.8 columns.

    ``supplier`` is only trimmed. Phase 4 matches that text, so a typo
    stays visible. ``po_number`` and ``part_ref`` use the same trim, and
    a blank cell becomes null. The part reference may be a SAP material
    number, so it stays text: a numeric cast would drop leading zeros
    that a later match still needs. Plant and result go through the maps.
    """
    return df.select(
        clean_text("inspection_id").alias("inspection_id"),
        qms_date("insp_date").alias("inspection_date"),
        clean_text("supplier").alias("supplier_text"),
        clean_text("po_number").alias("po_number"),
        clean_text("part_num").alias("part_ref"),
        _map_code(F.col("plant"), PLANT_CODES).alias("plant_code"),
        to_int("qty_inspected").alias("qty_inspected"),
        to_int("qty_rejected").alias("qty_rejected"),
        _map_code(F.col("result"), RESULT_CODES).alias("result"),
        clean_text("defect_code").alias("defect_code"),
        clean_text("inspector").alias("inspector"),
        clean_text("notes").alias("notes"),
        F.col("_extract_date"),
    )


def _quantities_as_int(df: DataFrame) -> DataFrame:
    """Parse bronze quantity text so it can stack with the typed rows.

    ``unionByName`` requires one type for a shared column name. Blank and
    duplicate rows are still spreadsheet text. The rule quarantine has
    already parsed ``qty_inspected`` and ``qty_rejected`` with
    :func:`to_int`. ``try_cast`` turns a blank cell into null instead of
    failing the union (ADR-020).
    """
    return df.withColumn("qty_inspected", to_int("qty_inspected")).withColumn(
        "qty_rejected", to_int("qty_rejected")
    )


def build_qms_inspections(
    qms_inspections: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """One typed inspection, and every spreadsheet row that was removed.

    ``qms_inspections`` is bronze text, one row per spreadsheet line,
    including empty rows. The result grain is one inspection id.

    Three stages, in this order:

    1. Reject rows whose every business column is null or whitespace
       (``qms_blank_row``).
    2. On the rows that remain, keep one row per ``inspection_id``. Order
       is ``_source_file``, then every business column. The copies differ
       in a business column, so the kept row does not depend on which
       copy Spark read first. The other copy is
       ``qms_duplicate_inspection_id``.
    3. Type the kept rows, then apply :func:`qms_inspection_rules`.

    The blank check is a REJECT, so the warning array on the kept rows is
    empty. It is dropped before the duplicate split. A duplicate is a
    reject of its own, and reject rows do not carry ``_dq_warnings``.

    Quarantine is the three reject frames stacked. ``allowMissingColumns``
    is on because the first two frames still have bronze columns
    (``insp_date``, ``plant``) and the third has the typed names
    (``inspection_date``, ``plant_code``). Quantities are cast to int
    before the stack so the shared names have one type.
    """
    business = _business_columns(qms_inspections)
    non_blank, blank_quarantine = apply_rules(
        qms_inspections, [qms_blank_row(business)]
    )
    non_blank = non_blank.drop("_dq_warnings")

    keepers, duplicate_quarantine = split_duplicates(
        non_blank,
        keys=["inspection_id"],
        order_by=[F.col("_source_file"), *[F.col(name) for name in business]],
        rule_name=_DUPLICATE_RULE,
        reason=(
            "Another row has the same inspection id. This copy is the "
            "duplicate."
        ),
    )

    clean, rule_quarantine = apply_rules(
        _typed_inspections(keepers), qms_inspection_rules()
    )
    quarantine = (
        _quantities_as_int(blank_quarantine)
        .unionByName(
            _quantities_as_int(duplicate_quarantine),
            allowMissingColumns=True,
        )
        .unionByName(rule_quarantine, allowMissingColumns=True)
    )
    return clean, quarantine
