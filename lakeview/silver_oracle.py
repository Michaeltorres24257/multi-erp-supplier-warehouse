"""Silver Oracle purchase-order lines and receiving transactions.

Bronze stores one JSON object per PO version, with the lines nested in
``lines``. Silver explodes that array first, so every check is at line
grain: one row per header version and line. The same ``po_header_id``
can arrive twice. The row with the latest ``last_update_date`` stays,
and the earlier version is quarantined (ADR-017).

Quantities and prices are converted with the Oracle rows of the unit
table. The factor is not hard-coded (ADR-009). A zero factor would raise
``DIVIDE_BY_ZERO`` on a plain ``/`` in ANSI mode, so the price uses
``try_divide`` and a rule quarantines the null (ADR-020).

Business dates are the calendar day written in the timestamp text.
The parsed timestamp is used only to order versions (ADR-019).

A receipt joins those clean lines for the order date, and the same
Oracle unit rows for its factor. A RECEIVE on an earlier local day is
quarantined. The receipt table does not keep the order date.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakeview.dq import Rule, apply_rules, split_duplicates
from lakeview.parsing import (
    clean_text,
    oracle_local_date,
    oracle_timestamp,
    to_double,
)

# Present while the rules and the duplicate check run, then dropped.
# ``factor`` is the unit multiplier the unknown-unit rule reads.
# ``last_update_date`` is the raw timestamp text. The parsed instant is
# only a sort key, not a silver column (ADR-019).
_FACTOR = "factor"
_HELPERS = (_FACTOR, "_source_file", "last_update_date")

# Silver columns the duplicate check uses as a tie-break, after the
# update timestamp and the source file. ``_extract_date`` is lineage,
# not one of these. The kept row is the first in this order.
_BUSINESS_COLUMNS = (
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
)


def oracle_po_line_rules() -> list[Rule]:
    """The four PO-line checks, in the order section 4.6 lists them.

    Each one rejects a line that cannot be measured. An unknown unit has
    no usable factor: missing, zero, or negative. That is the cause, so
    it is listed first. A zero factor also makes the canonical quantity
    0 and the unit price null (``try_divide``), and those two rules still
    fail. They are recorded on the row; this rule is the one named as
    ``_dq_rule``. A missing, zero, or negative quantity orders nothing.
    A missing FX rate cannot be priced in USD. A null or negative unit
    price comes from a null source price or from ``try_divide`` when the
    unit factor is zero (ADR-020).

    :func:`build_oracle_po_lines` adds ``factor`` before these run and
    drops it afterwards.
    """
    ordered_qty = F.col("ordered_qty")
    unit_price = F.col("unit_price")
    factor = F.col(_FACTOR)
    return [
        Rule(
            name="oracle_po_unknown_uom",
            severity="REJECT",
            # ``|`` binds tighter than ``<=``, so the comparison is grouped.
            # A null factor is not ``<= 0``; the rule has to say so itself.
            condition=factor.isNull() | (factor <= F.lit(0)),
            reason=(
                "The line's Oracle unit factor is missing, zero, or "
                "negative, so the quantity cannot be stated in EA, LB, "
                "or FT."
            ),
        ),
        Rule(
            name="oracle_po_zero_quantity",
            severity="REJECT",
            # ``|`` binds tighter than ``<=``, so the comparison is grouped.
            # A null quantity is not ``<= 0``; the rule has to say so itself.
            condition=ordered_qty.isNull() | (ordered_qty <= F.lit(0)),
            reason=(
                "Ordered quantity is missing, zero, or negative, so the "
                "line does not order anything."
            ),
        ),
        Rule(
            name="oracle_po_missing_fx_rate",
            severity="REJECT",
            condition=F.col("usd_per_unit").isNull(),
            reason=(
                "No USD rate is on file for this currency in the PO date's "
                "month, so the line cannot be priced in USD."
            ),
        ),
        Rule(
            name="oracle_po_invalid_price",
            severity="REJECT",
            # ``|`` binds tighter than ``<``, so the comparison is grouped.
            # A null price is not ``< 0``; the rule has to say so itself.
            condition=unit_price.isNull() | (unit_price < F.lit(0)),
            reason=(
                "Unit price is missing or negative, so the line cannot be "
                "priced. The source price is missing, or the conversion "
                "factor is zero."
            ),
        ),
    ]


def _oracle_units(ref_uom: DataFrame) -> DataFrame:
    """Oracle unit rows, with the factor the quantity and price formulas use.

    SAP codes live in the same table. ``Each`` is the name on a PO line
    and on a receipt, and ``Ea`` is the item code. Only the Oracle row
    for that name is a valid match. ``multiply_by`` is renamed ``factor``
    because the unknown-unit rules call it that.
    """
    return ref_uom.filter(F.col("source_system") == F.lit("ORACLE")).select(
        F.col("source_uom"),
        F.col("canonical_uom"),
        F.col("multiply_by").alias(_FACTOR),
    )


def explode_oracle_po_lines(oracle_purchase_orders: DataFrame) -> DataFrame:
    """One row per header version and line, with the header fields repeated.

    Bronze renames only top-level columns, so the fields inside ``lines``
    are still the API names (``PO_LINE_ID``, ``QUANTITY``, and the rest).
    Silver names them here. A header with no lines produces no rows:
    there is no line to check, and the exploded count is the conservation
    total.
    """
    # The struct is projected away in this select. Callers see flat columns.
    line = F.col("_line")
    return oracle_purchase_orders.withColumn(
        "_line", F.explode(F.col("lines"))
    ).select(
        F.col("po_header_id"),
        F.col("segment1"),
        F.col("vendor_id"),
        F.col("currency_code"),
        F.col("authorization_status"),
        F.col("creation_date"),
        F.col("last_update_date"),
        line.getField("PO_LINE_ID").alias("po_line_id"),
        line.getField("LINE_NUM").alias("line_number"),
        line.getField("ITEM_ID").alias("item_id"),
        line.getField("QUANTITY").alias("_quantity"),
        line.getField("UNIT_MEAS_LOOKUP_CODE").alias("_unit_code"),
        line.getField("UNIT_PRICE").alias("_raw_unit_price"),
        line.getField("PROMISED_DATE").alias("_promised_date"),
        line.getField("CANCEL_FLAG").alias("_cancel_flag"),
        F.col("_extract_date"),
        F.col("_source_file"),
    )


def build_oracle_po_lines(
    oracle_purchase_orders: DataFrame,
    ref_uom: DataFrame,
    ref_fx: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """One Oracle PO line in canonical units, and the rows removed.

    ``oracle_purchase_orders`` is bronze: one row per PO version, lines
    still nested. ``ref_uom`` and ``ref_fx`` are already silver (section
    4.3). The grain of the result is one line of the latest version.

    The typed columns are built before the duplicate split. The tie-break
    sorts those columns, and the quarantined copy has to carry the same
    silver columns as a row a rule rejects. The latest
    ``last_update_date`` is still the first sort key, so it wins over the
    source file and over the order the file was read. Rows that lose the
    split are not also judged by the four REJECT rules.

    ``QUANTITY`` and ``UNIT_PRICE`` are already JSON numbers. They are
    not parsed again. ``ordered_qty`` multiplies the quantity by the
    factor. ``unit_price`` is ``try_divide(source price, factor)``: a
    plain ``/`` raises ``DIVIDE_BY_ZERO`` in ANSI mode when the factor
    is 0 and fails the whole build (ADR-020). ``unit_price_usd``
    multiplies that price by the USD rate for the PO date's month
    (ADR-009). Both lookups are left joins, so a miss stays in the frame
    and a rule decides. An inner join would drop the line with no
    quarantine row (ADR-017).

    ``po_date`` and ``promised_date`` are the plant-local calendar days
    (ADR-019). ``segment1`` stays text: it is the PO number people see,
    and a numeric cast is not what the truth file matches on. The
    surrogate ids stay the longs the API sent.
    """
    lines = explode_oracle_po_lines(oracle_purchase_orders)
    po_date = oracle_local_date("po.creation_date")
    # Source price per source unit, divided by the factor to reach one
    # canonical unit. try_divide returns null when the factor is 0.
    unit_price = F.try_divide(F.col("po._raw_unit_price"), F.col("uom.factor"))
    usd_per_unit = F.col("fx.usd_per_unit")
    currency = clean_text("po.currency_code")

    prepared = (
        lines.alias("po")
        .join(
            _oracle_units(ref_uom).alias("uom"),
            clean_text("po._unit_code") == F.col("uom.source_uom"),
            how="left",
        )
        .join(
            ref_fx.alias("fx"),
            (F.date_format(po_date, "yyyy-MM") == F.col("fx.rate_month"))
            & (currency == F.col("fx.currency")),
            how="left",
        )
        .select(
            F.col("po.po_header_id").alias("po_header_id"),
            clean_text("po.segment1").alias("po_number"),
            F.col("po.po_line_id").alias("po_line_id"),
            F.col("po.line_number").alias("line_number"),
            F.col("po.vendor_id").alias("vendor_id"),
            F.col("po.item_id").alias("item_id"),
            po_date.alias("po_date"),
            currency.alias("currency"),
            (F.col("po._quantity") * F.col("uom.factor")).alias("ordered_qty"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            unit_price.alias("unit_price"),
            usd_per_unit.alias("usd_per_unit"),
            (unit_price * usd_per_unit).alias("unit_price_usd"),
            oracle_local_date("po._promised_date").alias("promised_date"),
            # A blank cancel flag is not a cancellation. The comparison
            # is null when the flag is null, and that null would read as
            # unknown.
            F.coalesce(
                clean_text("po._cancel_flag") == F.lit("Y"), F.lit(False)
            ).alias("is_cancelled"),
            clean_text("po.authorization_status").alias("authorization_status"),
            F.col("po._extract_date").alias("_extract_date"),
            F.col("uom.factor").alias(_FACTOR),
            F.col("po._source_file").alias("_source_file"),
            F.col("po.last_update_date").alias("last_update_date"),
        )
    )

    keepers, duplicates = split_duplicates(
        prepared,
        keys=["po_header_id", "po_line_id"],
        order_by=[
            oracle_timestamp("last_update_date").desc(),
            F.col("_source_file"),
            *[F.col(name) for name in _BUSINESS_COLUMNS],
        ],
        rule_name="oracle_po_superseded_version",
        reason=(
            "A later version of this PO line exists. This version is "
            "superseded."
        ),
    )
    clean, rejects = apply_rules(keepers, oracle_po_line_rules())
    clean = clean.drop(*_HELPERS)
    duplicates = duplicates.drop(*_HELPERS)
    rejects = rejects.drop(*_HELPERS)
    # ``allowMissingColumns`` keeps the stack valid when one side has a
    # column the other does not. Both sides carry the three ``_dq`` fields
    # today; the flag is what the section 4.6 build calls for.
    quarantine = duplicates.unionByName(rejects, allowMissingColumns=True)
    return clean, quarantine


# Dropped after the receipt rules run. ``po_date`` is only the order day
# the before-date rule compares. Section 4.7 does not keep it on the
# receipt. ``_has_po_line`` is how the missing-line rule sees the left
# join: a null order date is not the same thing, because a matched line
# can still have an unparseable creation date.
_RCV_HELPERS = (_FACTOR, "po_date", "_has_po_line")


def oracle_receiving_rules() -> list[Rule]:
    """The three receipt checks, causes before symptoms.

    A transaction with no silver PO line has no order to belong to. That
    is the cause, so it is listed first. An unknown unit has no usable
    factor: missing, zero, or negative. The quantity cannot be stated in
    EA, LB, or FT, and this rule names that cause (ADR-017).

    The date check is last. It needs the order date the first rule
    already found missing, and it only looks at ``RECEIVE``. A return
    dated earlier is a later event about quality, not a delivery that
    predates the order. The comparison is strict: the same local day is
    not before the PO date. A null date is not ``<`` the order date, and
    a null condition is not a failure.

    :func:`build_oracle_receiving_transactions` adds ``factor``,
    ``po_date``, and ``_has_po_line`` before these run and drops them
    afterwards.
    """
    factor = F.col(_FACTOR)
    return [
        Rule(
            name="oracle_rcv_unknown_po_line",
            severity="REJECT",
            condition=~F.col("_has_po_line"),
            reason=(
                "No silver PO line matches this transaction, so it cannot "
                "be tied to an order."
            ),
        ),
        Rule(
            name="oracle_rcv_unknown_uom",
            severity="REJECT",
            # ``|`` binds tighter than ``<=``, so the comparison is grouped.
            # A null factor is not ``<= 0``; the rule has to say so itself.
            condition=factor.isNull() | (factor <= F.lit(0)),
            reason=(
                "The transaction's Oracle unit factor is missing, zero, "
                "or negative, so the quantity cannot be stated in EA, LB, "
                "or FT."
            ),
        ),
        Rule(
            name="oracle_rcv_before_po_date",
            severity="REJECT",
            # ``&`` binds tighter than ``==`` and ``<``, so each comparison
            # is grouped. A null date is not before the PO date.
            condition=(F.col("transaction_type") == F.lit("RECEIVE"))
            & (F.col("transaction_date") < F.col("po_date")),
            reason=(
                "This receipt is dated before the purchase order was "
                "created, so it cannot be a delivery of that order."
            ),
        ),
    ]


def build_oracle_receiving_transactions(
    oracle_rcv_transactions: DataFrame,
    oracle_po_lines_clean: DataFrame,
    ref_uom: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """One receiving transaction in canonical units, and the rows removed.

    ``oracle_rcv_transactions`` is bronze. ``oracle_po_lines_clean`` is
    the silver lines from :func:`build_oracle_po_lines` (latest version
    only). ``ref_uom`` is the silver unit table (section 4.3).

    Both lookups are left joins. A miss stays in the frame and a rule
    decides. An inner join would drop the row with no quarantine record
    (ADR-017). The PO join brings ``po_date`` and a match flag. The unit
    join is the Oracle rows only, on the receipt's unit name
    (``Each``, not the item code ``Ea``).

    ``quantity`` is ``to_double(quantity)`` times the factor (ADR-009).
    The bronze quantity is already a JSON number. ``to_double`` still
    parses it, so a value that is not numeric becomes null instead of
    raising in ANSI mode (ADR-020). ``transaction_date`` is the
    plant-local day in the timestamp text (ADR-019). ``transaction_id``,
    ``po_header_id``, and ``po_line_id`` stay the longs the API sent.

    The order date and the match flag are not receipt columns. They are
    dropped after the rules run, from both frames.
    """
    po_dates = oracle_po_lines_clean.select(
        F.col("po_line_id").alias("_matched_po_line_id"),
        F.col("po_date"),
    )
    prepared = (
        oracle_rcv_transactions.alias("rcv")
        .join(
            po_dates.alias("po"),
            F.col("rcv.po_line_id") == F.col("po._matched_po_line_id"),
            how="left",
        )
        .join(
            _oracle_units(ref_uom).alias("uom"),
            clean_text("rcv.unit_of_measure") == F.col("uom.source_uom"),
            how="left",
        )
        .select(
            F.col("rcv.transaction_id").alias("transaction_id"),
            clean_text("rcv.transaction_type").alias("transaction_type"),
            F.col("rcv.po_header_id").alias("po_header_id"),
            F.col("rcv.po_line_id").alias("po_line_id"),
            (to_double("rcv.quantity") * F.col("uom.factor")).alias("quantity"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            oracle_local_date("rcv.transaction_date").alias("transaction_date"),
            F.col("rcv._extract_date").alias("_extract_date"),
            F.col("uom.factor").alias(_FACTOR),
            F.col("po.po_date").alias("po_date"),
            F.col("po._matched_po_line_id").isNotNull().alias("_has_po_line"),
        )
    )
    clean, quarantine = apply_rules(prepared, oracle_receiving_rules())
    return clean.drop(*_RCV_HELPERS), quarantine.drop(*_RCV_HELPERS)
