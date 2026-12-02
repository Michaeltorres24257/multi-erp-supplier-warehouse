"""Silver SAP purchasing: PO lines, goods movements, and receipts.

One EKPO row becomes one PO line, in canonical units and USD. The header,
the unit factor, the monthly FX rate, and the supplier master are left
joins. A line that does not match stays in the frame, and a rule either
rejects it or warns. An inner join would drop the line with no quarantine
row (ADR-017).

One MSEG row becomes one material-document line, in canonical units.
Duplicate document lines are quarantined. Receipts are derived from the
clean movements: receipts minus reversals for the same PO line and day.
A return to the vendor is not subtracted, because a return is a quality
event and does not change when the supplier delivered (ADR-012).

``sap_ekpo``, ``sap_ekko``, and ``sap_mseg`` are bronze text.
``sap_suppliers``, ``ref_uom``, and ``ref_fx`` are already silver
(section 4.3). Quantities and prices are multiplied by the factor from
the unit table. The factor is not hard-coded (ADR-009).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakeview.dq import Rule, apply_rules, split_duplicates
from lakeview.parsing import clean_text, sap_date, to_double

# Present while the rules run, then dropped. They are not silver columns.
# ``factor`` is the unit multiplier. The two flags record whether a left
# join matched: the vendor number on an orphan PO is not null, so a null
# check on ``lifnr`` would miss it.
_HAS_HEADER = "_has_header"
_FACTOR = "factor"
_SUPPLIER_EXISTS = "_supplier_exists"
_HELPER_COLUMNS = (_HAS_HEADER, _FACTOR, _SUPPLIER_EXISTS)


def sap_po_line_rules() -> list[Rule]:
    """The seven PO-line checks, in the order section 4.4 lists them.

    The first five reject a line that cannot be measured: no header, no
    unit, no quantity, no FX rate, or no usable unit price. A null or
    negative price comes from a blank ``NETPR`` or from ``try_divide``
    when ``PEINH`` or the unit factor is zero (ADR-020). The last two
    warn. A missing promised date still has real spend, and an unknown
    vendor stays so the total is not understated (ADR-018). Phase 5 maps
    that vendor to an Unknown supplier.

    :func:`build_sap_po_lines` adds ``_has_header``, ``factor``, and
    ``_supplier_exists`` before these run, and drops them afterwards.
    """
    ordered_qty = F.col("ordered_qty")
    unit_price = F.col("unit_price")
    return [
        Rule(
            name="sap_po_missing_header",
            severity="REJECT",
            condition=~F.col(_HAS_HEADER),
            reason=(
                "No EKKO row matches this PO number, so the vendor, "
                "order date, and currency are missing."
            ),
        ),
        Rule(
            name="sap_po_unknown_uom",
            severity="REJECT",
            # ``|`` binds tighter than ``<=``, so the comparison is grouped.
            # A null factor is not ``<= 0``; the rule has to say so itself.
            condition=F.col(_FACTOR).isNull() | (F.col(_FACTOR) <= F.lit(0)),
            reason=(
                "The line's SAP unit factor is missing, zero, or "
                "negative, so the quantity cannot be stated in EA, LB, "
                "or FT."
            ),
        ),
        Rule(
            name="sap_po_zero_quantity",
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
            name="sap_po_missing_fx_rate",
            severity="REJECT",
            condition=F.col("usd_per_unit").isNull(),
            reason=(
                "No USD rate is on file for this currency in the PO date's "
                "month, so the line cannot be priced in USD."
            ),
        ),
        Rule(
            name="sap_po_invalid_price",
            severity="REJECT",
            # ``|`` binds tighter than ``<``, so the comparison is grouped.
            # A null price is not ``< 0``; the rule has to say so itself.
            condition=unit_price.isNull() | (unit_price < F.lit(0)),
            reason=(
                "Unit price is missing or negative, so the line cannot be "
                "priced. NETPR is blank, or the price unit or the conversion "
                "factor is zero."
            ),
        ),
        Rule(
            name="sap_po_missing_promised_date",
            severity="WARN",
            condition=F.col("promised_date").isNull(),
            reason=(
                "Promised delivery date is missing or not a real date, so "
                "on-time delivery cannot be measured for this line."
            ),
        ),
        Rule(
            name="sap_po_unknown_supplier",
            severity="WARN",
            condition=~F.col(_SUPPLIER_EXISTS),
            reason=(
                "The PO vendor is not in the SAP supplier master. The line "
                "is kept so spend is not understated."
            ),
        ),
    ]


def _sap_units(ref_uom: DataFrame) -> DataFrame:
    """SAP unit rows, with the factor the quantity and price formulas use.

    Oracle codes live in the same table. ``ST`` and ``Ea`` both mean a
    piece, and only the SAP row is a valid match for ``MEINS``.
    ``multiply_by`` is renamed ``factor`` because the spec and the
    unknown-unit rule call it that.
    """
    return ref_uom.filter(F.col("source_system") == F.lit("SAP")).select(
        F.col("source_uom"),
        F.col("canonical_uom"),
        F.col("multiply_by").alias(_FACTOR),
    )


def build_sap_po_lines(
    sap_ekpo: DataFrame,
    sap_ekko: DataFrame,
    sap_suppliers: DataFrame,
    ref_uom: DataFrame,
    ref_fx: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """One SAP PO line in canonical units, and the lines a rule rejected.

    Every lookup is a left join, so a miss becomes a null and a rule
    decides. The grain is the EKPO row. ``_extract_date`` is the line's
    extract, which still exists when the header does not.

    ``MENGE`` is in the SAP unit. ``ordered_qty`` multiplies it by the
    factor to reach EA, LB, or FT. ``NETPR`` is the price for ``PEINH``
    source units, not for one unit (fasteners are priced per 100). The
    price of one canonical unit, in the PO currency, is
    ``try_divide(try_divide(NETPR, PEINH), factor)``. ``try_divide``
    returns null when ``PEINH`` or the factor is zero, instead of raising
    ``DIVIDE_BY_ZERO`` and failing the build (ADR-020).
    ``sap_po_invalid_price`` quarantines that null. ``unit_price_usd``
    multiplies the price by the USD rate for the PO date's month (ADR-009).

    ``EBELN``, ``EBELP``, ``LIFNR``, and ``MATNR`` stay text. A numeric
    cast would drop the leading zeros on the line number and the vendor.
    """
    # The lookup key is renamed so the header's ``lifnr`` stays unambiguous
    # after the join. The supplier name is not a column of this table.
    suppliers = sap_suppliers.select(F.col("lifnr").alias("_supplier_lifnr"))
    po_date = sap_date("ekko.bedat")
    ordered_qty = to_double("ekpo.menge") * F.col("uom.factor")
    # (NETPR / PEINH) / factor, both via try_divide. A plain slash raises
    # DIVIDE_BY_ZERO in ANSI mode when PEINH is 0 and fails the whole job
    # (ADR-020). Skipping PEINH would price per hundred pieces.
    unit_price = F.try_divide(
        F.try_divide(to_double("ekpo.netpr"), to_double("ekpo.peinh")),
        F.col("uom.factor"),
    )
    usd_per_unit = F.col("fx.usd_per_unit")

    prepared = (
        sap_ekpo.alias("ekpo")
        .join(
            sap_ekko.alias("ekko"),
            F.col("ekpo.ebeln") == F.col("ekko.ebeln"),
            how="left",
        )
        .join(
            _sap_units(ref_uom).alias("uom"),
            F.col("ekpo.meins") == F.col("uom.source_uom"),
            how="left",
        )
        .join(
            suppliers.alias("sup"),
            clean_text("ekko.lifnr") == F.col("sup._supplier_lifnr"),
            how="left",
        )
        .join(
            ref_fx.alias("fx"),
            (F.date_format(po_date, "yyyy-MM") == F.col("fx.rate_month"))
            & (clean_text("ekko.waers") == F.col("fx.currency")),
            how="left",
        )
        .select(
            clean_text("ekpo.ebeln").alias("po_number"),
            clean_text("ekpo.ebelp").alias("po_line"),
            clean_text("ekko.lifnr").alias("lifnr"),
            clean_text("ekpo.matnr").alias("matnr"),
            clean_text("ekpo.werks").alias("plant"),
            po_date.alias("po_date"),
            clean_text("ekko.waers").alias("currency"),
            ordered_qty.alias("ordered_qty"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            unit_price.alias("unit_price"),
            usd_per_unit.alias("usd_per_unit"),
            (unit_price * usd_per_unit).alias("unit_price_usd"),
            sap_date("ekpo.eindt").alias("promised_date"),
            # A blank deletion flag is not a cancellation. The comparison
            # is null when LOEKZ is null, and that null would read as unknown.
            F.coalesce(F.col("ekpo.loekz") == F.lit("L"), F.lit(False)).alias(
                "is_cancelled"
            ),
            F.col("ekpo._extract_date").alias("_extract_date"),
            F.col("ekko.ebeln").isNotNull().alias(_HAS_HEADER),
            F.col("uom.factor").alias(_FACTOR),
            F.col("sup._supplier_lifnr").isNotNull().alias(_SUPPLIER_EXISTS),
        )
    )

    clean, quarantine = apply_rules(prepared, sap_po_line_rules())
    return clean.drop(*_HELPER_COLUMNS), quarantine.drop(*_HELPER_COLUMNS)


# Output columns of a goods movement, in silver order. ``_extract_date`` is
# lineage, not one of these. ``split_duplicates`` orders by ``_source_file``
# and then every name here, so two copies of one document line always keep
# the same row.
_MOVEMENT_BUSINESS_COLUMNS = (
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
)

# Used to order the duplicate check, then dropped. They are not silver
# columns. ``factor`` is the unit multiplier the unknown-unit rule reads.
_MOVEMENT_HELPERS = ("_source_file", _FACTOR)


def sap_goods_movement_rules() -> list[Rule]:
    """The three movement checks, in the order section 4.5 lists them.

    Each one rejects a line that cannot be used. An unknown movement type
    is not a receipt, a reversal, or a return, so it has no category. An
    unknown unit has no factor, so the quantity cannot be stated in EA,
    LB, or FT. A missing posting date has no day to net a receipt on.

    :func:`build_sap_goods_movements` adds ``factor`` before these run
    and drops it afterwards. A null movement type fails the first rule:
    ``isin`` on a null is null, and a null condition is not a failure
    unless the rule says ``isNull``.
    """
    movement_type = F.col("movement_type")
    return [
        Rule(
            name="sap_mseg_unknown_movement_type",
            severity="REJECT",
            # ``~`` binds tighter than ``|``. A null type is not "not in
            # the list"; the rule has to say so itself.
            condition=movement_type.isNull()
            | ~movement_type.isin("101", "102", "122"),
            reason=(
                "Movement type is not 101 (receipt), 102 (reversal), or "
                "122 (return to vendor), so the line has no category."
            ),
        ),
        Rule(
            name="sap_mseg_unknown_uom",
            severity="REJECT",
            condition=F.col(_FACTOR).isNull(),
            reason=(
                "The movement's SAP unit has no conversion factor, so the "
                "quantity cannot be stated in EA, LB, or FT."
            ),
        ),
        Rule(
            name="sap_mseg_missing_posting_date",
            severity="REJECT",
            condition=F.col("posting_date").isNull(),
            reason=(
                "Posting date is missing or not a real date, so the line "
                "cannot be placed on a receipt day."
            ),
        ),
    ]


def build_sap_goods_movements(
    sap_mseg: DataFrame,
    ref_uom: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """One SAP material-document line in canonical units, and the rows removed.

    ``sap_mseg`` is bronze text. ``ref_uom`` is the silver unit table.
    The unit lookup is a left join, so a code with no SAP factor stays in
    the frame and ``sap_mseg_unknown_uom`` quarantines it. An inner join
    would drop that row with no quarantine record (ADR-017).

    ``MENGE`` is in the SAP unit. ``quantity`` multiplies it by the factor
    to reach EA, LB, or FT (ADR-009). ``MBLNR``, ``ZEILE``, ``EBELN``,
    ``EBELP``, and ``MATNR`` stay text. A numeric cast would drop the
    leading zeros on the document line and the material.

    Duplicates are removed after the columns exist, on the silver key
    ``(material_doc, doc_year, doc_line)``, so the quarantined copy has
    the same columns as the kept row. Order is ``_source_file`` and then
    every business column. The kept row is the first in that order, which
    does not depend on which copy Spark read first. The duplicate rule
    runs only on the copies. :func:`apply_rules` runs on the kept rows.
    The two quarantine frames are stacked. A copy is not also judged by
    the three REJECT rules.
    """
    movement_type = clean_text("mseg.bwart")
    # No ``otherwise``: a type other than these three, including null,
    # stays null. The unknown-type rule rejects that null.
    movement_category = (
        F.when(movement_type == F.lit("101"), F.lit("RECEIPT"))
        .when(movement_type == F.lit("102"), F.lit("RECEIPT_REVERSAL"))
        .when(movement_type == F.lit("122"), F.lit("RETURN_TO_VENDOR"))
    )
    prepared = (
        sap_mseg.alias("mseg")
        .join(
            _sap_units(ref_uom).alias("uom"),
            F.col("mseg.meins") == F.col("uom.source_uom"),
            how="left",
        )
        .select(
            clean_text("mseg.mblnr").alias("material_doc"),
            clean_text("mseg.mjahr").alias("doc_year"),
            clean_text("mseg.zeile").alias("doc_line"),
            movement_type.alias("movement_type"),
            movement_category.alias("movement_category"),
            clean_text("mseg.ebeln").alias("po_number"),
            clean_text("mseg.ebelp").alias("po_line"),
            clean_text("mseg.matnr").alias("matnr"),
            clean_text("mseg.werks").alias("plant"),
            (to_double("mseg.menge") * F.col("uom.factor")).alias("quantity"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            sap_date("mseg.budat").alias("posting_date"),
            F.col("mseg._extract_date").alias("_extract_date"),
            F.col("mseg._source_file").alias("_source_file"),
            F.col("uom.factor").alias(_FACTOR),
        )
    )

    keepers, duplicates = split_duplicates(
        prepared,
        keys=["material_doc", "doc_year", "doc_line"],
        order_by=[
            F.col("_source_file"),
            *[F.col(name) for name in _MOVEMENT_BUSINESS_COLUMNS],
        ],
        rule_name="sap_mseg_duplicate_row",
        reason=(
            "Another row has the same material document, year, and line. "
            "This copy is the duplicate."
        ),
    )
    clean, rejects = apply_rules(keepers, sap_goods_movement_rules())
    clean = clean.drop(*_MOVEMENT_HELPERS)
    duplicates = duplicates.drop(*_MOVEMENT_HELPERS)
    rejects = rejects.drop(*_MOVEMENT_HELPERS)
    # ``allowMissingColumns`` keeps the stack valid when one side has a
    # column the other does not. Both sides carry the three ``_dq`` fields
    # today; the flag is what the section 4.5 build calls for.
    quarantine = duplicates.unionByName(rejects, allowMissingColumns=True)
    return clean, quarantine


def build_sap_receipts(goods_movements_clean: DataFrame) -> DataFrame:
    """Net receipts for one PO line on one day.

    ``net_quantity`` is the sum of ``RECEIPT`` quantities minus the sum of
    ``RECEIPT_REVERSAL`` quantities for ``(po_number, po_line, posting_date)``.
    ``_extract_date`` is in that group and on the output row so a reload can
    replace one day. The caller has already limited the movements to one
    extract, so the extra key does not split a group or change the count.
    A group that nets to zero is left out: the receipt was fully reversed
    and not posted again, so nothing was delivered that day. The movement
    rows themselves stay in ``sap_goods_movements``. This function only
    decides whether that day produced a receipt.

    ``RETURN_TO_VENDOR`` is not in the sum. A return is recorded for
    quality. It does not change the day the supplier delivered (ADR-012).
    ``posting_date`` is renamed ``receipt_date`` because that is what the
    day means once reversals have been netted.
    """
    posted = goods_movements_clean.filter(
        F.col("movement_category").isin("RECEIPT", "RECEIPT_REVERSAL")
    )
    signed_qty = (
        F.when(F.col("movement_category") == F.lit("RECEIPT"), F.col("quantity"))
        .when(
            F.col("movement_category") == F.lit("RECEIPT_REVERSAL"),
            -F.col("quantity"),
        )
    )
    netted = (
        posted.withColumn("_signed_qty", signed_qty)
        .groupBy("po_number", "po_line", "posting_date", "_extract_date")
        .agg(F.sum("_signed_qty").alias("net_quantity"))
    )
    # A null sum is not zero and not a quantity. ``filter`` keeps only
    # true, so the null group is left out with the zeros.
    kept = netted.filter(F.col("net_quantity") != F.lit(0.0))
    return kept.select(
        F.col("po_number"),
        F.col("po_line"),
        F.col("posting_date").alias("receipt_date"),
        F.col("net_quantity"),
        F.col("_extract_date"),
    )
