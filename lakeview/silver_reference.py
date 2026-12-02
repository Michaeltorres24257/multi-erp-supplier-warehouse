"""Silver reference tables: typed copies of the steward files.

Bronze stores every reference cell as text. These functions only apply
the types from Phase 3 spec section 4.3. They do not drop rows and they
do not keep load metadata. Reference data is not a daily extract, so a
reload replaces the whole table and ``_extract_date`` is not part of it.

Unit factors and FX rates stay in these tables. Pipeline code multiplies
by the factor it looks up. It does not hard-code EA, LB, FT, or USD
(ADR-009).
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from lakeview.parsing import clean_text, iso_date, to_double, to_long


def build_ref_uom_conversions(bronze_uom: DataFrame) -> DataFrame:
    """One row per source system and unit, with ``multiply_by`` as a double.

    Later steps multiply a quantity by this factor to reach EA, LB, or FT.
    A value that is not numeric becomes null and the row stays. There is
    no quarantine rule on this table (ADR-017). The other columns are the
    lookup key and the canonical unit, trimmed.
    """
    return bronze_uom.select(
        clean_text("source_system").alias("source_system"),
        clean_text("source_uom").alias("source_uom"),
        clean_text("canonical_uom").alias("canonical_uom"),
        to_double("multiply_by").alias("multiply_by"),
    )


def build_ref_fx_rates(bronze_fx: DataFrame) -> DataFrame:
    """One row per month and currency, with ``usd_per_unit`` as a double.

    ``rate_month`` stays ``YYYY-MM`` text. It is the key a purchase order
    joins on, not a calendar day. Parsing it to a date would invent a day
    of the month. A rate that is not numeric becomes null and the row stays.
    """
    return bronze_fx.select(
        clean_text("rate_month").alias("rate_month"),
        clean_text("currency").alias("currency"),
        to_double("usd_per_unit").alias("usd_per_unit"),
    )


def build_ref_supplier_xref_overrides(bronze_overrides: DataFrame) -> DataFrame:
    """One steward-approved Oracle-to-SAP supplier match.

    ``oracle_vendor_id`` is a bigint, the same width as Oracle ``VENDOR_ID``.
    :func:`to_long` parses it. A 32-bit int cannot hold every id.
    ``sap_lifnr`` stays text: it is zero-padded, and a numeric cast would
    drop those zeros. ``approved_on`` is ``YYYY-MM-DD`` text, parsed with
    :func:`iso_date`.
    """
    return bronze_overrides.select(
        to_long("oracle_vendor_id").alias("oracle_vendor_id"),
        clean_text("sap_lifnr").alias("sap_lifnr"),
        clean_text("reason").alias("reason"),
        clean_text("approved_by").alias("approved_by"),
        iso_date("approved_on").alias("approved_on"),
    )
