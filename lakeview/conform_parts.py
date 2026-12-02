"""One part row across SAP and Oracle.

SAP ``MATNR`` and Oracle ``ITEM_ID`` are different numbers for the same
manufacturer part. The shared key is the manufacturer part number
(ADR-011). The category codes are not shared: SAP ``RAW01`` and Oracle
``RAW.METALS`` are both bar stock, and no rule can derive that. The
crosswalk is a reviewed file in this package (ADR-022). ``part_id`` is
that manufacturer part number, so the same inputs always produce the
same key (ADR-023).
"""

from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# The file's three columns, in order. An inferred schema would depend on
# the values in this commit. Callers join on these names.
_CROSSWALK_SCHEMA = StructType(
    [
        StructField("source_system", StringType()),
        StructField("source_code", StringType()),
        StructField("commodity", StringType()),
    ]
)


def load_commodity_crosswalk(spark: SparkSession) -> DataFrame:
    """The commodity crosswalk shipped next to this module.

    Spark's CSV reader needs a filesystem path, and that path is not the
    same on a laptop and in a Databricks Git folder. The file sits beside
    this module, so Python can open it from ``__file__`` in both places.
    ``createDataFrame`` then takes those rows with the schema above.
    """
    path = Path(__file__).parent / "reference_data" / "commodity_crosswalk.csv"
    with path.open(encoding="utf-8", newline="") as handle:
        rows = [
            (row["source_system"], row["source_code"], row["commodity"])
            for row in csv.DictReader(handle)
        ]
    return spark.createDataFrame(rows, schema=_CROSSWALK_SCHEMA)


def _commodity_for(
    parts: DataFrame,
    crosswalk: DataFrame,
    source_system: str,
    code_column: str,
) -> DataFrame:
    """Left-join one ERP's category code to the commodity list.

    The file's key is the system plus the code. Joining on the code
    alone would be wrong the day a code is reused. A code that is not
    in the file stays in the frame with a null commodity. Dropping it
    would lose the part with no warning.
    """
    codes = crosswalk.filter(F.col("source_system") == F.lit(source_system)).select(
        F.col("source_code").alias(code_column),
        F.col("commodity").alias("_commodity"),
    )
    return parts.join(codes, code_column, how="left")


def _sap_side(sap_parts: DataFrame, crosswalk: DataFrame) -> DataFrame:
    """SAP material columns used to build one conformed part.

    ``matnr`` stays a string. A numeric cast would drop the leading
    zeros and break the join back to the material master. The commodity
    is the crosswalk value for ``material_group``, not the group name.
    """
    return _commodity_for(sap_parts, crosswalk, "SAP", "material_group").select(
        F.col("matnr").alias("sap_matnr"),
        F.col("description").alias("sap_description"),
        F.col("mfr_part_number").alias("sap_mfr_part_number"),
        F.col("canonical_uom").alias("sap_uom"),
        F.col("_commodity").alias("sap_commodity"),
        F.col("_extract_date").alias("sap_extract_date"),
    )


def _oracle_side(oracle_parts: DataFrame, crosswalk: DataFrame) -> DataFrame:
    """Oracle item columns used to build one conformed part.

    ``item_id`` is already the numeric surrogate from the item extract.
    The commodity is the crosswalk value for ``item_category``.
    """
    return _commodity_for(oracle_parts, crosswalk, "ORACLE", "item_category").select(
        F.col("item_id").alias("oracle_item_id"),
        F.col("item_number").alias("oracle_item_number"),
        F.col("description").alias("oracle_description"),
        F.col("mfr_part_number").alias("oracle_mfr_part_number"),
        F.col("canonical_uom").alias("oracle_uom"),
        F.col("_commodity").alias("oracle_commodity"),
        F.col("_extract_date").alias("oracle_extract_date"),
    )


def _sap_else_oracle(sap_column: str, oracle_column: str) -> Column:
    """SAP's value when both sides have one, otherwise whichever side does.

    Conformed suppliers prefer SAP for country, city, and the extract
    date for the same reason: both ERPs are one extract, and a full
    outer join does not promise which matched side is read last.
    """
    return F.coalesce(F.col(sap_column), F.col(oracle_column))


def _values_disagree(sap_column: str, oracle_column: str) -> Column:
    """True when both sides have a value and the values differ.

    A null is a missing code or unit, not a second opinion. Two nulls
    are not a disagreement either.
    """
    sap_value = F.col(sap_column)
    oracle_value = F.col(oracle_column)
    return sap_value.isNotNull() & oracle_value.isNotNull() & (sap_value != oracle_value)


def _warnings(
    commodity_unmapped: Column,
    commodity_conflict: Column,
    uom_conflict: Column,
) -> Column:
    """Warning names that fired, or an empty array.

    Phase 3 stores ``_dq_warnings`` as an array of names, empty when the
    row is clean. ``when`` without ``otherwise`` is null on a pass.
    ``array_compact`` drops those nulls and keeps the names in spec
    order: unmapped, then commodity conflict, then unit conflict.
    ``array()`` with no arguments would be ``array<void>``, so the slots
    are string literals even when every one of them is null.
    """
    return F.array_compact(
        F.array(
            F.when(commodity_unmapped, F.lit("commodity_unmapped")),
            F.when(commodity_conflict, F.lit("commodity_conflict")),
            F.when(uom_conflict, F.lit("uom_conflict")),
        )
    )


def build_conformed_parts(
    sap_parts: DataFrame,
    oracle_parts: DataFrame,
    crosswalk: DataFrame,
) -> DataFrame:
    """One row per manufacturer part number.

    The join is a full outer join on ``mfr_part_number``. A part that
    exists in only one ERP stays, with the other ERP's columns null.
    ``part_id`` is that manufacturer part number.

    The description is Oracle's when Oracle has one. SAP's text is
    upper case and cut at 40 characters, so it is the fallback for a
    part Oracle does not stock. Commodity and canonical unit use the
    value both ERPs share, or the one side that has the part. When both
    sides mapped and they differ, the column is null and the warning is
    ``commodity_conflict`` or ``uom_conflict``. We do not know which ERP
    is right. Null makes the part visible as unknown instead of
    silently misfiling it under one side's commodity or unit.
    ``commodity_unmapped`` is only when no mapping was found. A conflict
    has two mappings, so that warning is not added for it.

    Inputs are the silver part tables plus the crosswalk. ``sap_parts``
    uses ``matnr``, ``description``, ``material_group``,
    ``mfr_part_number``, ``canonical_uom``, and ``_extract_date``.
    ``oracle_parts`` uses ``item_id``, ``item_number``, ``description``,
    ``item_category``, ``mfr_part_number``, ``canonical_uom``, and
    ``_extract_date``.
    """
    sap = _sap_side(sap_parts, crosswalk)
    oracle = _oracle_side(oracle_parts, crosswalk)
    joined = sap.join(
        oracle,
        F.col("sap_mfr_part_number") == F.col("oracle_mfr_part_number"),
        how="full_outer",
    )

    commodity_conflict = _values_disagree("sap_commodity", "oracle_commodity")
    uom_conflict = _values_disagree("sap_uom", "oracle_uom")
    no_mapping = F.col("sap_commodity").isNull() & F.col("oracle_commodity").isNull()
    commodity = F.when(commodity_conflict, F.lit(None).cast("string")).otherwise(
        _sap_else_oracle("sap_commodity", "oracle_commodity")
    )
    canonical_uom = F.when(uom_conflict, F.lit(None).cast("string")).otherwise(
        _sap_else_oracle("sap_uom", "oracle_uom")
    )
    return joined.select(
        F.coalesce(
            F.col("sap_mfr_part_number"),
            F.col("oracle_mfr_part_number"),
        ).alias("part_id"),
        F.coalesce(
            F.col("oracle_description"),
            F.col("sap_description"),
        ).alias("description"),
        commodity.alias("commodity"),
        canonical_uom.alias("canonical_uom"),
        F.col("sap_matnr"),
        F.col("oracle_item_id"),
        F.col("oracle_item_number"),
        F.col("sap_matnr").isNotNull().alias("in_sap"),
        F.col("oracle_item_id").isNotNull().alias("in_oracle"),
        _warnings(
            no_mapping,
            commodity_conflict,
            uom_conflict,
        ).alias("_dq_warnings"),
        _sap_else_oracle("sap_extract_date", "oracle_extract_date").alias(
            "_extract_date"
        ),
    )
