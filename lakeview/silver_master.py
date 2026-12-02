"""Silver master data: one typed row per supplier or part, per ERP.

Phase 3 does not match suppliers or parts across ERPs. Each function
describes one source system. Lookups are left joins. A material whose
group or unit is missing stays in the table with a null name or unit.
Dropping it would lose the row with no quarantine record, and these
tables have no reject rules (ADR-017).

``ref_uom`` is the silver unit table (already typed), not bronze.
``_extract_date`` is kept on every master table so a reload can overwrite
that extract only.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakeview.parsing import clean_text, oracle_local_date, sap_date


def _units_for(ref_uom: DataFrame, source_system: str) -> DataFrame:
    """Unit rows for one ERP, keyed by the source unit code.

    SAP and Oracle units live in one file. ``ST`` and ``Ea`` both mean
    a piece, but only the row for this ERP is a valid match. The caller
    left-joins the result.
    """
    return (
        ref_uom.filter(F.col("source_system") == F.lit(source_system))
        .select("source_uom", "canonical_uom")
        .alias("uom")
    )


def build_sap_suppliers(sap_lfa1: DataFrame) -> DataFrame:
    """One SAP vendor. ``lifnr`` stays a zero-padded string.

    A numeric cast would turn ``0000100027`` into ``100027`` and break
    every later join to the purchase order. ``land1`` is the country and
    ``ort01`` is the city; silver uses those names. ``erdat`` is
    ``YYYYMMDD`` text, including ``00000000`` when SAP has no date.
    """
    return sap_lfa1.select(
        clean_text("lifnr").alias("lifnr"),
        clean_text("name1").alias("supplier_name"),
        clean_text("land1").alias("country"),
        clean_text("ort01").alias("city"),
        sap_date("erdat").alias("created_date"),
        F.col("_extract_date"),
    )


def build_sap_parts(
    sap_mara: DataFrame,
    sap_t023t: DataFrame,
    ref_uom: DataFrame,
) -> DataFrame:
    """One SAP material, with its group name and canonical unit.

    The group name is ``t023t.wgbez``, left-joined on ``matkl``. The
    canonical unit is the SAP row of ``ref_uom`` whose ``source_uom``
    equals ``meins``. ``matnr`` stays an 18-character string. The extract
    date is the material's, not the lookup's.
    """
    return (
        sap_mara.alias("mara")
        .join(
            sap_t023t.alias("grp"),
            F.col("mara.matkl") == F.col("grp.matkl"),
            how="left",
        )
        .join(
            _units_for(ref_uom, "SAP"),
            F.col("mara.meins") == F.col("uom.source_uom"),
            how="left",
        )
        .select(
            clean_text("mara.matnr").alias("matnr"),
            clean_text("mara.maktx").alias("description"),
            clean_text("mara.matkl").alias("material_group"),
            clean_text("grp.wgbez").alias("material_group_name"),
            clean_text("mara.meins").alias("source_uom"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            clean_text("mara.mfrpn").alias("mfr_part_number"),
            F.col("mara._extract_date").alias("_extract_date"),
        )
    )


def build_oracle_suppliers(oracle_ap_suppliers: DataFrame) -> DataFrame:
    """One Oracle supplier, with the plant-local created date.

    ``vendor_id`` is already a bigint in the JSON extract, so it is not
    parsed again. ``segment1`` is the supplier number people see, and it
    stays text. ``creation_date`` is an ISO timestamp with an offset. The
    business date is the calendar day written in that text (ADR-019).
    """
    return oracle_ap_suppliers.select(
        F.col("vendor_id"),
        clean_text("segment1").alias("supplier_number"),
        clean_text("vendor_name").alias("supplier_name"),
        clean_text("country").alias("country"),
        clean_text("city").alias("city"),
        oracle_local_date("creation_date").alias("created_date"),
        F.col("_extract_date"),
    )


def build_oracle_parts(oracle_items: DataFrame, ref_uom: DataFrame) -> DataFrame:
    """One Oracle item, with its canonical unit.

    ``inventory_item_id`` is the surrogate key, renamed ``item_id``. The
    display number is ``segment1``. The manufacturer part is the
    ``attribute1`` flexfield. The unit join uses the item's short code
    (``Ea``, ``LB``, ``FT``), and only the Oracle rows of ``ref_uom``.
    Purchase orders carry the long name (``Each``); that code is a
    different column and is not used here.
    """
    return (
        oracle_items.alias("item")
        .join(
            _units_for(ref_uom, "ORACLE"),
            F.col("item.primary_uom_code") == F.col("uom.source_uom"),
            how="left",
        )
        .select(
            F.col("item.inventory_item_id").alias("item_id"),
            clean_text("item.segment1").alias("item_number"),
            clean_text("item.description").alias("description"),
            clean_text("item.item_category").alias("item_category"),
            clean_text("item.primary_uom_code").alias("source_uom"),
            F.col("uom.canonical_uom").alias("canonical_uom"),
            clean_text("item.attribute1").alias("mfr_part_number"),
            F.col("item._extract_date").alias("_extract_date"),
        )
    )
