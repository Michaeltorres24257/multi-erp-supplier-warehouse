"""Build the conformed layer from silver tables.

The notebook makes one call. Suppliers are first, because an inspection
reads the supplier through that key. Parts and the commodity crosswalk
do not depend on suppliers. Inspections are last.

Nothing here reads or writes a catalog table. ``silver`` is a dict of
frames keyed by silver table name, the same shape as a ``spark.table``
read.
It is not a :class:`~lakeview.silver_build.SilverBuild`. That object
still carries the bronze recipe, and joining it grows the plan until
the driver runs out of memory while planning (ADR-024).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.conform_inspections import build_inspection_links
from lakeview.conform_parts import build_conformed_parts, load_commodity_crosswalk
from lakeview.conform_suppliers import build_conformed_suppliers, supplier_match_summary

# Silver tables this stage reads. A ``ref_`` table is not a daily extract,
# so the notebook loads it with no ``_extract_date`` filter. The SAP PO
# quarantine is not in either tuple: it lives in ``dq``, and
# :func:`build_conformed` takes that frame as its own argument.
DATED_SILVER_TABLES: tuple[str, ...] = (
    "sap_suppliers",
    "oracle_suppliers",
    "sap_parts",
    "oracle_parts",
    "sap_po_lines",
    "oracle_po_lines",
    "qms_inspections",
)
REFERENCE_SILVER_TABLES: tuple[str, ...] = ("ref_supplier_xref_overrides",)


@dataclass(frozen=True)
class ConformedBuild:
    """Every frame from one call to :func:`build_conformed`.

    The four tables are the conformed grain. ``supplier_summary`` counts
    rows per ``match_method``. ``inspection_summary`` counts rows per
    ``link_method``. A jump in an unmatched method shows up there, which
    is why every row records how it was reached (ADR-021).
    """

    conformed_suppliers: DataFrame
    conformed_parts: DataFrame
    ref_commodity_crosswalk: DataFrame
    inspection_links: DataFrame
    supplier_summary: DataFrame
    inspection_summary: DataFrame


def _short_frame(frame: DataFrame) -> DataFrame:
    """The same rows, with none of ``frame``'s recipe.

    The inspection link joins the conformed suppliers in several places.
    Spark copies a reused recipe into the plan at each join. With the
    matching recipe still attached, that plan does not fit the driver
    (ADR-024). The supplier result is one small table, so the driver can
    hold it. Copying the rows here is the same cut a table read makes.
    ``cache`` is not used: serverless Spark does not support it.
    """
    return frame.sparkSession.createDataFrame(frame.collect(), frame.schema)


def _inspection_summary(links: DataFrame) -> DataFrame:
    """How many inspections each link rule produced.

    One row per ``link_method`` that is present, with an ``inspections``
    count. The supplier summary is the same idea for ``match_method``.
    A method that matched nobody is absent, so a missing method is a
    zero, not a row of zeros that would hide a renamed rule.
    """
    return (
        links.groupBy("link_method")
        .agg(F.count("*").alias("inspections"))
        .orderBy("link_method")
    )


def build_conformed(
    spark: SparkSession,
    silver: dict[str, DataFrame],
    sap_po_lines_quarantine: DataFrame,
) -> ConformedBuild:
    """Conform suppliers, parts, and inspection links for one extract.

    ``silver`` is keyed by silver table name. The dated names are
    :data:`DATED_SILVER_TABLES` and the reference name is
    :data:`REFERENCE_SILVER_TABLES`. The caller has already limited each
    dated frame to one ``_extract_date``. These steps join on business
    keys only, so a second date in the same frame would match twice.

    ``sap_po_lines_quarantine`` is the rejected SAP lines, including
    ``_dq_rule``. It is not a silver table. An inspection of a rejected
    line is linked with no supplier, and the note is that rule.

    The crosswalk is the reviewed file in this package, not a silver
    table (ADR-022). ``load_commodity_crosswalk`` reads it from the
    module path so the same call works locally and in a Databricks Git
    folder.

    Suppliers are copied into a short frame before the link is built.
    The link joins that result in several places, and a reused matching
    recipe is copied into the plan at each join (ADR-024).
    """
    conformed_suppliers = _short_frame(
        build_conformed_suppliers(
            silver["sap_suppliers"],
            silver["oracle_suppliers"],
            silver["ref_supplier_xref_overrides"],
        )
    )
    crosswalk = load_commodity_crosswalk(spark)
    conformed_parts = build_conformed_parts(
        silver["sap_parts"],
        silver["oracle_parts"],
        crosswalk,
    )
    inspection_links = build_inspection_links(
        silver["qms_inspections"],
        silver["sap_po_lines"],
        silver["oracle_po_lines"],
        sap_po_lines_quarantine,
        silver["sap_parts"],
        silver["oracle_parts"],
        conformed_suppliers,
    )
    return ConformedBuild(
        conformed_suppliers=conformed_suppliers,
        conformed_parts=conformed_parts,
        ref_commodity_crosswalk=crosswalk,
        inspection_links=inspection_links,
        supplier_summary=supplier_match_summary(conformed_suppliers),
        inspection_summary=_inspection_summary(inspection_links),
    )
