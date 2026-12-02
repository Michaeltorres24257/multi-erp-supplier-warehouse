"""Build the whole silver layer in dependency order.

The notebook makes one call. The order is part of the result, so a local
test can check it: a purchase order looks up units, rates, and suppliers
that are already typed, receipts are netted from the clean goods
movements, and an Oracle receipt joins the clean PO lines (section 4.9).

Nothing here reads or writes a table. The caller has already limited each
bronze frame to one extract date. These steps join on business keys only,
so a second date in the same frame would match twice.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

from lakeview.dq import rule_results
from lakeview.silver_master import (
    build_oracle_parts,
    build_oracle_suppliers,
    build_sap_parts,
    build_sap_suppliers,
)
from lakeview.silver_oracle import (
    build_oracle_po_lines,
    build_oracle_receiving_transactions,
    explode_oracle_po_lines,
    oracle_po_line_rules,
    oracle_receiving_rules,
)
from lakeview.silver_qms import (
    build_qms_inspections,
    qms_blank_row,
    qms_inspection_rules,
)
from lakeview.silver_reference import (
    build_ref_fx_rates,
    build_ref_supplier_xref_overrides,
    build_ref_uom_conversions,
)
from lakeview.silver_sap import (
    build_sap_goods_movements,
    build_sap_po_lines,
    build_sap_receipts,
    sap_goods_movement_rules,
    sap_po_line_rules,
)

@dataclass(frozen=True)
class SilverBuild:
    """Every frame from one call to :func:`build_silver`.

    ``tables`` holds the 13 silver results, keyed by silver table name.
    ``quarantine`` holds the five tables that have REJECT rules.
    ``inputs`` is the frame that entered each of those five steps: the
    bronze table, except Oracle PO lines, which are counted after the
    explode and before the version split. ``rule_results`` stacks the
    audit of every table that has rules. A table with no rules is absent
    from that frame, because there is no check to count.
    """

    tables: dict[str, DataFrame]
    quarantine: dict[str, DataFrame]
    inputs: dict[str, DataFrame]
    rule_results: DataFrame


def _qms_business_columns(qms_inspections: DataFrame) -> list[str]:
    """Spreadsheet columns the blank rule is defined on.

    Lineage columns start with ``_``. :func:`rule_results` does not run
    the condition again; it counts the rule by name. The name has to be
    the same rule the builder applied, and that rule is built from these
    columns.
    """
    return [name for name in qms_inspections.columns if not name.startswith("_")]


def _union_rule_results(frames: list[DataFrame]) -> DataFrame:
    """Stack per-table audits into the one frame the notebook appends.

    Each call to :func:`rule_results` already carries its silver table
    name. The union keeps those names. The frames share one schema, so
    the stack does not rename or drop a column.
    """
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame)
    return combined


def build_silver(bronze: dict[str, DataFrame]) -> SilverBuild:
    """Run every silver builder in dependency order and collect the audit.

    Reference data is first, then supplier and part masters, because the
    purchase-order steps look those up. Goods movements follow the SAP
    lines, and receipts are netted from the movements that stayed in
    silver. Oracle lines are exploded before they are checked, so the
    recorded input is that exploded frame. Receiving then uses the clean
    lines. Inspections do not depend on the ERP tables.

    Duplicate checks come from ``split_duplicates``, not from a
    :class:`~lakeview.dq.Rule`, so their names are passed as
    ``extra_rule_names``. The audit table name is the silver table name.
    """
    ref_uom = build_ref_uom_conversions(bronze["ref_uom_conversions"])
    ref_fx = build_ref_fx_rates(bronze["ref_fx_rates"])
    ref_xref = build_ref_supplier_xref_overrides(
        bronze["ref_supplier_xref_overrides"]
    )

    sap_suppliers = build_sap_suppliers(bronze["sap_lfa1"])
    sap_parts = build_sap_parts(bronze["sap_mara"], bronze["sap_t023t"], ref_uom)
    oracle_suppliers = build_oracle_suppliers(bronze["oracle_ap_suppliers"])
    oracle_parts = build_oracle_parts(bronze["oracle_items"], ref_uom)

    sap_po_clean, sap_po_bad = build_sap_po_lines(
        bronze["sap_ekpo"],
        bronze["sap_ekko"],
        sap_suppliers,
        ref_uom,
        ref_fx,
    )
    movements_clean, movements_bad = build_sap_goods_movements(
        bronze["sap_mseg"],
        ref_uom,
    )
    receipts = build_sap_receipts(movements_clean)

    # The builder explodes again from the same bronze headers. This call
    # is the frame conservation counts: one row per header version and
    # line, before the superseded versions are removed.
    oracle_lines = explode_oracle_po_lines(bronze["oracle_purchase_orders"])
    oracle_po_clean, oracle_po_bad = build_oracle_po_lines(
        bronze["oracle_purchase_orders"],
        ref_uom,
        ref_fx,
    )
    receiving_clean, receiving_bad = build_oracle_receiving_transactions(
        bronze["oracle_rcv_transactions"],
        oracle_po_clean,
        ref_uom,
    )
    qms_clean, qms_bad = build_qms_inspections(bronze["qms_inspections"])

    tables = {
        "ref_uom_conversions": ref_uom,
        "ref_fx_rates": ref_fx,
        "ref_supplier_xref_overrides": ref_xref,
        "sap_suppliers": sap_suppliers,
        "sap_parts": sap_parts,
        "oracle_suppliers": oracle_suppliers,
        "oracle_parts": oracle_parts,
        "sap_po_lines": sap_po_clean,
        "sap_goods_movements": movements_clean,
        "sap_receipts": receipts,
        "oracle_po_lines": oracle_po_clean,
        "oracle_receiving_transactions": receiving_clean,
        "qms_inspections": qms_clean,
    }
    quarantine = {
        "sap_po_lines": sap_po_bad,
        "sap_goods_movements": movements_bad,
        "oracle_po_lines": oracle_po_bad,
        "oracle_receiving_transactions": receiving_bad,
        "qms_inspections": qms_bad,
    }
    inputs = {
        "sap_po_lines": bronze["sap_ekpo"],
        "sap_goods_movements": bronze["sap_mseg"],
        "oracle_po_lines": oracle_lines,
        "oracle_receiving_transactions": bronze["oracle_rcv_transactions"],
        "qms_inspections": bronze["qms_inspections"],
    }
    # Blank rows are a Rule. The repeated inspection id is not: the
    # duplicate split writes that name onto the copy it removes.
    qms_rules = [
        qms_blank_row(_qms_business_columns(bronze["qms_inspections"])),
        *qms_inspection_rules(),
    ]
    audits = [
        rule_results(
            sap_po_clean,
            sap_po_bad,
            "sap_po_lines",
            sap_po_line_rules(),
        ),
        rule_results(
            movements_clean,
            movements_bad,
            "sap_goods_movements",
            sap_goods_movement_rules(),
            extra_rule_names=["sap_mseg_duplicate_row"],
        ),
        rule_results(
            oracle_po_clean,
            oracle_po_bad,
            "oracle_po_lines",
            oracle_po_line_rules(),
            extra_rule_names=["oracle_po_superseded_version"],
        ),
        rule_results(
            receiving_clean,
            receiving_bad,
            "oracle_receiving_transactions",
            oracle_receiving_rules(),
        ),
        rule_results(
            qms_clean,
            qms_bad,
            "qms_inspections",
            qms_rules,
            extra_rule_names=["qms_duplicate_inspection_id"],
        ),
    ]
    return SilverBuild(
        tables=tables,
        quarantine=quarantine,
        inputs=inputs,
        rule_results=_union_rule_results(audits),
    )


def conservation_report(build: SilverBuild) -> list[dict]:
    """One row per quarantining table: input equals silver plus quarantine.

    The list follows ``build.quarantine``, which is the order those
    steps run. ``balanced`` is that equality (ADR-017). A row that fails
    two REJECT rules is still one quarantined row, so this check counts
    rows, not how many rules fired.
    """
    report: list[dict] = []
    for name in build.quarantine:
        input_rows = build.inputs[name].count()
        clean_rows = build.tables[name].count()
        quarantined_rows = build.quarantine[name].count()
        report.append(
            {
                "table_name": name,
                "input_rows": input_rows,
                "clean_rows": clean_rows,
                "quarantined_rows": quarantined_rows,
                "balanced": input_rows == clean_rows + quarantined_rows,
            }
        )
    return report
