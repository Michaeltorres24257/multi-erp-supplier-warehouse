"""Write the clean canonical truth, used ONLY by tests to check pipeline answers.

The pipeline must never read these files. They exist so we can prove the
warehouse is right: e.g. "on-time delivery for supplier X in gold equals the
value the simulation actually produced".
"""

from __future__ import annotations

from pathlib import Path

from .ids import source_po_number
from .simulate import Simulation
from .world import World
from .writers import write_csv


def render(world: World, sim: Simulation, out: Path) -> dict:
    files = {}
    files["suppliers.csv"] = write_csv(
        out / "suppliers.csv",
        ["supplier_id", "legal_name", "country", "currency", "sap_lifnr", "oracle_vendor_id",
         "sap_name", "oracle_name", "hard_match", "on_time_rate", "reject_rate",
         "lead_time_days", "degrades"],
        ([s.supplier_id, s.legal_name, s.country, s.currency, s.sap_lifnr or "",
          s.oracle_vendor_id or "", s.sap_name or "", s.oracle_name or "", s.hard_match,
          s.on_time_rate, s.reject_rate, s.lead_time_days, s.degrades]
         for s in world.suppliers))

    files["parts.csv"] = write_csv(
        out / "parts.csv",
        ["part_id", "description", "commodity", "measure", "unit_cost_usd", "sap_matnr",
         "oracle_item_id", "oracle_item_num"],
        ([p.part_id, p.description, p.commodity, p.measure, p.unit_cost_usd,
          p.sap_matnr or "", p.oracle_item_id or "", p.oracle_item_num or ""]
         for p in world.parts))

    def line_row(ln):
        final = ln.final_receipt_date
        on_time = "" if final is None else final <= ln.promised_date
        return [ln.system, ln.po_id, source_po_number(ln.system, ln.po_id), ln.line_no,
                ln.supplier_id, ln.part_id, ln.po_date, ln.promised_date, ln.qty,
                ln.unit_price, ln.currency, ln.cancelled, ln.received_qty, final or "", on_time]

    files["po_lines.csv"] = write_csv(
        out / "po_lines.csv",
        ["system", "po_id", "source_po_number", "line_no", "supplier_id", "part_id", "po_date",
         "promised_date", "qty", "unit_price", "currency", "cancelled", "received_qty",
         "final_receipt_date", "on_time"],
        (line_row(ln) for ln in sim.lines))

    files["receipts.csv"] = write_csv(
        out / "receipts.csv",
        ["receipt_id", "system", "po_id", "line_no", "qty", "receipt_date",
         "reversed_and_reposted"],
        ([r.receipt_id, r.system, r.po_id, r.line_no, r.qty, r.receipt_date,
          r.reversed_and_reposted] for r in sim.receipts))

    files["inspections.csv"] = write_csv(
        out / "inspections.csv",
        ["inspection_id", "receipt_id", "inspection_date", "qty_inspected", "qty_rejected",
         "result", "defect_code"],
        ([i.inspection_id, i.receipt_id, i.inspection_date, i.qty_inspected, i.qty_rejected,
          i.result, i.defect_code or ""] for i in sim.inspections))
    return {"files": files}
