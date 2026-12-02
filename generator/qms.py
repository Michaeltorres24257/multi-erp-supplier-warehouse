"""Render receiving inspections as the Quality team's shared spreadsheet export.

This is the "messy flat file" every company has. Quirks reproduced on purpose:
  * Header with spaces and a trailing space ("Qty Inspected ").
  * Three different date formats in the same column.
  * Supplier typed by hand: abbreviations, upper case, and occasional typos.
  * "Part #" may be the SAP material number (leading zeros dropped by Excel),
    the Oracle item number, or the manufacturer part number.
  * Plant written several ways ("East", "Plant 1000", "NF").
  * Result spelled many ways (Pass / PASS / Accepted / UAI / Rejected ...).
  * PO number sometimes blank.
  * Defects: rejected > inspected, fully blank rows, duplicate inspection ids.
"""

from __future__ import annotations

import random
from pathlib import Path

from .config import GeneratorConfig
from .ids import source_po_number
from .simulate import Simulation
from .world import World
from .writers import write_csv

HEADER = ["Inspection ID", "Insp Date", "Supplier", "PO Number", "Part #", "Plant",
          "Qty Inspected ", "Qty Rejected", "Result", "Defect Code", "Inspector", "Notes"]

DATE_FORMATS = ["%m/%d/%Y", "%Y-%m-%d", "%d-%b-%y"]
RESULT_SPELLINGS = {
    "PASS": ["Pass", "PASS", "pass", "Accepted"],
    "CONDITIONAL": ["Conditional", "Cond. Accept", "UAI"],   # UAI = use-as-is (MRB decision)
    "FAIL": ["Fail", "FAIL", "Rejected", "REJECT"],
}
PLANT_SPELLINGS = {"A": ["East", "Plant 1000", "NF", "East Plant"],
                   "B": ["West", "Plant 204", "Wichita", "West Plant"]}
NOTES = ["", "", "", "", "Cert of conformance missing, received later", "Rush order",
         "Sample size per AQL 1.0", "Re-inspected after rework", "Packaging damaged"]


def _typed_supplier(legal: str, rng: random.Random) -> str:
    words = legal.replace(",", "").split()
    r = rng.random()
    if r < 0.35:
        return legal
    if r < 0.55:
        return " ".join(words[:-1])                  # drop "Inc." etc.
    if r < 0.75:
        return legal.upper()
    if r < 0.90:
        return " ".join(words[:2])                   # short form, e.g. "Apex Bearing"
    return " ".join(words[:-1]) + "."


def _typo(name: str, rng: random.Random) -> str:
    chars = list(name)
    for _ in range(3):                               # mangle enough that it can't match
        i = rng.randrange(1, len(chars) - 1)
        chars[i], chars[i + 1] = chars[i + 1], chars[i]
    return "".join(chars).replace("e", "", 1)


def render(world: World, sim: Simulation, cfg: GeneratorConfig, rng: random.Random,
           out: Path) -> dict:
    manifest: dict = {"files": {}, "defects": {}}
    receipt_idx = {r.receipt_id: r for r in sim.receipts}
    line_idx = {(ln.po_id, ln.line_no): ln for ln in sim.lines}

    rows: list[list] = []
    typos = []
    for insp in sim.inspections:
        rec = receipt_idx[insp.receipt_id]
        ln = line_idx[(rec.po_id, rec.line_no)]
        sup, part = world.supplier(ln.supplier_id), world.part(ln.part_id)

        supplier_text = _typed_supplier(sup.legal_name, rng)
        if rng.random() < cfg.qms_typo_supplier_rate:
            supplier_text = _typo(supplier_text, rng)
            typos.append(insp.inspection_id)

        if rec.system == "A":
            part_ref = rng.choice([str(int(part.sap_matnr)), part.part_id])
        else:
            part_ref = rng.choice([part.oracle_item_num, part.part_id])

        rows.append([
            insp.inspection_id,
            insp.inspection_date.strftime(rng.choice(DATE_FORMATS)),
            supplier_text,
            "" if rng.random() < 0.10 else source_po_number(rec.system, rec.po_id),
            part_ref,
            rng.choice(PLANT_SPELLINGS[rec.system]),
            insp.qty_inspected,
            insp.qty_rejected,
            rng.choice(RESULT_SPELLINGS[insp.result]),
            insp.defect_code or "",
            insp.inspector,
            rng.choice(NOTES),
        ])

    manifest["defects"]["unmatchable_supplier_name"] = {
        "description": "Supplier name typo too severe for rule-based matching",
        "count": len(typos), "keys": typos}

    bad_qty = rng.sample([r for r in rows if r[7] == 0], cfg.qms_bad_qty_rows)
    for r in bad_qty:
        r[7] = r[6] + rng.randint(1, 10)               # rejected > inspected
    manifest["defects"]["rejected_exceeds_inspected"] = {
        "description": "Qty Rejected greater than Qty Inspected",
        "count": len(bad_qty), "keys": [r[0] for r in bad_qty]}

    dups = rng.sample(rows, cfg.qms_duplicate_ids)
    for r in dups:
        copy_ = list(r)
        copy_[11] = "Entered twice"
        rows.insert(rng.randrange(len(rows)), copy_)
    manifest["defects"]["duplicate_inspection_id"] = {
        "description": "Same Inspection ID appears twice",
        "count": len(dups), "keys": [r[0] for r in dups]}

    for _ in range(cfg.qms_blank_rows):
        rows.insert(rng.randrange(len(rows)), [""] * len(HEADER))
    manifest["defects"]["blank_rows"] = {
        "description": "Completely empty spreadsheet rows", "count": cfg.qms_blank_rows,
        "keys": []}

    manifest["files"]["supplier_inspections.csv"] = write_csv(
        out / "supplier_inspections.csv", HEADER, rows)
    return manifest
