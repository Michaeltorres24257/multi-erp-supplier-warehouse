"""Render the West plant's data the way an Oracle E-Business Suite API export looks.

Oracle quirks reproduced on purpose:
  * JSON Lines files (one record per line), as if pulled from a REST API.
  * Purchase orders are NESTED: each header carries an array of LINES.
  * Integer surrogate keys (VENDOR_ID, ITEM_ID) separate from display numbers (SEGMENT1).
  * The manufacturer part number lives in a flexfield, ATTRIBUTE1.
  * Item UOM is a code ("Ea") but PO lines use the long name ("Each").
  * Timestamps are ISO-8601 with a Central-time offset (-06:00).
  * Records are exported every time they change, so the same PO can appear more
    than once; the row with the latest LAST_UPDATE_DATE wins.
  * Receiving transactions: RECEIVE and RETURN TO VENDOR.
"""

from __future__ import annotations

import copy
import random
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from . import catalog
from .config import GeneratorConfig
from .ids import oracle_po_header_id, oracle_po_line_id, oracle_po_number
from .simulate import Simulation
from .world import World
from .writers import write_jsonl

CST = timezone(timedelta(hours=-6))


def _ts(d: date, rng: random.Random, start_hour: int = 6, end_hour: int = 17) -> str:
    t = time(rng.randint(start_hour, end_hour), rng.randint(0, 59), rng.randint(0, 59))
    return datetime.combine(d, t, CST).isoformat()


def render(world: World, sim: Simulation, cfg: GeneratorConfig, rng: random.Random,
           out: Path) -> dict:
    manifest: dict = {"files": {}, "defects": {}}
    first_day = cfg.extract_date - timedelta(days=cfg.history_days)

    # ---- Suppliers
    manifest["files"]["ap_suppliers.jsonl"] = write_jsonl(out / "ap_suppliers.jsonl", (
        {"VENDOR_ID": s.oracle_vendor_id, "SEGMENT1": s.oracle_vendor_num,
         "VENDOR_NAME": s.oracle_name, "VENDOR_TYPE_LOOKUP_CODE": "VENDOR",
         "ENABLED_FLAG": "Y", "COUNTRY": s.country, "CITY": s.city,
         "CREATION_DATE": _ts(first_day - timedelta(days=rng.randint(30, 2000)), rng)}
        for s in world.suppliers if s.in_erp_b))

    # ---- Items
    manifest["files"]["mtl_system_items.jsonl"] = write_jsonl(out / "mtl_system_items.jsonl", (
        {"INVENTORY_ITEM_ID": p.oracle_item_id, "ORGANIZATION_ID": 204,
         "SEGMENT1": p.oracle_item_num, "DESCRIPTION": p.description,
         "PRIMARY_UOM_CODE": catalog.ORACLE_UOM_CODE[p.measure],
         "ITEM_CATEGORY": catalog.COMMODITIES[p.commodity]["oracle_category"],
         "ATTRIBUTE1": p.part_id, "INVENTORY_ITEM_STATUS_CODE": "Active"}
        for p in world.parts if "B" in p.systems))

    # ---- Purchase orders (nested header -> lines)
    lines = [ln for ln in sim.lines if ln.system == "B"]
    pos: dict[str, dict] = {}
    for ln in lines:
        part = world.part(ln.part_id)
        po = pos.setdefault(ln.po_id, {
            "PO_HEADER_ID": oracle_po_header_id(ln.po_id),
            "SEGMENT1": oracle_po_number(ln.po_id),
            "VENDOR_ID": world.supplier(ln.supplier_id).oracle_vendor_id,
            "ORG_ID": 204, "CURRENCY_CODE": ln.currency, "AUTHORIZATION_STATUS": "APPROVED",
            "CREATION_DATE": _ts(ln.po_date, rng),
            "LAST_UPDATE_DATE": None, "LINES": []})
        po["LINES"].append({
            "PO_LINE_ID": oracle_po_line_id(ln.po_id, ln.line_no), "LINE_NUM": ln.line_no,
            "ITEM_ID": part.oracle_item_id, "QUANTITY": ln.qty,
            "UNIT_MEAS_LOOKUP_CODE": catalog.ORACLE_UOM_NAME[part.measure],
            "UNIT_PRICE": round(ln.unit_price, 4),
            "PROMISED_DATE": datetime.combine(ln.promised_date, time(0), CST).isoformat(),
            "CANCEL_FLAG": "Y" if ln.cancelled else "N"})

    for po in pos.values():
        created = datetime.fromisoformat(po["CREATION_DATE"])
        po["LAST_UPDATE_DATE"] = (created + timedelta(hours=rng.randint(1, 72))).isoformat()

    # Defect: some POs exported twice. The older version has a different quantity
    # and is still IN PROCESS; the newer (approved) version is the truth.
    records = list(pos.values())
    versioned = rng.sample(records, round(len(records) * cfg.oracle_po_version_rate))
    for po in versioned:
        old = copy.deepcopy(po)
        old["AUTHORIZATION_STATUS"] = "IN PROCESS"
        old["LAST_UPDATE_DATE"] = (datetime.fromisoformat(po["LAST_UPDATE_DATE"])
                                   - timedelta(hours=rng.randint(2, 48))).isoformat()
        old["LINES"][0]["QUANTITY"] = old["LINES"][0]["QUANTITY"] * rng.choice([0.5, 2, 1.5])
        records.insert(rng.randrange(len(records)), old)
    manifest["defects"]["po_multiple_versions"] = {
        "description": "Same PO_HEADER_ID exported twice; keep latest LAST_UPDATE_DATE",
        "count": len(versioned), "keys": [po["PO_HEADER_ID"] for po in versioned]}
    manifest["files"]["purchase_orders.jsonl"] = write_jsonl(out / "purchase_orders.jsonl",
                                                             records)

    # ---- Receiving transactions
    line_idx = {(ln.po_id, ln.line_no): ln for ln in lines}
    txns: list[dict] = []
    txn_id = 900000
    for rec in sorted((r for r in sim.receipts if r.system == "B"), key=lambda r: r.receipt_date):
        ln = line_idx[(rec.po_id, rec.line_no)]
        uom = catalog.ORACLE_UOM_NAME[world.part(ln.part_id).measure]
        txn_id += rng.randint(1, 9)
        txns.append({"TRANSACTION_ID": txn_id, "TRANSACTION_TYPE": "RECEIVE",
                     "PO_HEADER_ID": oracle_po_header_id(rec.po_id),
                     "PO_LINE_ID": oracle_po_line_id(rec.po_id, rec.line_no),
                     "QUANTITY": rec.qty, "UNIT_OF_MEASURE": uom,
                     "TRANSACTION_DATE": _ts(rec.receipt_date, rng), "ORGANIZATION_ID": 204,
                     "_po_date": ln.po_date})
        insp = rec.inspection
        if insp and insp.result == "FAIL":
            txn_id += rng.randint(1, 9)
            txns.append({"TRANSACTION_ID": txn_id, "TRANSACTION_TYPE": "RETURN TO VENDOR",
                         "PO_HEADER_ID": oracle_po_header_id(rec.po_id),
                         "PO_LINE_ID": oracle_po_line_id(rec.po_id, rec.line_no),
                         "QUANTITY": float(insp.qty_rejected), "UNIT_OF_MEASURE": uom,
                         "TRANSACTION_DATE": _ts(insp.inspection_date, rng),
                         "ORGANIZATION_ID": 204, "_po_date": ln.po_date})

    # Defect: a few receipts keyed with a date before the PO even existed.
    receives = [t for t in txns if t["TRANSACTION_TYPE"] == "RECEIVE"]
    bad = rng.sample(receives, cfg.oracle_bad_receipt_dates)
    for t in bad:
        t["TRANSACTION_DATE"] = _ts(t["_po_date"] - timedelta(days=rng.randint(5, 40)), rng)
    manifest["defects"]["receipt_before_po"] = {
        "description": "RECEIVE TRANSACTION_DATE earlier than PO CREATION_DATE",
        "count": len(bad), "keys": [t["TRANSACTION_ID"] for t in bad]}
    for t in txns:
        del t["_po_date"]
    manifest["files"]["rcv_transactions.jsonl"] = write_jsonl(out / "rcv_transactions.jsonl",
                                                              txns)
    return manifest
