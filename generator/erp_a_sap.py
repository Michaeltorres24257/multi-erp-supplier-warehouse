"""Render the East plant's data the way an SAP ECC table extract looks.

SAP quirks reproduced on purpose (each is something the pipeline must handle):
  * Technical German column names (LIFNR, MATNR, EBELN, MENGE ...).
  * Semicolon-delimited files.
  * Zero-padded keys: MATNR is 18 chars, LIFNR 10 chars.
  * Dates as YYYYMMDD strings; an empty date is '00000000', not NULL.
  * Metric/German units: ST (piece), KG, M.
  * Price per price unit: NETPR is the price for PEINH units (fasteners: per 100).
  * Deleted PO lines stay in the table with LOEKZ = 'L'.
  * Goods movements: 101 = receipt, 102 = reversal of a receipt, 122 = return to vendor.
  * Header (EKKO) and item (EKPO) are separate tables.
"""

from __future__ import annotations

import random
from datetime import date, timedelta
from pathlib import Path

from . import catalog
from .config import GeneratorConfig
from .ids import sap_ebeln, sap_ebelp
from .simulate import Simulation
from .world import World
from .writers import write_csv

D = ";"


def _d(x: date | None) -> str:
    return x.strftime("%Y%m%d") if x else "00000000"


def render(world: World, sim: Simulation, cfg: GeneratorConfig, rng: random.Random,
           out: Path) -> dict:
    manifest: dict = {"files": {}, "defects": {}}
    first_day = cfg.extract_date - timedelta(days=cfg.history_days)

    # ---- LFA1: vendor master
    vendors = [s for s in world.suppliers if s.in_erp_a]
    manifest["files"]["LFA1.csv"] = write_csv(
        out / "LFA1.csv", ["LIFNR", "NAME1", "LAND1", "ORT01", "ERDAT"],
        ([s.sap_lifnr, s.sap_name, s.country, s.city,
          _d(first_day - timedelta(days=rng.randint(30, 2000)))] for s in vendors), D)

    # ---- T023T: material group texts
    manifest["files"]["T023T.csv"] = write_csv(
        out / "T023T.csv", ["MATKL", "WGBEZ"],
        ([c["sap_matkl"], name.replace("_", " ").title()]
         for name, c in catalog.COMMODITIES.items()), D)

    # ---- MARA: material master (MAKTX really lives in MAKT; flattened for simplicity)
    materials = [p for p in world.parts if "A" in p.systems]
    manifest["files"]["MARA.csv"] = write_csv(
        out / "MARA.csv", ["MATNR", "MAKTX", "MATKL", "MEINS", "MFRPN", "ERSDA"],
        ([p.sap_matnr, p.description.upper()[:40],
          catalog.COMMODITIES[p.commodity]["sap_matkl"], catalog.SAP_UOM[p.measure],
          p.part_id, _d(first_day - timedelta(days=rng.randint(30, 1500)))]
         for p in materials), D)

    lines = [ln for ln in sim.lines if ln.system == "A"]

    # ---- EKKO: PO headers (+ orphan-vendor defect)
    headers: dict[str, list] = {}
    for ln in lines:
        if ln.po_id not in headers:
            headers[ln.po_id] = [sap_ebeln(ln.po_id), "1000", "NB",
                                 world.supplier(ln.supplier_id).sap_lifnr, _d(ln.po_date),
                                 ln.currency, rng.choice(["JSMITH", "KLEE", "BPATEL", "MGARCIA"])]
    orphan_pos = rng.sample(sorted(headers), cfg.sap_orphan_vendor_headers)
    for i, po_id in enumerate(orphan_pos):
        headers[po_id][3] = f"{9990000 + i:010d}"      # vendor that doesn't exist in LFA1
    manifest["defects"]["orphan_vendor_po"] = {
        "description": "EKKO.LIFNR has no match in LFA1",
        "count": len(orphan_pos), "keys": [sap_ebeln(p) for p in orphan_pos]}
    manifest["files"]["EKKO.csv"] = write_csv(
        out / "EKKO.csv", ["EBELN", "BUKRS", "BSART", "LIFNR", "BEDAT", "WAERS", "ERNAM"],
        headers.values(), D)

    # ---- EKPO: PO items (+ null-date and zero-qty defects)
    null_dates, zero_qty, ekpo_rows = [], [], []
    for ln in lines:
        part = world.part(ln.part_id)
        factor = catalog.SAP_TO_CANONICAL[part.measure]
        peinh = catalog.COMMODITIES[part.commodity]["sap_price_unit"]
        menge = round(ln.qty / factor, 3)
        netpr = round(ln.unit_price * factor * peinh, 2)
        eindt = _d(ln.promised_date)
        key = f"{sap_ebeln(ln.po_id)}/{sap_ebelp(ln.line_no)}"
        if rng.random() < cfg.sap_null_date_rate:
            eindt = "00000000"
            null_dates.append(key)
        elif rng.random() < cfg.sap_zero_qty_rate:
            menge = 0.0
            zero_qty.append(key)
        ekpo_rows.append([sap_ebeln(ln.po_id), sap_ebelp(ln.line_no), part.sap_matnr, "1000",
                          f"{menge:.3f}", catalog.SAP_UOM[part.measure], f"{netpr:.2f}", peinh,
                          eindt, "L" if ln.cancelled else ""])
    manifest["defects"]["null_delivery_date"] = {
        "description": "EKPO.EINDT = '00000000' (no promised date)",
        "count": len(null_dates), "keys": null_dates}
    manifest["defects"]["zero_quantity"] = {
        "description": "EKPO.MENGE = 0", "count": len(zero_qty), "keys": zero_qty}
    manifest["files"]["EKPO.csv"] = write_csv(
        out / "EKPO.csv", ["EBELN", "EBELP", "MATNR", "WERKS", "MENGE", "MEINS", "NETPR",
                           "PEINH", "EINDT", "LOEKZ"], ekpo_rows, D)

    # ---- MSEG: goods movements (101 / 102 / 122) + duplicate-row defect
    line_idx = {(ln.po_id, ln.line_no): ln for ln in lines}
    mseg: list[list] = []
    doc = 5000000000

    def movement(bwart: str, rec, qty_canonical: float, when: date) -> None:
        nonlocal doc
        doc += 1
        ln = line_idx[(rec.po_id, rec.line_no)]
        part = world.part(ln.part_id)
        factor = catalog.SAP_TO_CANONICAL[part.measure]
        mseg.append([str(doc), when.year, "0001", bwart, sap_ebeln(rec.po_id),
                     sap_ebelp(rec.line_no), part.sap_matnr, "1000",
                     f"{qty_canonical / factor:.3f}", catalog.SAP_UOM[part.measure], _d(when)])

    reversals = 0
    for rec in sorted((r for r in sim.receipts if r.system == "A"), key=lambda r: r.receipt_date):
        if rec.reversed_and_reposted:
            movement("101", rec, rec.qty, rec.receipt_date)
            movement("102", rec, rec.qty, rec.receipt_date)
            reversals += 1
        movement("101", rec, rec.qty, rec.receipt_date)
        insp = rec.inspection
        if insp and insp.result == "FAIL":
            movement("122", rec, float(insp.qty_rejected), insp.inspection_date)

    dup_count = round(len(mseg) * cfg.sap_duplicate_mseg_rate)
    dup_docs = []
    for row in rng.sample(mseg, dup_count):
        mseg.insert(rng.randrange(len(mseg)), list(row))
        dup_docs.append(row[0])
    manifest["defects"]["duplicate_goods_movements"] = {
        "description": "Exact duplicate MSEG rows (extract re-sent)",
        "count": dup_count, "keys": dup_docs}
    manifest["business_rules"] = {
        "reversed_receipts_102": reversals,
        "deleted_po_lines_loekz": sum(ln.cancelled for ln in lines)}
    manifest["files"]["MSEG.csv"] = write_csv(
        out / "MSEG.csv", ["MBLNR", "MJAHR", "ZEILE", "BWART", "EBELN", "EBELP", "MATNR",
                           "WERKS", "MENGE", "MEINS", "BUDAT"], mseg, D)
    return manifest
