"""Simulate 18 months of purchasing: POs, deliveries, inspections, returns.

Output is canonical "truth" (USD-neutral prices in PO currency, canonical units,
real dates). ERP renderers turn it into source-system files; the truth is also
written to data/_truth/ so later pipeline tests can check their answers.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

from . import catalog
from .config import GeneratorConfig
from .world import World

DEGRADE_WINDOW_DAYS = 180


@dataclass
class POLine:
    system: str
    po_id: str                 # canonical PO id, e.g. A-000123
    line_no: int               # 1, 2, 3 ... (each ERP renders its own numbering)
    supplier_id: str
    part_id: str
    po_date: date
    currency: str
    qty: float                 # canonical units
    unit_price: float          # in PO currency, per canonical unit
    promised_date: date
    cancelled: bool = False
    receipts: list["Receipt"] = field(default_factory=list)

    @property
    def received_qty(self) -> float:
        return sum(r.qty for r in self.receipts)

    @property
    def final_receipt_date(self) -> date | None:
        """Date the line became fully received, else None."""
        if self.cancelled or self.received_qty < self.qty - 1e-9:
            return None
        return max(r.receipt_date for r in self.receipts)


@dataclass
class Receipt:
    receipt_id: str
    system: str
    po_id: str
    line_no: int
    qty: float
    receipt_date: date
    reversed_and_reposted: bool = False   # SAP: 101, then 102, then 101 again
    inspection: "Inspection | None" = None


@dataclass
class Inspection:
    inspection_id: str
    receipt_id: str
    inspection_date: date
    qty_inspected: int
    qty_rejected: int
    result: str                # PASS | CONDITIONAL | FAIL
    defect_code: str | None
    inspector: str


@dataclass
class Simulation:
    lines: list[POLine]
    receipts: list[Receipt]
    inspections: list[Inspection]
    fx_rates: dict[tuple[str, str], float]   # (YYYY-MM, currency) -> USD per 1 unit


def _fx_table(cfg: GeneratorConfig, rng: random.Random) -> dict[tuple[str, str], float]:
    start = cfg.extract_date - timedelta(days=cfg.history_days + 60)
    rates = {"EUR": 1.08, "GBP": 1.27}
    table: dict[tuple[str, str], float] = {}
    d = date(start.year, start.month, 1)
    while d <= cfg.extract_date:
        for cur in rates:
            rates[cur] *= 1 + rng.gauss(0, 0.012)       # small monthly random walk
            table[(d.strftime("%Y-%m"), cur)] = round(rates[cur], 4)
        table[(d.strftime("%Y-%m"), "USD")] = 1.0
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return table


def _qty(commodity: str, rng: random.Random) -> float:
    lo, hi, step = catalog.COMMODITIES[commodity]["qty"]
    return float(rng.randrange(lo, hi + 1, step))


def simulate(world: World, cfg: GeneratorConfig, rng: random.Random) -> Simulation:
    fx = _fx_table(cfg, rng)
    lines: list[POLine] = []
    receipts: list[Receipt] = []
    inspections: list[Inspection] = []
    first_day = cfg.extract_date - timedelta(days=cfg.history_days)

    for system, n_headers in (("A", cfg.n_po_headers_a), ("B", cfg.n_po_headers_b)):
        # Suppliers with something to sell at this plant; busier suppliers get more POs.
        active = [sid for (sys_, sid) in world.sources if sys_ == system]
        weights = [len(world.sources[(system, sid)]) for sid in active]
        po_dates = sorted(first_day + timedelta(days=rng.randrange(cfg.history_days))
                          for _ in range(n_headers))
        for h, po_date in enumerate(po_dates, start=1):
            sid = rng.choices(active, weights)[0]
            sup = world.supplier(sid)
            currency = sup.currency if system == "A" else "USD"   # West plant pays in USD
            po_id = f"{system}-{h:06d}"
            catalog_parts = world.sources[(system, sid)]
            n_lines = min(len(catalog_parts), rng.choice([1, 1, 2, 2, 3, 4, 5]))
            for line_no, pid in enumerate(rng.sample(catalog_parts, n_lines), start=1):
                part = world.part(pid)
                usd = part.unit_cost_usd * rng.uniform(0.92, 1.12)
                rate = fx[(po_date.strftime("%Y-%m"), currency)]
                promised = po_date + timedelta(days=sup.lead_time_days + rng.randint(-3, 7))
                line = POLine(system=system, po_id=po_id, line_no=line_no, supplier_id=sid,
                              part_id=pid, po_date=po_date, currency=currency,
                              qty=_qty(part.commodity, rng),
                              unit_price=round(usd / rate, 4), promised_date=promised)
                lines.append(line)
                _deliver(line, world, cfg, rng, receipts, inspections)

    return Simulation(lines=lines, receipts=receipts, inspections=inspections, fx_rates=fx)


def _deliver(line: POLine, world: World, cfg: GeneratorConfig, rng: random.Random,
             receipts: list[Receipt], inspections: list[Inspection]) -> None:
    sup = world.supplier(line.supplier_id)
    recent = line.promised_date >= cfg.extract_date - timedelta(days=DEGRADE_WINDOW_DAYS)
    on_time_rate = 0.55 if (sup.degrades and recent) else sup.on_time_rate
    reject_rate = sup.reject_rate * (5 if (sup.degrades and recent) else 1)

    if rng.random() < cfg.cancel_rate:
        line.cancelled = True
        return
    if line.promised_date < cfg.extract_date and rng.random() < cfg.stuck_open_rate:
        return   # past due, never shipped: shows up as past-due backlog

    if rng.random() < on_time_rate:
        arrival = line.promised_date - timedelta(days=rng.randint(0, 5))
    else:
        arrival = line.promised_date + timedelta(days=round(rng.triangular(1, 45, 4)))
    arrival = max(arrival, line.po_date + timedelta(days=1))

    shipments = [(line.qty, arrival)]
    if rng.random() < cfg.partial_receipt_rate and line.qty >= 2:
        first = round(line.qty * rng.uniform(0.4, 0.8))
        shipments = [(float(first), arrival),
                     (line.qty - first, arrival + timedelta(days=rng.randint(3, 20)))]

    for qty, when in shipments:
        if when > cfg.extract_date:
            break   # hasn't arrived yet as of the extract
        rec = Receipt(receipt_id=f"R{len(receipts) + 1:07d}", system=line.system,
                      po_id=line.po_id, line_no=line.line_no, qty=qty, receipt_date=when,
                      reversed_and_reposted=(line.system == "A"
                                             and rng.random() < cfg.sap_reversal_rate))
        line.receipts.append(rec)
        receipts.append(rec)

        part = world.part(line.part_id)
        if rng.random() < catalog.COMMODITIES[part.commodity]["inspect_rate"]:
            sample = int(min(qty, rng.choice([5, 10, 20, 32, 50, 80])))
            rejected = sum(rng.random() < reject_rate for _ in range(sample))
            result = "PASS" if rejected == 0 else ("CONDITIONAL" if rejected / sample < 0.05
                                                  else "FAIL")
            insp = Inspection(
                inspection_id=f"QI-{len(inspections) + 1:06d}", receipt_id=rec.receipt_id,
                inspection_date=min(when + timedelta(days=rng.randint(0, 3)), cfg.extract_date),
                qty_inspected=sample, qty_rejected=rejected, result=result,
                defect_code=rng.choice(catalog.QMS_DEFECT_CODES) if rejected else None,
                inspector=rng.choice(catalog.QMS_INSPECTORS))
            rec.inspection = insp
            inspections.append(insp)
