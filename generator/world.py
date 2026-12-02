"""The "real world" behind the source systems: suppliers, parts and who sells what.

Nothing in this module knows about SAP or Oracle formats. It creates one clean,
canonical truth. The ERP modules then render that truth the way each system
would store it (different IDs, names, units), which is exactly the mess a data
engineer has to reconcile.
"""

from __future__ import annotations

import random
import re
from dataclasses import dataclass, field

from . import catalog
from .config import GeneratorConfig


@dataclass
class Supplier:
    supplier_id: str            # canonical "golden" id (SUP-0001). Never appears in a source.
    legal_name: str
    country: str
    city: str
    currency: str
    commodities: list[str]
    on_time_rate: float         # probability a line arrives by the promised date
    reject_rate: float          # probability an inspected unit is rejected
    lead_time_days: int
    degrades: bool              # performance drops in the last ~6 months
    in_erp_a: bool = False
    in_erp_b: bool = False
    hard_match: bool = False    # Oracle name can't be matched to SAP name by rules
    sap_lifnr: str | None = None
    oracle_vendor_id: int | None = None
    oracle_vendor_num: str | None = None
    sap_name: str | None = None
    oracle_name: str | None = None


@dataclass
class Part:
    part_id: str                # canonical id == manufacturer part number
    description: str
    commodity: str
    measure: str                # count | weight | length
    unit_cost_usd: float        # per canonical unit (EA / LB / FT)
    systems: set[str] = field(default_factory=set)   # {"A"}, {"B"} or {"A","B"}
    sap_matnr: str | None = None
    oracle_item_id: int | None = None
    oracle_item_num: str | None = None


@dataclass
class World:
    suppliers: list[Supplier]
    parts: list[Part]
    # (system, supplier_id) -> list of part_ids that supplier sells to that plant
    sources: dict[tuple[str, str], list[str]]

    def supplier(self, supplier_id: str) -> Supplier:
        return self._sup_idx[supplier_id]

    def part(self, part_id: str) -> Part:
        return self._part_idx[part_id]

    def __post_init__(self) -> None:
        self._sup_idx = {s.supplier_id: s for s in self.suppliers}
        self._part_idx = {p.part_id: p for p in self.parts}


# --------------------------------------------------------------------------- names

def _sap_name(legal: str) -> str:
    """SAP NAME1: upper case, punctuation stripped, max 35 chars (a real SAP limit)."""
    cleaned = re.sub(r"[.,]", "", legal).upper()
    return cleaned[:35].rstrip()


def _oracle_name(legal: str, rng: random.Random, hard: bool) -> str:
    """Oracle VENDOR_NAME: usually close to legal name, but entered by a different team."""
    if hard:
        # Different team set up the vendor under an abbreviation / DBA name.
        words = [w for w in re.sub(r"[.,&]", "", legal).split()
                 if w not in {"Inc", "LLC", "Corp", "Co", "Incorporated", "Corporation",
                              "GmbH", "Ltd"}]
        initials = "".join(w[0] for w in words[:-1]).upper()
        return f"{initials} {words[-1]}"
    variant = rng.random()
    if variant < 0.4:
        return legal
    if variant < 0.7:
        return legal.replace(",", "")
    if variant < 0.85:
        return legal.replace("Inc.", "Incorporated").replace("Corp.", "Corporation")
    return legal.replace("&", "and")


# --------------------------------------------------------------------------- build

def build_world(cfg: GeneratorConfig, rng: random.Random) -> World:
    suppliers = _build_suppliers(cfg, rng)
    parts = _build_parts(cfg, rng)
    sources = _assign_sources(parts, suppliers, rng)
    _pick_degrading_suppliers(suppliers, sources, cfg, rng)
    _assign_system_ids(suppliers, parts, sources, cfg, rng)
    return World(suppliers=suppliers, parts=parts, sources=sources)


def _build_suppliers(cfg: GeneratorConfig, rng: random.Random) -> list[Supplier]:
    commodity_names = list(catalog.COMMODITIES)
    used_names: set[str] = set()
    suppliers: list[Supplier] = []

    for i in range(cfg.n_suppliers):
        # Guarantee every commodity has suppliers, then add a random second one.
        primary = commodity_names[i % len(commodity_names)]
        commodities = [primary]
        if rng.random() < 0.3:
            commodities.append(rng.choice([c for c in commodity_names if c != primary]))

        country, city = rng.choice(catalog.LOCATIONS)
        while True:
            suffix = catalog.COUNTRY_SUFFIX.get(country) or rng.choice(catalog.US_SUFFIX)
            name = (f"{rng.choice(catalog.NAME_PREFIX)} "
                    f"{rng.choice(catalog.NAME_CORE[primary])} "
                    f"{rng.choice(catalog.NAME_TYPE)}")
            sep = ", " if suffix in {"Inc.", "Incorporated"} and rng.random() < 0.5 else " "
            legal = f"{name}{sep}{suffix}"
            if name not in used_names:
                used_names.add(name)
                break

        suppliers.append(Supplier(
            supplier_id=f"SUP-{i + 1:04d}",
            legal_name=legal,
            country=country,
            city=city,
            currency=catalog.COUNTRY_CURRENCY[country],
            commodities=commodities,
            on_time_rate=round(rng.uniform(0.65, 0.98), 3),
            reject_rate=round(rng.uniform(0.0005, 0.012), 4),
            lead_time_days=rng.choice([14, 21, 28, 35, 42, 56, 70]),
            degrades=False,
        ))

    # Decide which ERP(s) each supplier lives in.
    for s in suppliers:
        r = rng.random()
        if r < cfg.shared_supplier_ratio:
            s.in_erp_a = s.in_erp_b = True
        elif r < cfg.shared_supplier_ratio + (1 - cfg.shared_supplier_ratio) * 0.55:
            s.in_erp_a = True
        else:
            s.in_erp_b = True

    # A few shared suppliers get set up under a name that rules can't match.
    shared = [s for s in suppliers if s.in_erp_a and s.in_erp_b]
    for s in rng.sample(shared, max(1, round(len(shared) * cfg.hard_match_ratio))):
        s.hard_match = True

    return suppliers


def _pick_degrading_suppliers(suppliers: list[Supplier],
                              sources: dict[tuple[str, str], list[str]],
                              cfg: GeneratorConfig, rng: random.Random) -> None:
    """A few HIGH-VOLUME suppliers get worse in the last ~6 months.

    This is the story the dashboard should surface. It has to be a busy
    supplier, otherwise there aren't enough deliveries to see the trend.
    """
    volume = {s.supplier_id: 0 for s in suppliers}
    for (_, sid), part_ids in sources.items():
        volume[sid] += len(part_ids)
    busiest = sorted(suppliers, key=lambda s: volume[s.supplier_id], reverse=True)[:12]
    for s in rng.sample(busiest, cfg.degrading_suppliers):
        s.degrades = True
        s.on_time_rate = max(s.on_time_rate, 0.90)   # they used to be good


def _build_parts(cfg: GeneratorConfig, rng: random.Random) -> list[Part]:
    parts: list[Part] = []
    seen: set[str] = set()
    commodity_names = list(catalog.COMMODITIES)
    while len(parts) < cfg.n_parts:
        commodity = rng.choice(commodity_names)
        c = catalog.COMMODITIES[commodity]
        prefix = c["sap_matkl"][:3]
        mfr_pn = f"{prefix}-{rng.randint(10000, 99999)}-{rng.randint(1, 99):02d}"
        if mfr_pn in seen:
            continue
        seen.add(mfr_pn)
        lo, hi = c["unit_cost"]
        # Log-uniform cost so most parts are cheap and a few are expensive.
        cost = round(lo * (hi / lo) ** rng.random(), 4)
        desc = f"{rng.choice(c['nouns'])}, {rng.choice(c['specs'])}, {rng.choice(c['materials'])}"
        parts.append(Part(part_id=mfr_pn, description=desc, commodity=commodity,
                          measure=c["measure"], unit_cost_usd=cost))
    return parts


def _assign_sources(parts: list[Part], suppliers: list[Supplier],
                    rng: random.Random) -> dict[tuple[str, str], list[str]]:
    """Approved source list: which supplier sells which part to which plant."""
    sources: dict[tuple[str, str], list[str]] = {}
    for p in parts:
        r = rng.random()
        wanted = {"A"} if r < 0.45 else {"B"} if r < 0.75 else {"A", "B"}
        for system in sorted(wanted):
            in_sys = "in_erp_a" if system == "A" else "in_erp_b"
            candidates = [s for s in suppliers if p.commodity in s.commodities and getattr(s, in_sys)]
            if not candidates:
                continue
            # Shared parts prefer shared suppliers (same vendor sells to both plants).
            if len(wanted) == 2:
                both = [s for s in candidates if s.in_erp_a and s.in_erp_b]
                candidates = both or candidates
            chosen = rng.sample(candidates, min(len(candidates), rng.choice([1, 1, 2])))
            for s in chosen:
                sources.setdefault((system, s.supplier_id), []).append(p.part_id)
            p.systems.add(system)
    return sources


def _assign_system_ids(suppliers: list[Supplier], parts: list[Part],
                       sources: dict[tuple[str, str], list[str]],
                       cfg: GeneratorConfig, rng: random.Random) -> None:
    lifnr = 100000
    vendor_id = 3000
    for s in suppliers:
        if s.in_erp_a:
            lifnr += rng.randint(1, 40)
            s.sap_lifnr = f"{lifnr:010d}"            # SAP pads vendor numbers to 10 chars
            s.sap_name = _sap_name(s.legal_name)
        if s.in_erp_b:
            vendor_id += rng.randint(1, 25)
            s.oracle_vendor_id = vendor_id
            s.oracle_vendor_num = str(10000 + vendor_id)
            s.oracle_name = _oracle_name(s.legal_name, rng, s.hard_match)

    matnr = 100000
    item_id = 150000
    used_item_nums: set[str] = set()
    for p in parts:
        if "A" in p.systems:
            matnr += rng.randint(1, 30)
            p.sap_matnr = f"{matnr:018d}"            # SAP pads material numbers to 18 chars
        if "B" in p.systems:
            item_id += rng.randint(1, 50)
            p.oracle_item_id = item_id
            while (num := f"LV-{rng.randint(10000, 99999)}") in used_item_nums:
                pass
            used_item_nums.add(num)
            p.oracle_item_num = num
