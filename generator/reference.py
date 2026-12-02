"""Reference data a real team would maintain by hand or pull from a master system."""

from __future__ import annotations

from pathlib import Path

from .config import GeneratorConfig
from .simulate import Simulation
from .world import World
from .writers import write_csv

UOM_CONVERSIONS = [
    # (source_system, source_uom, canonical_uom, multiply_by)
    ("SAP", "ST", "EA", 1.0), ("SAP", "KG", "LB", 2.20462), ("SAP", "M", "FT", 3.28084),
    ("ORACLE", "Ea", "EA", 1.0), ("ORACLE", "Each", "EA", 1.0),
    ("ORACLE", "LB", "LB", 1.0), ("ORACLE", "Pound", "LB", 1.0),
    ("ORACLE", "FT", "FT", 1.0), ("ORACLE", "Foot", "FT", 1.0),
]


def render(world: World, sim: Simulation, cfg: GeneratorConfig, out: Path) -> dict:
    files = {}
    files["uom_conversions.csv"] = write_csv(
        out / "uom_conversions.csv",
        ["source_system", "source_uom", "canonical_uom", "multiply_by"], UOM_CONVERSIONS)

    files["fx_rates.csv"] = write_csv(
        out / "fx_rates.csv", ["rate_month", "currency", "usd_per_unit"],
        sorted([m, c, r] for (m, c), r in sim.fx_rates.items()))

    # Data-steward maintained crosswalk for suppliers that rules can't match.
    hard = [s for s in world.suppliers if s.hard_match]
    files["supplier_xref_overrides.csv"] = write_csv(
        out / "supplier_xref_overrides.csv",
        ["oracle_vendor_id", "sap_lifnr", "reason", "approved_by", "approved_on"],
        ([s.oracle_vendor_id, s.sap_lifnr, "Vendor set up under DBA/abbreviated name",
          "Procurement Data Steward", "2026-06-15"] for s in hard))
    return {"files": files}
