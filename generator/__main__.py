"""Command line entry point.

    python -m generator                       # default seed 42 -> ./data
    python -m generator --seed 7 --out /tmp/x
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
from dataclasses import asdict, replace
from pathlib import Path

from . import erp_a_sap, erp_b_oracle, qms, reference, truth
from .config import GeneratorConfig
from .simulate import simulate
from .world import build_world


# Date-partitioned extracts only. Reference files are steward-maintained, not
# extracts, so they do not get a sender control total (ADR-016).
_CONTROL_SOURCES = ("erp_a_sap", "erp_b_oracle", "qms")


def _write_extract_control(folder: Path, source: str, extract_date: str,
                           record_counts: dict[str, int]) -> None:
    """Write the sender's record counts beside a date-partitioned extract.

    Bronze compares these counts with the file that arrived. Counting the file
    itself cannot detect a truncated transfer (ADR-016). ``sort_keys`` keeps
    the file byte-identical for a given seed.
    """
    payload = {
        "source": source,
        "extract_date": extract_date,
        "record_counts": record_counts,
    }
    (folder / "_control.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8", newline="\n")


def generate(cfg: GeneratorConfig, out_root: Path) -> dict:
    """Generate every file under out_root and return the manifest."""
    # Delete only the paths this generator owns. Removing out_root itself is
    # unsafe (`python -m generator --out .` would wipe the project) and fails
    # on Databricks, where out_root is a Unity Catalog Volume root that cannot
    # be deleted.
    out_root.mkdir(parents=True, exist_ok=True)
    for owned in (out_root / "landing", out_root / "_truth"):
        if owned.exists():
            shutil.rmtree(owned)
    manifest_path = out_root / "_manifest.json"
    if manifest_path.exists():
        manifest_path.unlink()
    part = f"extract_date={cfg.extract_date.isoformat()}"
    landing = out_root / "landing"

    # One RNG per stage, all derived from the seed. Changing how one stage uses
    # randomness then doesn't reshuffle every other stage's output.
    def rng(stage: str) -> random.Random:
        return random.Random(f"{cfg.seed}:{stage}")

    world = build_world(cfg, rng("world"))
    sim = simulate(world, cfg, rng("simulate"))

    manifest = {
        "generator_version": "1.0.0",
        "config": {k: str(v) for k, v in asdict(cfg).items()},
        "sources": {
            "erp_a_sap": erp_a_sap.render(world, sim, cfg, rng("sap"),
                                          landing / "erp_a_sap" / part),
            "erp_b_oracle": erp_b_oracle.render(world, sim, cfg, rng("oracle"),
                                                landing / "erp_b_oracle" / part),
            "qms": qms.render(world, sim, cfg, rng("qms"), landing / "qms" / part),
            "reference": reference.render(world, sim, cfg, landing / "reference"),
        },
        "truth": truth.render(world, sim, out_root / "_truth"),
        "summary": {
            "suppliers": len(world.suppliers),
            "suppliers_in_both_erps": sum(s.in_erp_a and s.in_erp_b for s in world.suppliers),
            "hard_match_suppliers": sum(s.hard_match for s in world.suppliers),
            "degrading_suppliers": [s.supplier_id for s in world.suppliers if s.degrades],
            "parts": len(world.parts),
            "parts_in_both_erps": sum(len(p.systems) == 2 for p in world.parts),
            "po_lines": len(sim.lines),
            "receipts": len(sim.receipts),
            "inspections": len(sim.inspections),
        },
    }
    extract_date = cfg.extract_date.isoformat()
    for source in _CONTROL_SOURCES:
        _write_extract_control(
            landing / source / part,
            source,
            extract_date,
            manifest["sources"][source]["files"],
        )
    (out_root / "_manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8", newline="\n")
    return manifest


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic multi-ERP source extracts.")
    ap.add_argument("--seed", type=int, default=GeneratorConfig.seed)
    ap.add_argument("--out", type=Path, default=Path("data"))
    args = ap.parse_args()
    cfg = replace(GeneratorConfig(), seed=args.seed)
    m = generate(cfg, args.out)
    print(json.dumps(m["summary"], indent=2))
    for src, info in m["sources"].items():
        for f, n in info["files"].items():
            print(f"  {src}/{f}: {n} rows")
        for name, d in info.get("defects", {}).items():
            print(f"    defect {name}: {d['count']}")
    print(f"Wrote {args.out.resolve()}")


if __name__ == "__main__":
    main()
