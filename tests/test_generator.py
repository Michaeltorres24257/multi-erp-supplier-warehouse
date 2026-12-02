"""Tests for the synthetic data generator.

These prove three things a reviewer may ask about:
  1. Determinism   - same seed, byte-identical output (reproducible demos and tests).
  2. Honesty       - the manifest's row counts and defect counts match the files.
  3. Realism       - the source files really have the quirks we claim, and the
                     business story (degrading suppliers) is actually in the data.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import replace
from pathlib import Path

import pytest

from generator.__main__ import generate
from generator.config import GeneratorConfig

PART = "extract_date=2026-11-20"


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    out = tmp_path_factory.mktemp("gen") / "data"
    manifest = generate(GeneratorConfig(), out)
    return out, manifest


def _read_csv(path: Path, delimiter: str = ",") -> list[dict]:
    with path.open(encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter=delimiter))


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def _tree_hash(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file():
            h.update(str(p.relative_to(root)).encode())
            h.update(p.read_bytes())
    return h.hexdigest()


# ------------------------------------------------------------------ determinism

def test_same_seed_produces_identical_output(tmp_path):
    a = tmp_path / "a"
    b = tmp_path / "b"
    generate(GeneratorConfig(seed=7), a)
    generate(GeneratorConfig(seed=7), b)
    assert _tree_hash(a) == _tree_hash(b)


def test_different_seed_produces_different_output(tmp_path):
    generate(GeneratorConfig(seed=1), tmp_path / "a")
    generate(replace(GeneratorConfig(), seed=2), tmp_path / "b")
    assert _tree_hash(tmp_path / "a") != _tree_hash(tmp_path / "b")


def test_unrelated_file_in_out_root_survives(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    keep = out / "keep_me.txt"
    keep.write_text("leave me alone")
    generate(GeneratorConfig(), out)
    assert keep.is_file()
    assert keep.read_text() == "leave me alone"


def test_stale_file_inside_landing_is_removed(tmp_path):
    out = tmp_path / "out"
    stale = out / "landing" / "stale.csv"
    stale.parent.mkdir(parents=True)
    stale.write_text("old extract")
    generate(GeneratorConfig(), out)
    assert not stale.exists()


def test_second_run_into_same_folder_is_byte_identical(tmp_path):
    out = tmp_path / "out"
    generate(GeneratorConfig(), out)
    first = _tree_hash(out)
    generate(GeneratorConfig(), out)
    assert _tree_hash(out) == first


# ------------------------------------------------------------------ control files


def test_extract_folders_have_control_counts(run):
    out, manifest = run
    folders = {"erp_a_sap": out / "landing/erp_a_sap" / PART,
               "erp_b_oracle": out / "landing/erp_b_oracle" / PART,
               "qms": out / "landing/qms" / PART}
    for source, folder in folders.items():
        control = json.loads((folder / "_control.json").read_text(encoding="utf-8"))
        assert control["source"] == source
        assert control["extract_date"] == "2026-11-20"
        assert control["record_counts"] == manifest["sources"][source]["files"]


def test_reference_folder_has_no_control_file(run):
    out, _ = run
    assert not (out / "landing/reference/_control.json").exists()


# ------------------------------------------------------------------ manifest honesty


def test_manifest_row_counts_match_files(run):
    out, manifest = run
    folders = {"erp_a_sap": out / "landing/erp_a_sap" / PART,
               "erp_b_oracle": out / "landing/erp_b_oracle" / PART,
               "qms": out / "landing/qms" / PART,
               "reference": out / "landing/reference"}
    for source, info in manifest["sources"].items():
        for name, expected in info["files"].items():
            lines = (folders[source] / name).read_text(encoding="utf-8").splitlines()
            data_rows = len(lines) if name.endswith(".jsonl") else len(lines) - 1
            assert data_rows == expected, f"{source}/{name}"


def test_sap_duplicate_movements_are_exactly_as_reported(run):
    out, manifest = run
    rows = (out / "landing/erp_a_sap" / PART / "MSEG.csv").read_text().splitlines()[1:]
    expected = manifest["sources"]["erp_a_sap"]["defects"]["duplicate_goods_movements"]["count"]
    assert len(rows) - len(set(rows)) == expected


def test_sap_orphan_vendors_are_exactly_as_reported(run):
    out, manifest = run
    folder = out / "landing/erp_a_sap" / PART
    vendors = {r["LIFNR"] for r in _read_csv(folder / "LFA1.csv", ";")}
    orphans = sorted(r["EBELN"] for r in _read_csv(folder / "EKKO.csv", ";")
                     if r["LIFNR"] not in vendors)
    assert orphans == sorted(manifest["sources"]["erp_a_sap"]["defects"]["orphan_vendor_po"]["keys"])


def test_oracle_po_versions_are_exactly_as_reported(run):
    out, manifest = run
    pos = _read_jsonl(out / "landing/erp_b_oracle" / PART / "purchase_orders.jsonl")
    ids = [p["PO_HEADER_ID"] for p in pos]
    dup_ids = sorted({i for i in ids if ids.count(i) > 1})
    assert dup_ids == sorted(manifest["sources"]["erp_b_oracle"]["defects"]
                             ["po_multiple_versions"]["keys"])


def test_oracle_receipts_before_po_are_exactly_as_reported(run):
    out, manifest = run
    folder = out / "landing/erp_b_oracle" / PART
    created = {p["PO_HEADER_ID"]: p["CREATION_DATE"]
               for p in _read_jsonl(folder / "purchase_orders.jsonl")}
    bad = sorted(t["TRANSACTION_ID"] for t in _read_jsonl(folder / "rcv_transactions.jsonl")
                 if t["TRANSACTION_TYPE"] == "RECEIVE"
                 and t["TRANSACTION_DATE"][:10] < created[t["PO_HEADER_ID"]][:10])
    assert bad == sorted(manifest["sources"]["erp_b_oracle"]["defects"]["receipt_before_po"]["keys"])


# ------------------------------------------------------------------ realism

def test_sap_keys_are_zero_padded(run):
    out, _ = run
    folder = out / "landing/erp_a_sap" / PART
    assert all(len(r["MATNR"]) == 18 for r in _read_csv(folder / "MARA.csv", ";"))
    assert all(len(r["LIFNR"]) == 10 for r in _read_csv(folder / "LFA1.csv", ";"))


def test_sap_uses_metric_units_and_oracle_uses_us_units(run):
    out, _ = run
    sap = {r["MEINS"] for r in _read_csv(out / "landing/erp_a_sap" / PART / "MARA.csv", ";")}
    ora = {r["PRIMARY_UOM_CODE"]
           for r in _read_jsonl(out / "landing/erp_b_oracle" / PART / "mtl_system_items.jsonl")}
    assert sap == {"ST", "KG", "M"}
    assert ora == {"Ea", "LB", "FT"}


def test_shared_parts_join_on_manufacturer_part_number(run):
    out, manifest = run
    sap = {r["MFRPN"] for r in _read_csv(out / "landing/erp_a_sap" / PART / "MARA.csv", ";")}
    ora = {r["ATTRIBUTE1"]
           for r in _read_jsonl(out / "landing/erp_b_oracle" / PART / "mtl_system_items.jsonl")}
    assert len(sap & ora) == manifest["summary"]["parts_in_both_erps"]


def test_qms_file_is_messy(run):
    out, _ = run
    rows = _read_csv(out / "landing/qms" / PART / "supplier_inspections.csv")
    assert "Qty Inspected " in rows[0]                       # trailing-space header
    dates = {r["Insp Date"] for r in rows if r["Insp Date"]}
    assert any("/" in d for d in dates) and any(d[4] == "-" for d in dates)
    assert len({r["Result"] for r in rows if r["Result"]}) >= 8


def test_degrading_suppliers_actually_degrade(run):
    out, manifest = run
    lines = _read_csv(out / "_truth/po_lines.csv")
    for sid in manifest["summary"]["degrading_suppliers"]:
        done = [r for r in lines if r["supplier_id"] == sid and r["on_time"]]
        before = [r["on_time"] == "True" for r in done if r["promised_date"] < "2026-05-24"]
        after = [r["on_time"] == "True" for r in done if r["promised_date"] >= "2026-05-24"]
        assert len(after) >= 20, f"{sid} has too few recent deliveries to show a trend"
        assert sum(after) / len(after) < sum(before) / len(before) - 0.15


def test_generated_files_use_lf_line_endings(run):
    """No output file may contain a carriage return, on any OS.

    Python's text mode writes "\\r\\n" on Windows unless newline translation is
    turned off. CSV, JSON Lines and the JSON control/manifest files all disable
    it, so the same seed gives byte-identical files on Windows and Linux. On
    Linux this always passes; on Windows it fails if a writer regresses.
    """
    out, _ = run
    offenders = [str(p.relative_to(out)) for p in sorted(out.rglob("*"))
                 if p.is_file() and b"\r" in p.read_bytes()]
    assert offenders == []
