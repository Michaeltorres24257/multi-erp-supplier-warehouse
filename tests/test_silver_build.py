"""End-to-end silver build, one call, checked against section 3.

The fixture runs :func:`build_silver` once for the session. The checks
are the section 4.9 counts, conservation, the rule audit, and the reject
total, plus the section 4.10 check that daily tables keep ``_extract_date``.
They do not read ``data/_truth/``.
"""

from __future__ import annotations

import pytest
from pyspark.sql import DataFrame

from lakeview.silver_build import SilverBuild, build_silver, conservation_report

# Section 3 row counts, keyed by silver table name.
_TABLE_ROWS = {
    "ref_uom_conversions": 9,
    "ref_fx_rates": 63,
    "ref_supplier_xref_overrides": 3,
    "sap_suppliers": 44,
    "sap_parts": 290,
    "sap_po_lines": 2274,
    "sap_goods_movements": 2423,
    "sap_receipts": 2283,
    "oracle_suppliers": 38,
    "oracle_parts": 219,
    "oracle_po_lines": 1664,
    "oracle_receiving_transactions": 1697,
    "qms_inspections": 1899,
}

# Quarantine counts in the order the rejecting steps run.
_QUARANTINE_ROWS = {
    "sap_po_lines": 15,
    "sap_goods_movements": 36,
    "oracle_po_lines": 72,
    "oracle_receiving_transactions": 5,
    "qms_inspections": 9,
}

# Not a daily extract. A reload replaces the whole table, so these frames
# have no ``_extract_date`` for ``replaceWhere`` to match.
_REFERENCE_TABLES = {
    "ref_uom_conversions",
    "ref_fx_rates",
    "ref_supplier_xref_overrides",
}

# Rules whose failed_rows are not zero. Every other rule in the audit is 0.
_NONEMPTY_RULES = {
    "sap_po_zero_quantity": 15,
    "sap_po_missing_promised_date": 27,
    "sap_po_unknown_supplier": 3,
    "sap_mseg_duplicate_row": 36,
    "oracle_po_superseded_version": 72,
    "oracle_rcv_before_po_date": 5,
    "qms_blank_row": 3,
    "qms_duplicate_inspection_id": 2,
    "qms_rejected_exceeds_inspected": 4,
}


@pytest.fixture(scope="session")
def silver_build(bronze: dict[str, DataFrame]) -> SilverBuild:
    """One silver build for every test in this module.

    ``build_silver`` is lazy. Caching the frames means each check counts
    that one result. Without the cache, each ``count`` would rebuild
    the layer.
    """
    built = build_silver(bronze)
    for frame in (
        *built.tables.values(),
        *built.quarantine.values(),
        *built.inputs.values(),
    ):
        frame.cache()
    built.rule_results.cache()
    return built


def test_table_and_quarantine_counts(silver_build: SilverBuild) -> None:
    """The 13 silver tables and the 5 quarantine frames match section 3.

    Quarantine is 15, 36, 72, 5, and 9, in the order those steps run.
    """
    counts = {name: frame.count() for name, frame in silver_build.tables.items()}
    quarantine_counts = [
        silver_build.quarantine[name].count() for name in _QUARANTINE_ROWS
    ]

    assert counts == _TABLE_ROWS
    assert list(silver_build.quarantine) == list(_QUARANTINE_ROWS)
    assert quarantine_counts == [15, 36, 72, 5, 9]


def test_conservation_report_is_balanced(silver_build: SilverBuild) -> None:
    """Every rejecting step keeps its rows: input = silver + quarantine.

    Inputs are 2,289 EKPO rows, 2,459 MSEG rows, 1,736 exploded Oracle
    lines, 1,702 receipts, and 1,908 spreadsheet rows. The Oracle count
    is after the explode, because the checks run at line grain.
    """
    report = conservation_report(silver_build)

    assert [row["table_name"] for row in report] == list(_QUARANTINE_ROWS)
    assert [row["input_rows"] for row in report] == [2289, 2459, 1736, 1702, 1908]
    assert all(row["balanced"] for row in report)


def test_rule_results_match_section_3(silver_build: SilverBuild) -> None:
    """26 audit rows. Only the section 3 failures are non-zero.

    The table name on each row is the silver table the rule belongs to.
    """
    rows = silver_build.rule_results.collect()
    by_name = {row.rule_name: row.failed_rows for row in rows}
    nonempty = {name: count for name, count in by_name.items() if count != 0}

    assert len(rows) == 26
    assert len(by_name) == 26
    assert nonempty == _NONEMPTY_RULES
    assert {row.table_name for row in rows} <= set(silver_build.tables)


def test_reject_hits_equal_quarantined_rows(silver_build: SilverBuild) -> None:
    """The REJECT ``failed_rows`` sum equals the quarantined row count.

    Both totals are 137.
    """
    rows = silver_build.rule_results.collect()
    reject_hits = sum(row.failed_rows for row in rows if row.severity == "REJECT")
    quarantined = sum(frame.count() for frame in silver_build.quarantine.values())

    # This holds only because no row in this data fails two REJECT rules.
    # A row that failed two would add two to failed_rows and one to the
    # quarantine count, and the totals would differ.
    assert reject_hits == 137
    assert quarantined == 137
    assert reject_hits == quarantined


def test_daily_tables_have_extract_date(silver_build: SilverBuild) -> None:
    """Every silver table except the three reference tables has ``_extract_date``.

    The notebook replaces one day with ``replaceWhere`` on that column.
    Reference data is not an extract, so those three frames omit it.
    Receipts are derived and still carry the date: the movements that
    were netted are already one extract, and the overwrite needs the column.
    """
    dated = {
        name
        for name, frame in silver_build.tables.items()
        if "_extract_date" in frame.columns
    }

    assert _REFERENCE_TABLES <= set(silver_build.tables)
    assert dated == set(silver_build.tables) - _REFERENCE_TABLES
