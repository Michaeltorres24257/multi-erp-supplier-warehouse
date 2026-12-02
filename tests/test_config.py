"""Tests for the bronze source registry in ``lakeview.config``.

The registry is the contract between landing files and bronze table names.
These checks lock the Phase 2 list of 14 sources and the two path layouts:
an ``extract_date`` folder for ERP and QMS files, and a flat ``reference``
folder for reference files.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from generator.config import GeneratorConfig
from lakeview.config import SOURCES, BronzeSource, source_path


def _source(table: str) -> BronzeSource:
    """Return the one registry row for ``table``."""
    matches = [src for src in SOURCES if src.table == table]
    assert len(matches) == 1, table
    return matches[0]


def test_sources_has_fourteen_unique_tables() -> None:
    """Section 5 lists 14 bronze tables, and each name is used once.

    A repeated table name would make a later load overwrite an earlier source.
    """
    names = [src.table for src in SOURCES]
    assert len(names) == 14
    assert len(set(names)) == 14


def test_source_path_for_sap_mara() -> None:
    """SAP material master lands in the East-plant extract folder."""
    src = _source("sap_mara")
    root = "/Volumes/lakeview/landing/files/landing"
    assert source_path(root, src, "2026-11-20") == (
        f"{root}/erp_a_sap/extract_date=2026-11-20/MARA.csv"
    )


def test_source_path_for_ref_fx_rates_ignores_extract_date() -> None:
    """FX rates have no date partition, so any extract date is ignored."""
    src = _source("ref_fx_rates")
    root = "/tmp/landing"
    expected = f"{root}/reference/fx_rates.csv"
    assert source_path(root, src, "2026-11-20") == expected
    assert source_path(root, src, None) == expected
    assert source_path(root, src, "1999-01-01") == expected


def test_source_path_rejects_missing_date_for_partitioned_source() -> None:
    """A partitioned file has no landing path until an extract date is given.

    Filling in None would invent a folder named ``extract_date=None``.
    """
    src = _source("sap_mara")
    with pytest.raises(ValueError, match="sap_mara is date-partitioned"):
        source_path("/tmp/landing", src, None)


def test_every_source_file_exists_in_landing(landing: Path) -> None:
    """Every registry row points at a file the generator actually wrote.

    The date comes from ``GeneratorConfig``, the same default the ``landing``
    fixture uses, so this stays aligned with that extract.
    """
    root = landing.as_posix()
    extract_date = GeneratorConfig().extract_date.isoformat()
    for src in SOURCES:
        path = Path(source_path(root, src, extract_date))
        assert path.is_file(), f"{src.table} -> {path}"
