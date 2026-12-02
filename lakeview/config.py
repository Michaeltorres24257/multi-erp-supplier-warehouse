"""Catalog names and the bronze source registry.

Notebooks and tests import this module so the Unity Catalog names and the
list of landing files live in one place. Adding a source is a new
``BronzeSource`` row, not a path hard-coded in the ingest notebook.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

# Unity Catalog names. One assignment each, so a rename does not have to be
# hunted through SQL notebooks.
CATALOG = "lakeview"
SCHEMA_LANDING = "landing"
SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"
SCHEMA_DQ = "dq"

# The generator writes ``<out>/landing/<source>/...``. On Databricks that
# ``<out>`` is this Volume (ADR-014).
VOLUME_ROOT = "/Volumes/lakeview/landing/files"
LANDING_DIR = f"{VOLUME_ROOT}/landing"


@dataclass(frozen=True)
class BronzeSource:
    """One landing file and the bronze table it is loaded into.

    ``fmt`` selects the reader. ``sep`` is the CSV delimiter; JSON Lines do
    not use a delimiter, so those rows keep the default comma. ``partitioned``
    is False only for reference files: they are not a daily extract, so they
    have no ``extract_date`` folder and a reload replaces the whole table.
    """

    table: str
    folder: str
    file_name: str
    fmt: Literal["csv", "jsonl"]
    sep: str = ","
    partitioned: bool = True


# One entry per row of the Phase 2 spec, Section 5, in that order.
# SAP extracts are semicolon-delimited. QMS and reference files are commas.
# Reference files are the only ones that are not date-partitioned.
SOURCES: list[BronzeSource] = [
    BronzeSource(
        table="sap_lfa1",
        folder="erp_a_sap",
        file_name="LFA1.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="sap_t023t",
        folder="erp_a_sap",
        file_name="T023T.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="sap_mara",
        folder="erp_a_sap",
        file_name="MARA.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="sap_ekko",
        folder="erp_a_sap",
        file_name="EKKO.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="sap_ekpo",
        folder="erp_a_sap",
        file_name="EKPO.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="sap_mseg",
        folder="erp_a_sap",
        file_name="MSEG.csv",
        fmt="csv",
        sep=";",
    ),
    BronzeSource(
        table="oracle_ap_suppliers",
        folder="erp_b_oracle",
        file_name="ap_suppliers.jsonl",
        fmt="jsonl",
    ),
    BronzeSource(
        table="oracle_items",
        folder="erp_b_oracle",
        file_name="mtl_system_items.jsonl",
        fmt="jsonl",
    ),
    BronzeSource(
        table="oracle_purchase_orders",
        folder="erp_b_oracle",
        file_name="purchase_orders.jsonl",
        fmt="jsonl",
    ),
    BronzeSource(
        table="oracle_rcv_transactions",
        folder="erp_b_oracle",
        file_name="rcv_transactions.jsonl",
        fmt="jsonl",
    ),
    BronzeSource(
        table="qms_inspections",
        folder="qms",
        file_name="supplier_inspections.csv",
        fmt="csv",
        sep=",",
    ),
    BronzeSource(
        table="ref_uom_conversions",
        folder="reference",
        file_name="uom_conversions.csv",
        fmt="csv",
        sep=",",
        partitioned=False,
    ),
    BronzeSource(
        table="ref_fx_rates",
        folder="reference",
        file_name="fx_rates.csv",
        fmt="csv",
        sep=",",
        partitioned=False,
    ),
    BronzeSource(
        table="ref_supplier_xref_overrides",
        folder="reference",
        file_name="supplier_xref_overrides.csv",
        fmt="csv",
        sep=",",
        partitioned=False,
    ),
]


def source_path(root: str, src: BronzeSource, extract_date: str | None) -> str:
    """Build the landing path for one source file.

    Date-partitioned sources (SAP, Oracle, QMS) use the Hive-style folder
    from ADR-008: ``{root}/{folder}/extract_date={date}/{file}``. A missing
    date would build a folder named ``extract_date=None``, which is not a
    real extract, so that call raises ``ValueError``.

    Reference files are not daily extracts. ``extract_date`` is ignored and
    the path is ``{root}/reference/{file}`` (those rows set ``folder`` to
    ``"reference"``). Paths use forward slashes because the same string is
    a Databricks Volume path, not a local OS path.
    """
    if src.partitioned:
        if extract_date is None:
            raise ValueError(
                f"{src.table} is date-partitioned; extract_date is required "
                "to build the landing path"
            )
        return f"{root}/{src.folder}/extract_date={extract_date}/{src.file_name}"
    return f"{root}/{src.folder}/{src.file_name}"
