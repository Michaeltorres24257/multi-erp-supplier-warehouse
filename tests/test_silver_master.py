"""Tests for silver reference tables and ERP master data.

The landing extract (seed 42) is read as bronze and built with the
Phase 3 spec section 4.3 functions. Counts are the section 3 numbers.
These tables have no quarantine rules, so every driving bronze row is
still in the output. Tiny frames check the parses, the SAP key widths,
and that a failed lookup does not drop the row.
"""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.silver_master import (
    build_oracle_parts,
    build_oracle_suppliers,
    build_sap_parts,
    build_sap_suppliers,
)
from lakeview.silver_reference import (
    build_ref_fx_rates,
    build_ref_supplier_xref_overrides,
    build_ref_uom_conversions,
)

# Output name -> bronze table that defines the grain. Lookups (t023t, the
# unit table) are not in this map: they add columns, not rows.
_DRIVING_BRONZE = {
    "ref_uom_conversions": "ref_uom_conversions",
    "ref_fx_rates": "ref_fx_rates",
    "ref_supplier_xref_overrides": "ref_supplier_xref_overrides",
    "sap_suppliers": "sap_lfa1",
    "sap_parts": "sap_mara",
    "oracle_suppliers": "oracle_ap_suppliers",
    "oracle_parts": "oracle_items",
}

_EXPECTED_ROWS = {
    "ref_uom_conversions": 9,
    "ref_fx_rates": 63,
    "ref_supplier_xref_overrides": 3,
    "sap_suppliers": 44,
    "sap_parts": 290,
    "oracle_suppliers": 38,
    "oracle_parts": 219,
}


def _built(bronze: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """Build every section 4.3 table from the bronze fixture.

    Part functions take the silver unit table, not the bronze text.
    """
    uom = build_ref_uom_conversions(bronze["ref_uom_conversions"])
    return {
        "ref_uom_conversions": uom,
        "ref_fx_rates": build_ref_fx_rates(bronze["ref_fx_rates"]),
        "ref_supplier_xref_overrides": build_ref_supplier_xref_overrides(
            bronze["ref_supplier_xref_overrides"]
        ),
        "sap_suppliers": build_sap_suppliers(bronze["sap_lfa1"]),
        "sap_parts": build_sap_parts(bronze["sap_mara"], bronze["sap_t023t"], uom),
        "oracle_suppliers": build_oracle_suppliers(bronze["oracle_ap_suppliers"]),
        "oracle_parts": build_oracle_parts(bronze["oracle_items"], uom),
    }


def test_reference_and_master_row_counts(bronze: dict[str, DataFrame]) -> None:
    """Seed 42 produces the section 3 counts for every master and reference table."""
    built = _built(bronze)
    counts = {name: frame.count() for name, frame in built.items()}
    assert counts == _EXPECTED_ROWS


def test_sap_keys_keep_their_width(bronze: dict[str, DataFrame]) -> None:
    """``matnr`` is 18 characters and ``lifnr`` is 10, zeros included.

    An empty frame would make ``distinct`` an empty list, so this fails
    closed if the build produced no rows. A numeric cast would shorten
    the values and fail the same check.
    """
    built = _built(bronze)
    matnr_lengths = [
        row.n
        for row in built["sap_parts"]
        .select(F.length("matnr").alias("n"))
        .distinct()
        .collect()
    ]
    lifnr_lengths = [
        row.n
        for row in built["sap_suppliers"]
        .select(F.length("lifnr").alias("n"))
        .distinct()
        .collect()
    ]
    assert matnr_lengths == [18]
    assert lifnr_lengths == [10]


def test_part_lookups_are_populated(bronze: dict[str, DataFrame]) -> None:
    """Every part has a canonical unit, and every SAP part has a group name.

    A missed join would leave a null. These extracts match every unit and
    every material group, so a null here is a wrong key or a dropped system
    filter, not a source defect.
    """
    built = _built(bronze)
    sap_gaps = built["sap_parts"].filter(
        F.col("canonical_uom").isNull() | F.col("material_group_name").isNull()
    )
    oracle_gaps = built["oracle_parts"].filter(F.col("canonical_uom").isNull())
    assert sap_gaps.count() == 0
    assert oracle_gaps.count() == 0


def test_column_types(bronze: dict[str, DataFrame]) -> None:
    """Factors are doubles, the steward vendor id is a bigint, and created dates are dates."""
    built = _built(bronze)
    assert dict(built["ref_uom_conversions"].dtypes)["multiply_by"] == "double"
    assert dict(built["ref_fx_rates"].dtypes)["usd_per_unit"] == "double"
    assert dict(built["ref_fx_rates"].dtypes)["rate_month"] == "string"
    overrides = dict(built["ref_supplier_xref_overrides"].dtypes)
    assert overrides["oracle_vendor_id"] == "bigint"
    assert overrides["approved_on"] == "date"
    assert overrides["sap_lifnr"] == "string"
    assert dict(built["sap_suppliers"].dtypes)["created_date"] == "date"
    assert dict(built["oracle_suppliers"].dtypes)["created_date"] == "date"


def test_every_input_row_is_in_the_output(bronze: dict[str, DataFrame]) -> None:
    """Output counts equal the driving bronze counts.

    Section 4.3 has no quarantine rules. ``sap_parts`` is counted against
    ``sap_mara``: the group text and the unit table are lookups. A join
    that multiplied or dropped materials would disagree with the bronze count.
    """
    built = _built(bronze)
    for output_name, bronze_name in _DRIVING_BRONZE.items():
        assert built[output_name].count() == bronze[bronze_name].count(), output_name


def test_uom_factor_parses_and_a_bad_factor_stays(spark: SparkSession) -> None:
    """``multiply_by`` becomes a double. Invalid text is null, and the row remains.

    ANSI mode is on so this fails if the column uses ``cast``: ``cast`` of
    ``nope`` to double raises, and ``try_cast`` returns null.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")
    bronze_uom = spark.createDataFrame(
        [("SAP", "KG", "LB", "2.20462"), ("SAP", "ST", "EA", "nope")],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )

    rows = {
        row.source_uom: row
        for row in build_ref_uom_conversions(bronze_uom).collect()
    }

    assert rows["KG"].multiply_by == pytest.approx(2.20462)
    assert rows["ST"].multiply_by is None
    assert len(rows) == 2


def test_fx_month_stays_text(spark: SparkSession) -> None:
    """``rate_month`` is still ``YYYY-MM`` text, and the rate is a double."""
    bronze_fx = spark.createDataFrame(
        [("2026-05", "EUR", "1.08")],
        ["rate_month", "currency", "usd_per_unit"],
    )

    row = build_ref_fx_rates(bronze_fx).collect()[0]

    assert row.rate_month == "2026-05"
    assert row.usd_per_unit == pytest.approx(1.08)


def test_override_keeps_the_sap_key_and_parses_the_approval_date(
    spark: SparkSession,
) -> None:
    """The vendor id is a bigint, ``sap_lifnr`` keeps its zeros, and the date parses."""
    bronze_overrides = spark.createDataFrame(
        [("3001", "0000100027", "DBA name", "Steward", "2026-06-15")],
        ["oracle_vendor_id", "sap_lifnr", "reason", "approved_by", "approved_on"],
    )

    frame = build_ref_supplier_xref_overrides(bronze_overrides)
    row = frame.collect()[0]

    assert dict(frame.dtypes)["oracle_vendor_id"] == "bigint"
    assert row.oracle_vendor_id == 3001
    assert row.sap_lifnr == "0000100027"
    assert row.approved_on == date(2026, 6, 15)


def test_sap_supplier_trims_the_name_and_keeps_the_padded_key(
    spark: SparkSession,
) -> None:
    """``lifnr`` is unchanged, a padded name is trimmed, and ``erdat`` is a date."""
    sap_lfa1 = spark.createDataFrame(
        [
            ("0000100027", "  ACME  ", "US", "Chicago", "20250530", date(2026, 11, 20)),
            ("0000100028", "   ", "DE", "Berlin", "00000000", date(2026, 11, 20)),
        ],
        ["lifnr", "name1", "land1", "ort01", "erdat", "_extract_date"],
    )

    rows = {row.lifnr: row for row in build_sap_suppliers(sap_lfa1).collect()}

    assert rows["0000100027"].supplier_name == "ACME"
    assert rows["0000100027"].country == "US"
    assert rows["0000100027"].city == "Chicago"
    assert rows["0000100027"].created_date == date(2025, 5, 30)
    assert rows["0000100027"]["_extract_date"] == date(2026, 11, 20)
    assert rows["0000100028"].supplier_name is None
    assert rows["0000100028"].created_date is None
    assert len(rows) == 2


def test_sap_part_left_joins_group_and_sap_unit(spark: SparkSession) -> None:
    """A matched part gets its group and EA. A miss stays, with nulls.

    The Oracle ``Ea`` row must not satisfy a SAP ``ST`` lookup. An inner
    join would drop the unmatched material.
    """
    sap_mara = spark.createDataFrame(
        [
            (
                "000000000000100011",
                "BOLT",
                "FAST01",
                "ST",
                "P-1",
                date(2026, 11, 20),
            ),
            (
                "000000000000100012",
                "ROD",
                "MISSING",
                "ZZ",
                "P-2",
                date(2026, 11, 20),
            ),
        ],
        ["matnr", "maktx", "matkl", "meins", "mfrpn", "_extract_date"],
    )
    sap_t023t = spark.createDataFrame(
        [("FAST01", "Fasteners")],
        ["matkl", "wgbez"],
    )
    ref_uom = spark.createDataFrame(
        [("SAP", "ST", "EA", 1.0), ("ORACLE", "Ea", "EA", 1.0)],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )

    rows = {
        row.matnr: row
        for row in build_sap_parts(sap_mara, sap_t023t, ref_uom).collect()
    }

    assert rows["000000000000100011"].description == "BOLT"
    assert rows["000000000000100011"].material_group == "FAST01"
    assert rows["000000000000100011"].material_group_name == "Fasteners"
    assert rows["000000000000100011"].source_uom == "ST"
    assert rows["000000000000100011"].canonical_uom == "EA"
    assert rows["000000000000100011"].mfr_part_number == "P-1"
    assert rows["000000000000100012"].material_group_name is None
    assert rows["000000000000100012"].canonical_uom is None
    assert len(rows) == 2


def test_oracle_supplier_date_is_the_plant_day(spark: SparkSession) -> None:
    """An evening Central timestamp stays on the calendar day written in the text.

    ``2025-05-29T22:30:00-06:00`` is 2025-05-30 in UTC. The created date is
    the plant's day (ADR-019).
    """
    suppliers = spark.createDataFrame(
        [
            (
                3001,
                "13001",
                "Acme Corp",
                "US",
                "Wichita",
                "2025-05-29T22:30:00-06:00",
                date(2026, 11, 20),
            )
        ],
        [
            "vendor_id",
            "segment1",
            "vendor_name",
            "country",
            "city",
            "creation_date",
            "_extract_date",
        ],
    )

    row = build_oracle_suppliers(suppliers).collect()[0]

    assert row.vendor_id == 3001
    assert row.supplier_number == "13001"
    assert row.supplier_name == "Acme Corp"
    assert row.country == "US"
    assert row.city == "Wichita"
    assert row.created_date == date(2025, 5, 29)
    assert row["_extract_date"] == date(2026, 11, 20)


def test_oracle_part_joins_the_short_uom_code(spark: SparkSession) -> None:
    """``Ea`` maps to EA, and the long name ``Each`` does not duplicate the item."""
    items = spark.createDataFrame(
        [
            (
                150001,
                "LV-1",
                "Bolt",
                "HARDWARE.FASTENERS",
                "Ea",
                "P-9",
                date(2026, 11, 20),
            )
        ],
        [
            "inventory_item_id",
            "segment1",
            "description",
            "item_category",
            "primary_uom_code",
            "attribute1",
            "_extract_date",
        ],
    )
    ref_uom = spark.createDataFrame(
        [
            ("ORACLE", "Ea", "EA", 1.0),
            ("ORACLE", "Each", "EA", 1.0),
            ("SAP", "ST", "EA", 1.0),
        ],
        ["source_system", "source_uom", "canonical_uom", "multiply_by"],
    )

    frame = build_oracle_parts(items, ref_uom)
    row = frame.collect()[0]

    assert frame.count() == 1
    assert row.item_id == 150001
    assert row.item_number == "LV-1"
    assert row.description == "Bolt"
    assert row.item_category == "HARDWARE.FASTENERS"
    assert row.source_uom == "Ea"
    assert row.canonical_uom == "EA"
    assert row.mfr_part_number == "P-9"
    assert row["_extract_date"] == date(2026, 11, 20)
