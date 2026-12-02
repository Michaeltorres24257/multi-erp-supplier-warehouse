"""Tests for bronze readers, load metadata and reconciliation.

Every registered source is read through ``read_source`` and checked
against the manifest, the independent file count, the extract date and
snake_case column names. The purchase-order explode and the JSON
FAILFAST case live in ``tests/test_schemas.py`` and are not repeated.
"""

from __future__ import annotations

import json
import re
import shutil
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeview.bronze import (
    add_load_metadata,
    count_file_records,
    read_control_count,
    read_csv_source,
    read_source,
    reconcile,
    require_extract,
)
from lakeview.config import SOURCES, BronzeSource, source_path

# Lineage columns are added after sanitizing and keep a leading underscore.
# The snake_case check skips them: ``_source_file`` is not a source header.
_METADATA_COLUMNS = ("_source_file", "_extract_date", "_ingested_at")
_SNAKE_CASE = re.compile(r"^[a-z0-9_]+$")

# Phase 2 spec section 4.6. Order is part of the contract: sanitizing
# keeps file order, then the three lineage columns are appended.
_QMS_COLUMNS = [
    "inspection_id",
    "insp_date",
    "supplier",
    "po_number",
    "part_num",
    "plant",
    "qty_inspected",
    "qty_rejected",
    "result",
    "defect_code",
    "inspector",
    "notes",
    "_source_file",
    "_extract_date",
    "_ingested_at",
]

# Same extract the generator fixture writes (GeneratorConfig.extract_date).
_EXTRACT_DATE = "2026-11-20"


def _source(table: str) -> BronzeSource:
    """Return the one registry row for ``table``."""
    matches = [src for src in SOURCES if src.table == table]
    assert len(matches) == 1, table
    return matches[0]


def _landing_file(landing: Path, table: str) -> Path:
    """Path of one generated landing file for ``table``."""
    return Path(source_path(landing.as_posix(), _source(table), _EXTRACT_DATE))


def _spark_uri(path: Path) -> str:
    """File URI local Spark can open.

    A raw ``C:/...`` string is parsed as a Hadoop scheme named ``C``.
    ``Path.as_uri()`` percent-encodes ``=``, so Spark looks for a folder
    named ``extract_date%3D2026-11-20`` and does not find the extract.
    The URI is built from the forward-slash path so the ``=`` stays.
    On Databricks the notebook passes a ``/Volumes/...`` path, not this URI.
    """
    return "file:///" + path.resolve().as_posix()


def _read_registered(
    spark: SparkSession, landing: Path, src: BronzeSource
) -> DataFrame:
    """Read one registry row from the generated landing folder.

    ``read_source`` appends the registry path onto this root. The root
    uses the same ``file:///`` form as :func:`_spark_uri` so the ``=``
    in ``extract_date=...`` is not percent-encoded. Reference files
    ignore the date; partitioned files require it.
    """
    root = "file:///" + landing.resolve().as_posix()
    return read_source(spark, root, src, _EXTRACT_DATE)


def _read_raw_csv(spark: SparkSession, path: Path, sep: str) -> DataFrame:
    """Read a landing CSV the way the source wrote it, before bronze cleanup.

    Used to exercise :func:`add_load_metadata` on its own. ``inferSchema``
    is off so the read cannot fail on a non-numeric key.
    """
    return spark.read.csv(
        _spark_uri(path),
        header=True,
        inferSchema=False,
        sep=sep,
    )


def test_add_load_metadata_extract_date_for_sap_and_reference(
    spark: SparkSession, landing: Path
) -> None:
    """A dated SAP folder parses to 2026-11-20; a reference file is null.

    Spark 4 is in ANSI mode, and ``to_date('')`` raises there. Reference
    paths have no ``extract_date`` folder, so the regex yields an empty
    string. The null date is the check that ``nullif`` ran before
    ``to_date``. The conf is set here so this test still fails closed if a
    session default ever turns ANSI off.
    """
    spark.conf.set("spark.sql.ansi.enabled", "true")

    sap = add_load_metadata(
        _read_raw_csv(spark, _landing_file(landing, "sap_mara"), sep=";")
    )
    sap_dates = [
        row._extract_date for row in sap.select("_extract_date").distinct().collect()
    ]
    assert sap_dates == [date(2026, 11, 20)]

    reference = add_load_metadata(
        _read_raw_csv(spark, _landing_file(landing, "ref_fx_rates"), sep=",")
    )
    reference_dates = [
        row._extract_date
        for row in reference.select("_extract_date").distinct().collect()
    ]
    assert reference_dates == [None]
    assert reference.count() > 0


def test_read_csv_source_keeps_sap_matnr_and_lineage_names(
    spark: SparkSession, landing: Path
) -> None:
    """``sap_mara`` stays text, with lowercase names and lineage columns.

    Length 18 is the zero-padded SAP material number. A numeric schema
    would drop the leading zeros and the length would change. The lineage
    names keep their leading underscore, which is only true when
    sanitizing happens before metadata is added.
    """
    src = _source("sap_mara")
    df = read_csv_source(
        spark,
        _spark_uri(_landing_file(landing, src.table)),
        sep=src.sep,
    )

    assert df.columns == [name.lower() for name in df.columns]
    for column in ("_source_file", "_extract_date", "_ingested_at"):
        assert column in df.columns

    assert df.schema["matnr"].dataType.simpleString() == "string"
    lengths = [
        row.n for row in df.select(F.length("matnr").alias("n")).distinct().collect()
    ]
    assert lengths == [18]


def test_count_file_records_includes_qms_comma_only_rows(
    landing: Path, manifest: dict
) -> None:
    """The QMS line count matches the manifest, blank rows included.

    The spreadsheet has three rows that are only commas. ``strip()`` does
    not remove commas, so those lines are records. Skipping them would
    come up 3 short of the manifest.
    """
    path = _landing_file(landing, "qms_inspections")
    file_rows = manifest["sources"]["qms"]["files"]["supplier_inspections.csv"]
    blank_rows = manifest["sources"]["qms"]["defects"]["blank_rows"]["count"]
    assert file_rows == 1908
    assert blank_rows == 3

    comma_only = 0
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if stripped != "" and set(stripped) == {","}:
                comma_only += 1
    assert comma_only == blank_rows

    assert count_file_records(str(path), has_header=True) == file_rows


def test_count_file_records_empty_file_with_header_is_zero(tmp_path: Path) -> None:
    """An empty file with a header flag counts as zero records.

    Subtracting a header from a file that has no lines would be -1.
    A row count cannot be negative, so the result is floored at zero.
    """
    path = tmp_path / "empty.csv"
    path.write_text("", encoding="utf-8")
    assert count_file_records(str(path), has_header=True) == 0


def test_reconcile_passed_when_counts_match_failed_otherwise() -> None:
    """PASSED when the file, the load and the sender count agree.

    A reference file has no sender count, so ``expected_rows`` is None and
    the file count and the loaded count decide the status. A sender count
    that differs from the file count is FAILED. ``checked_at`` has to be
    timezone-aware. A naive ``datetime.utcnow()`` would not tell a later
    reader which zone the audit row was stamped in.
    """
    passed = reconcile(
        "sap_mara",
        "2026-11-20",
        expected_rows=290,
        file_rows=290,
        loaded_rows=290,
    )
    assert passed["table_name"] == "sap_mara"
    assert passed["extract_date"] == "2026-11-20"
    assert passed["expected_rows"] == 290
    assert passed["file_rows"] == 290
    assert passed["loaded_rows"] == 290
    assert passed["status"] == "PASSED"
    checked_at = passed["checked_at"]
    assert isinstance(checked_at, datetime)
    assert checked_at.tzinfo is not None
    assert checked_at.utcoffset() == timedelta(0)

    failed = reconcile(
        "sap_mara",
        "2026-11-20",
        expected_rows=290,
        file_rows=290,
        loaded_rows=280,
    )
    assert failed["status"] == "FAILED"
    assert failed["expected_rows"] == 290
    assert failed["file_rows"] == 290
    assert failed["loaded_rows"] == 280

    short_file = reconcile(
        "sap_ekpo",
        "2026-11-20",
        expected_rows=2289,
        file_rows=2279,
        loaded_rows=2279,
    )
    assert short_file["status"] == "FAILED"

    reference = reconcile(
        "ref_fx_rates",
        None,
        expected_rows=None,
        file_rows=63,
        loaded_rows=63,
    )
    assert reference["status"] == "PASSED"
    assert reference["extract_date"] is None
    assert reference["expected_rows"] is None

    reference_short = reconcile(
        "ref_fx_rates",
        None,
        expected_rows=None,
        file_rows=63,
        loaded_rows=60,
    )
    assert reference_short["status"] == "FAILED"


@pytest.mark.parametrize("src", SOURCES, ids=lambda src: src.table)
def test_read_source_count_matches_manifest_and_file(
    spark: SparkSession, landing: Path, manifest: dict, src: BronzeSource
) -> None:
    """Spark's row count equals the manifest and an independent line count.

    The manifest is what the generator says it wrote. ``count_file_records``
    counts the file again in plain Python, so a Spark parse that dropped
    or invented rows cannot agree with itself. CSV files have a header
    line; JSON Lines do not. Both numbers are the bronze count, defects
    included.
    """
    loaded = _read_registered(spark, landing, src).count()
    expected = manifest["sources"][src.folder]["files"][src.file_name]
    file_rows = count_file_records(
        str(_landing_file(landing, src.table)),
        has_header=src.fmt == "csv",
    )
    assert loaded == expected
    assert loaded == file_rows


@pytest.mark.parametrize("src", SOURCES, ids=lambda src: src.table)
def test_read_source_extract_date(
    spark: SparkSession, landing: Path, src: BronzeSource
) -> None:
    """Partitioned extracts carry 2026-11-20; reference files carry null.

    The date is parsed from the folder name, not from a column in the
    file. Reference files have no ``extract_date`` folder, so every row
    is null. One distinct value means the whole file agrees. An empty
    list would mean Spark returned no rows.
    """
    df = _read_registered(spark, landing, src)
    dates = [
        row._extract_date
        for row in df.select("_extract_date").distinct().collect()
    ]
    if src.partitioned:
        assert dates == [date(2026, 11, 20)]
    else:
        assert dates == [None]


@pytest.mark.parametrize("src", SOURCES, ids=lambda src: src.table)
def test_read_source_column_names_are_snake_case(
    spark: SparkSession, landing: Path, src: BronzeSource
) -> None:
    """Source columns are lowercase snake_case after the read.

    Delta cannot store the raw headers (spaces, ``#``). The three lineage
    columns are excluded: they are added after sanitizing and keep a
    leading underscore so they stay distinct from source fields. Nested
    JSON fields are not columns, so this only looks at the top level.
    """
    columns = [
        name
        for name in _read_registered(spark, landing, src).columns
        if name not in _METADATA_COLUMNS
    ]
    assert columns
    for name in columns:
        assert _SNAKE_CASE.fullmatch(name), name


def test_qms_inspections_columns_match_spec(
    spark: SparkSession, landing: Path
) -> None:
    """QMS headers are sanitized in file order, then lineage is appended.

    ``Part #`` becomes ``part_num`` and ``Qty Inspected `` becomes
    ``qty_inspected``. The list is the Phase 2 spec section 4.6 contract,
    including order. A swapped column would still be snake_case and would
    still pass the name-pattern test.
    """
    df = _read_registered(spark, landing, _source("qms_inspections"))
    assert df.columns == _QMS_COLUMNS


@pytest.mark.parametrize("src", SOURCES, ids=lambda src: src.table)
def test_read_control_count_matches_manifest(
    landing: Path, manifest: dict, src: BronzeSource
) -> None:
    """Partitioned extracts return the manifest count; reference returns None.

    The manifest ``files`` entry is the count the generator wrote into
    ``_control.json``. Reference files are not extracts, so they have no
    control file and the expected count is None.
    """
    count = read_control_count(landing.as_posix(), src, _EXTRACT_DATE)
    if src.partitioned:
        expected = manifest["sources"][src.folder]["files"][src.file_name]
        assert count == expected
    else:
        assert count is None


def test_require_extract_passes_for_real_landing(landing: Path) -> None:
    """The generated 2026-11-20 extract has a control file in every folder.

    This is the day the rest of the bronze tests load. The pre-check must
    accept it. Reference files have no extract folder and are not part of
    the check.
    """
    require_extract(landing.as_posix(), _EXTRACT_DATE)


def test_require_extract_raises_when_root_is_empty(tmp_path: Path) -> None:
    """A date with no extract names every partitioned folder in one error.

    The drill used 2026-11-21. Spark used to raise ``PATH_NOT_FOUND`` on
    the first missing CSV. This check fails first and lists the folders,
    with no full path. Reference has no extract folder, so it is absent.
    """
    with pytest.raises(ValueError, match="No extract for 2026-11-21") as raised:
        require_extract(tmp_path.as_posix(), "2026-11-21")
    assert str(raised.value) == (
        "No extract for 2026-11-21: control file missing for "
        "erp_a_sap, erp_b_oracle, qms"
    )


def test_require_extract_names_only_the_folder_missing_its_control_file(
    landing: Path, tmp_path: Path
) -> None:
    """Removing one folder's control file names that folder alone.

    The other extracts in the copy are complete, so they must not appear.
    Reference files are copied too and have no control file; they are not
    extracts and must not be named either.
    """
    copied = tmp_path / "landing"
    shutil.copytree(landing, copied)
    control = copied / "qms" / f"extract_date={_EXTRACT_DATE}" / "_control.json"
    assert control.is_file()
    control.unlink()

    with pytest.raises(ValueError, match="No extract for 2026-11-20") as raised:
        require_extract(copied.as_posix(), _EXTRACT_DATE)
    assert str(raised.value) == (
        "No extract for 2026-11-20: control file missing for qms"
    )


def test_read_control_count_raises_when_control_file_is_missing(
    tmp_path: Path,
) -> None:
    """A partitioned extract with no control file cannot be verified.

    Skipping the check would load a file that might be short and record
    the load as fine. The call raises so the load stops (ADR-016).
    """
    src = _source("sap_ekpo")
    with pytest.raises(ValueError, match="control file missing"):
        read_control_count(tmp_path.as_posix(), src, _EXTRACT_DATE)


def test_read_control_count_raises_when_file_is_not_listed(
    landing: Path, tmp_path: Path
) -> None:
    """A control file that omits the extract file cannot verify that file.

    The folder can still contain ``_control.json``. Without this file's
    count the sender total is unknown, so the call raises ``ValueError``.
    """
    src = _source("sap_ekpo")
    extract = tmp_path / src.folder / f"extract_date={_EXTRACT_DATE}"
    extract.mkdir(parents=True)
    control_path = (
        landing / src.folder / f"extract_date={_EXTRACT_DATE}" / "_control.json"
    )
    payload = json.loads(control_path.read_text(encoding="utf-8"))
    del payload["record_counts"][src.file_name]
    (extract / "_control.json").write_text(
        json.dumps(payload), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="EKPO.csv"):
        read_control_count(tmp_path.as_posix(), src, _EXTRACT_DATE)


def test_truncated_ekpo_matches_itself_but_fails_control_total(
    spark: SparkSession, landing: Path, tmp_path: Path
) -> None:
    """A short EKPO file loads completely and still fails the sender count.

    The last 10 data lines are removed, leaving 2,279 records. The Python
    line count and the Spark load both see 2,279. ``_control.json`` still
    says 2,289, the count the sender wrote, so reconcile is FAILED.
    """
    src = _source("sap_ekpo")
    original = _landing_file(landing, src.table)
    assert count_file_records(str(original), has_header=True) == 2289

    extract = tmp_path / src.folder / f"extract_date={_EXTRACT_DATE}"
    extract.mkdir(parents=True)
    shutil.copy(original, extract / src.file_name)
    shutil.copy(original.parent / "_control.json", extract / "_control.json")

    lines = (extract / src.file_name).read_text(encoding="utf-8").splitlines(
        keepends=True
    )
    (extract / src.file_name).write_text(
        "".join(lines[:-10]),
        encoding="utf-8",
        newline="",
    )

    file_rows = count_file_records(str(extract / src.file_name), has_header=True)
    loaded_rows = read_csv_source(
        spark,
        _spark_uri(extract / src.file_name),
        sep=src.sep,
    ).count()
    expected_rows = read_control_count(tmp_path.as_posix(), src, _EXTRACT_DATE)

    assert file_rows == 2279
    assert loaded_rows == 2279
    assert expected_rows == 2289

    result = reconcile(
        src.table, _EXTRACT_DATE, expected_rows, file_rows, loaded_rows
    )
    assert result["status"] == "FAILED"
    assert result["expected_rows"] == 2289
    assert result["file_rows"] == 2279
    assert result["loaded_rows"] == 2279


def test_read_source_rejects_unknown_format(
    spark: SparkSession, landing: Path
) -> None:
    """A format outside csv and jsonl raises before any file is parsed.

    The registry type lists only those two. This row steps outside that
    list so a typo fails in ``read_source`` instead of inside Spark with
    a reader that does not apply the bronze rules.
    """
    # fmt is typed as csv | jsonl. Assigning parquet is the case the
    # runtime check exists for; the annotation cannot express it.
    src = replace(_source("ref_fx_rates"), fmt="parquet")  # type: ignore[arg-type]
    root = "file:///" + landing.resolve().as_posix()
    with pytest.raises(ValueError, match="unknown format 'parquet'"):
        read_source(spark, root, src, None)


def test_read_source_rejects_jsonl_without_schema(
    spark: SparkSession, landing: Path
) -> None:
    """A JSON table with no explicit schema raises instead of inferring.

    Inference would guess types. Bronze's contract is the schema in
    ``ORACLE_SCHEMAS``. A registry row that names a JSON file but has no
    schema must stop here, before Spark reads the file.
    """
    src = replace(_source("oracle_items"), table="oracle_not_in_schemas")
    root = "file:///" + landing.resolve().as_posix()
    with pytest.raises(ValueError, match="oracle_not_in_schemas"):
        read_source(spark, root, src, _EXTRACT_DATE)
