"""Tests for the explicit Oracle JSON schemas.

Spark's JSON reader drops a key that is not in the schema and fills a
missing field with null. A renamed source column would load as null and
the row count would still match. The contract test compares schema field
names to a real landing line so that change fails here.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

from lakeview.bronze import read_jsonl_source
from lakeview.config import SOURCES, BronzeSource, source_path
from lakeview.schemas import ORACLE_PURCHASE_ORDERS_SCHEMA, ORACLE_SCHEMAS

# Same extract the generator fixture writes (GeneratorConfig.extract_date).
_EXTRACT_DATE = "2026-11-20"

# Seed 42, Phase 2 spec section 5 and the verified JSON read in section 3.
_PO_HEADERS = 676
_PO_LINES = 1736

_ORACLE_SOURCES = [src for src in SOURCES if src.folder == "erp_b_oracle"]


def _spark_uri(path: Path) -> str:
    """File URI local Spark can open.

    A raw ``C:/...`` string is parsed as a Hadoop scheme named ``C``.
    ``Path.as_uri()`` percent-encodes ``=``, so Spark looks for a folder
    named ``extract_date%3D2026-11-20`` and does not find the extract.
    The URI is built from the forward-slash path so the ``=`` stays.
    On Databricks the notebook passes a ``/Volumes/...`` path, not this URI.
    """
    return "file:///" + path.resolve().as_posix()


def _landing_file(landing: Path, src: BronzeSource) -> Path:
    """Path of one generated Oracle file."""
    return Path(source_path(landing.as_posix(), src, _EXTRACT_DATE))


@pytest.mark.parametrize("src", _ORACLE_SOURCES, ids=lambda src: src.table)
def test_schema_field_names_match_first_landing_record(
    landing: Path, src: BronzeSource
) -> None:
    """Top-level JSON keys equal the schema field names.

    Purchase orders also check ``LINES[0]`` against the array element.
    Nested line names stay uppercase in bronze; only the top-level column
    is sanitized later. The comparison is a set: key order in the file is
    not part of the contract, the names are.
    """
    path = _landing_file(landing, src)
    with path.open(encoding="utf-8") as handle:
        record = json.loads(handle.readline())

    schema = ORACLE_SCHEMAS[src.table]
    assert set(record) == {field.name for field in schema.fields}

    if src.table != "oracle_purchase_orders":
        return

    lines_type = schema["LINES"].dataType
    assert isinstance(lines_type, ArrayType)
    element = lines_type.elementType
    assert isinstance(element, StructType)
    assert set(record["LINES"][0]) == {field.name for field in element.fields}


def test_oracle_schema_keys_are_source_tables() -> None:
    """Every ``ORACLE_SCHEMAS`` key is a ``BronzeSource.table`` name.

    The ingest notebook will look up a schema by that name. A key that is
    not in the registry would never be applied to a load.
    """
    tables = {src.table for src in SOURCES}
    assert set(ORACLE_SCHEMAS) <= tables


def test_purchase_orders_row_and_exploded_line_counts(
    spark: SparkSession, landing: Path
) -> None:
    """The PO file loads as 676 headers, and ``lines`` explodes to 1,736.

    The column is ``lines`` because the reader sanitizes top-level names.
    The array itself is still nested. 676 and 1,736 are the seed-42 counts
    from the Phase 2 spec (sections 3 and 5).
    """
    src = next(src for src in _ORACLE_SOURCES if src.table == "oracle_purchase_orders")
    df = read_jsonl_source(
        spark,
        _spark_uri(_landing_file(landing, src)),
        ORACLE_PURCHASE_ORDERS_SCHEMA,
    )

    assert df.count() == _PO_HEADERS
    assert df.select(F.explode("lines")).count() == _PO_LINES


def test_corrupted_jsonl_line_raises_on_count(
    spark: SparkSession, tmp_path: Path
) -> None:
    """One malformed line aborts ``count()`` under FAILFAST.

    ``PERMISSIVE`` would turn that line into a null row and the count would
    still succeed, hiding a broken extract. The reader sets FAILFAST so a
    bad record fails the action that reads it. ``count()`` is that action:
    building the DataFrame does not parse the file yet.
    """
    path = tmp_path / "corrupted.jsonl"
    path.write_text('{"VENDOR_ID": 1}\n{not-json}\n', encoding="utf-8")

    df = read_jsonl_source(
        spark,
        _spark_uri(path),
        ORACLE_SCHEMAS["oracle_ap_suppliers"],
    )
    # Classic PySpark wraps the JVM SparkException as Py4JJavaError.
    # Spark Connect exposes it as a PySparkException. Either message names
    # FAILFAST, which is the mode that refused the bad line.
    with pytest.raises((Py4JJavaError, PySparkException), match="FAILFAST"):
        df.count()
