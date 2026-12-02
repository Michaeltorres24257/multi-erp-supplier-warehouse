"""Shared fixtures for local Spark tests.

Bronze tests read a Spark session and one generated landing extract. Both are
built once per pytest session: starting the JVM and regenerating seed 42 for
every test would make the suite slow without changing the answer. Gold tests
read a local silver and gold lakehouse built from those same frames.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from generator.__main__ import generate
from generator.config import GeneratorConfig
from lakeview.bronze import read_source
from lakeview.config import SCHEMA_DQ, SCHEMA_GOLD, SCHEMA_SILVER, SOURCES
from lakeview.conform_build import (
    DATED_SILVER_TABLES,
    REFERENCE_SILVER_TABLES,
    build_conformed,
)
from lakeview.gold import run_gold_models
from lakeview.silver_build import build_silver


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One local Spark session for the whole test run.

    ``local[1]`` keeps execution single-threaded, so a test does not depend on
    shuffle timing. The UI is off so the session does not bind a web port.
    ERROR hides Spark's startup logs. The session is stopped at the end so the
    JVM is not left running after pytest exits.

    ``spark.sql.warehouse.dir`` is a session temp folder. Gold tests create
    databases, and the default warehouse directory would write those files
    into the repo. The path is a ``file:///`` URI so a Windows drive letter
    is not parsed as a Hadoop scheme. The catalog is in-memory, and Derby's
    home is that same temp area: a Hive metastore would otherwise write
    ``metastore_db`` into the working directory.
    """
    # Workers are separate processes. Spark otherwise looks up "python" on
    # PATH, which is often not the venv running pytest, so the worker cannot
    # import pyspark. Pin both to this interpreter unless already set.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    warehouse = tmp_path_factory.mktemp("spark_warehouse")
    derby_home = tmp_path_factory.mktemp("derby")
    java_options = "-Dderby.system.home=" + derby_home.resolve().as_posix()
    warehouse_uri = "file:///" + warehouse.resolve().as_posix()
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.warehouse.dir", warehouse_uri)
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.driver.extraJavaOptions", java_options)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def landing(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Generate source files once and return their landing directory.

    ``generate`` writes ``<tmp_dir>/landing`` and ``<tmp_dir>/_manifest.json``.
    A temp directory keeps these tests off the checked-out ``data/`` tree,
    including ``data/_truth/``, which pipeline code is never allowed to read.
    """
    tmp_dir = tmp_path_factory.mktemp("bronze_sources")
    generate(GeneratorConfig(), tmp_dir)
    return tmp_dir / "landing"


@pytest.fixture(scope="session")
def manifest(landing: Path) -> dict:
    """Load the manifest ``generate`` persisted beside the landing folder.

    Tests read the file on disk, the same artifact a later reconciliation
    check will use, rather than the dict ``generate`` returned in memory.
    """
    path = landing.parent / "_manifest.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def bronze(spark: SparkSession, landing: Path) -> dict[str, DataFrame]:
    """One bronze DataFrame per registry source, for the 2026-11-20 extract.

    ``read_source`` appends each registry path onto this root. A raw
    ``C:/...`` string is parsed as a Hadoop scheme named ``C``.
    ``Path.as_uri()`` percent-encodes ``=``, so Spark looks for a folder
    named ``extract_date%3D2026-11-20`` and does not find the extract.
    The URI is built from the forward-slash path so the ``=`` stays, the
    same way the bronze tests open the landing fixture. Reference files
    ignore the date; partitioned files require it.
    """
    root = "file:///" + landing.resolve().as_posix()
    return {
        src.table: read_source(spark, root, src, "2026-11-20") for src in SOURCES
    }


@pytest.fixture(scope="session")
def silver_tables(
    spark: SparkSession,
    bronze: dict[str, DataFrame],
) -> dict[str, DataFrame]:
    """One silver build, copied into short frames.

    ``build_silver`` is lazy. A conform join on those frames plans the
    whole silver recipe and exhausts the local driver while planning
    (ADR-024). Collecting each table and building a new frame is the
    same cut a ``spark.table`` read makes in Databricks: the next stage
    sees rows, not the bronze recipe.

    The frames are cached before the collects so the shared bronze reads
    run once. The cache is dropped after the copy. Callers hold the
    copies. ``sap_po_lines_quarantine`` is the rejected SAP lines; the
    clean ``sap_po_lines`` table keeps its own key.
    """
    built = build_silver(bronze)
    frames = dict(built.tables)
    frames["sap_po_lines_quarantine"] = built.quarantine["sap_po_lines"]
    for frame in frames.values():
        frame.cache()
    try:
        copied = {
            name: spark.createDataFrame(frame.collect(), frame.schema)
            for name, frame in frames.items()
        }
    finally:
        for frame in frames.values():
            frame.unpersist()
    return copied


def _write_parquet(frame: DataFrame, table: str) -> None:
    """Replace one local table with these rows.

    Overwrite keeps a second call from appending a copy. ``overwriteSchema``
    applies when the columns change between calls. Parquet is the local
    stand-in for Delta (ADR-027).
    """
    (
        frame.write.format("parquet")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )


@pytest.fixture(scope="session")
def lakehouse(
    spark: SparkSession,
    silver_tables: dict[str, DataFrame],
) -> dict[str, int]:
    """Local ``silver``, ``gold``, and ``dq`` databases, and gold models already written.

    Gold SQL uses two-part names. These databases are that catalog. Every
    table in ``silver_tables`` is saved, including the SAP PO quarantine
    that the fixture keeps beside the clean lines. The three conformed
    tables gold reads are saved next: suppliers, parts, and inspection
    links. The commodity crosswalk is an input to parts, and the two
    summaries are counts, not tables.

    ``build_conformed`` sees the short silver frames, the same cut a table
    read makes (ADR-024). ``run_gold_models`` then stops at the first model
    file that does not exist yet. The returned dict is only the models
    that were written, so a test can skip SQL that is not written yet.

    The extract date is 2026-11-20, the date the bronze fixture loaded.
    A different date would make ``:extract_date`` match no silver rows.
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_SILVER}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_GOLD}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA_DQ}")
    # The latest-run models read these tables. This fixture has no pipeline
    # audit rows. Empty tables let those SELECTs run; the DQ tests replace
    # them with two hand-built runs. Columns match notebooks/00_setup.sql.
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA_DQ}.rule_results (
            table_name STRING,
            rule_name STRING,
            severity STRING,
            failed_rows BIGINT,
            extract_date DATE,
            checked_at TIMESTAMP
        )
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA_DQ}.load_audit (
            table_name STRING,
            extract_date DATE,
            file_rows BIGINT,
            loaded_rows BIGINT,
            status STRING,
            checked_at TIMESTAMP,
            expected_rows BIGINT
        )
        """
    )
    for name, frame in silver_tables.items():
        _write_parquet(frame, f"{SCHEMA_SILVER}.{name}")

    silver_inputs = {
        name: silver_tables[name]
        for name in (*DATED_SILVER_TABLES, *REFERENCE_SILVER_TABLES)
    }
    conformed = build_conformed(
        spark,
        silver_inputs,
        silver_tables["sap_po_lines_quarantine"],
    )
    conformed_tables = {
        "conformed_suppliers": conformed.conformed_suppliers,
        "conformed_parts": conformed.conformed_parts,
        "inspection_links": conformed.inspection_links,
    }
    for name, frame in conformed_tables.items():
        _write_parquet(frame, f"{SCHEMA_SILVER}.{name}")

    return run_gold_models(
        spark,
        "2026-11-20",
        table_format="parquet",
        stop_at_missing=True,
    )
