"""Bronze readers: one landing file in, one DataFrame out, plus lineage.

CSV values stay strings. A numeric parse would drop the leading zeros on
SAP keys such as ``MATNR``. JSON keeps the caller's schema and aborts on a
malformed record. Business dates are not parsed here; that is silver.

``_extract_date`` comes from the ``extract_date=YYYY-MM-DD`` folder in the
path (ADR-008), not from a column in the file. Reference files have no such
folder.

Column names are sanitized before the lineage columns are added. The
sanitizer strips a leading underscore, so ``_source_file`` has to be added
afterwards or it would be stored as ``source_file``.

``read_source`` is the entry the ingest notebook calls. It builds the
landing path and picks the CSV or JSON Lines reader from the registry,
so the notebook does not branch on format.

``read_control_count`` reads the sender's ``_control.json``. ``reconcile``
passes only when the file count, the loaded count and that sender count
agree. Reference files have no control file, so their expected count is
null (ADR-016).

``require_extract`` runs before any of that reads or writes. The failure
drill for a date with no files raised Spark's ``PATH_NOT_FOUND`` from
inside the source loop. This check raises one sentence instead, and a
missing day leaves every table untouched.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Literal, TypedDict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from lakeview.config import SOURCES, BronzeSource, source_path
from lakeview.naming import sanitize_columns
from lakeview.schemas import ORACLE_SCHEMAS


class LoadAuditRow(TypedDict):
    """One reconciliation result, shaped like a ``dq.load_audit`` row.

    The notebook writes the row. This module only builds it, so a mismatch
    can be recorded before the job is failed.
    """

    table_name: str
    extract_date: str | None
    expected_rows: int | None
    file_rows: int
    loaded_rows: int
    status: Literal["PASSED", "FAILED"]
    checked_at: datetime


def add_load_metadata(df: DataFrame) -> DataFrame:
    """Add ``_source_file``, ``_extract_date`` and ``_ingested_at``.

    ``_source_file`` is the path Spark read, so a row can be traced to the
    extract it came from. The date is parsed from that path. Reference files
    have no date folder, so the regex does not match and ``regexp_extract``
    returns ``""``. Spark 4 runs in ANSI mode, where ``to_date("")`` raises
    instead of returning null. ``nullif`` turns that empty string into null
    first, and the date is null for those files. ``_ingested_at`` is when
    this load ran, not a value from the source.
    """
    source_file = F.col("_metadata.file_path")
    # Group 1 is YYYY-MM-DD. A path with no extract folder yields "".
    raw_date = F.regexp_extract(source_file, r"extract_date=(\d{4}-\d{2}-\d{2})", 1)
    extract_date = F.to_date(F.nullif(raw_date, F.lit("")))
    return (
        df.withColumn("_source_file", source_file)
        .withColumn("_extract_date", extract_date)
        .withColumn("_ingested_at", F.current_timestamp())
    )


def read_csv_source(spark: SparkSession, path: str, sep: str) -> DataFrame:
    """Read one CSV extract as strings and attach load metadata.

    ``inferSchema`` is off so every field stays text. ``PERMISSIVE`` keeps a
    malformed line in the frame (unparsed fields become null) instead of
    dropping it or aborting the file. Bronze is a receipt of what arrived;
    dropping a line here would lose it with no quarantine row. The mode is
    set explicitly so a change in Spark's default cannot start dropping
    lines. Names are sanitized before metadata is added (see the module
    docstring).
    """
    raw = spark.read.csv(
        path,
        header=True,
        inferSchema=False,
        sep=sep,
        mode="PERMISSIVE",
    )
    return add_load_metadata(sanitize_columns(raw))


def read_jsonl_source(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read one JSON Lines file with an explicit schema.

    Inference can give a field the wrong type when the sampled rows are
    null, and ``PERMISSIVE`` mode would turn a broken record into a null
    row that still counts as loaded. ``FAILFAST`` stops the load instead,
    so a bad file is not written as bronze. The schema is the contract for
    types; this reader does not parse dates. Names are sanitized before
    metadata is added, same as the CSV reader. Nested fields are left as
    the schema defined them.
    """
    raw = spark.read.schema(schema).option("mode", "FAILFAST").json(path)
    return add_load_metadata(sanitize_columns(raw))


def read_source(
    spark: SparkSession,
    root: str,
    src: BronzeSource,
    extract_date: str | None,
) -> DataFrame:
    """Read one registry entry with the reader its format requires.

    The ingest notebook loops over ``SOURCES`` and should not decide
    between CSV and JSON itself. That choice lives here, next to the
    readers, so a new format is a change in one function. The path is
    the same string :func:`lakeview.config.source_path` builds for a
    Volume and for tests.

    JSON Lines must use the explicit schema registered under the table
    name. A missing schema would otherwise fall through to inference,
    which guesses types and is not the bronze contract. An unknown
    ``fmt`` raises for the same reason: the wrong reader would either
    fail inside Spark or load the file under the wrong rules.
    """
    path = source_path(root, src, extract_date)
    if src.fmt == "csv":
        return read_csv_source(spark, path, src.sep)
    if src.fmt == "jsonl":
        schema = ORACLE_SCHEMAS.get(src.table)
        if schema is None:
            raise ValueError(
                f"{src.table} is jsonl but has no entry in ORACLE_SCHEMAS"
            )
        return read_jsonl_source(spark, path, schema)
    raise ValueError(
        f"unknown format {src.fmt!r} for {src.table}; expected 'csv' or 'jsonl'"
    )


def count_file_records(path: str, has_header: bool) -> int:
    """Count records in a landing file without using Spark.

    Spark's own count cannot check Spark's own read: a bad parse would be
    counted the same way it was loaded. This walks the file as UTF-8 text.
    A line counts when ``strip()`` is not empty. That keeps a spreadsheet
    row of only commas (the QMS file's ``,,,,,,,,,,,`` rows). Those are
    records the source sent. Whitespace-only lines are not. A header is not
    a record, so it is subtracted when ``has_header`` is true. An empty
    file has no header line to subtract, so the result is floored at zero.
    A negative count is not a number of rows. JSON Lines files have no header.
    """
    with open(path, encoding="utf-8") as handle:
        records = sum(1 for line in handle if line.strip() != "")
    if has_header:
        records -= 1
    return max(records, 0)


def require_extract(
    root: str,
    extract_date: str,
    sources: list[BronzeSource] = SOURCES,
) -> None:
    """Raise before any read or write when a day's extract never arrived.

    The failure drill for a date with no landing files died inside the
    source loop on Spark's ``PATH_NOT_FOUND``, naming one CSV path. The
    on-call message has to be one sentence, and the check has to run
    first so a missing day leaves every bronze table untouched.

    A folder has an extract when ``_control.json`` is present. That file
    is the sender's signal that the extract is complete (ADR-016). Each
    partitioned folder is checked once, from the directory of
    :func:`lakeview.config.source_path`. Reference sources have no
    extract folder and are skipped. Missing folders are named by
    ``src.folder``, sorted, with no full path.
    """
    missing: list[str] = []
    checked: set[str] = set()
    for src in sources:
        if not src.partitioned or src.folder in checked:
            continue
        checked.add(src.folder)
        extract_file = source_path(root, src, extract_date)
        control_path = extract_file[: -len(src.file_name)] + "_control.json"
        if not os.path.isfile(control_path):
            missing.append(src.folder)
    if missing:
        names = ", ".join(sorted(missing))
        raise ValueError(
            f"No extract for {extract_date}: control file missing for {names}"
        )


def read_control_count(
    root: str,
    src: BronzeSource,
    extract_date: str | None,
) -> int | None:
    """Return the sender's record count for one extract file.

    The count lives in ``_control.json`` beside the extract, in the same
    folder :func:`lakeview.config.source_path` builds. It is what the
    sender said it sent. Comparing it with :func:`count_file_records`
    catches a file that arrived short, because the sender count is
    independent of the file that landed (ADR-016).

    Reference files are steward-maintained, not extracts, so they have no
    control file and this returns None. A missing control file, or one
    that does not list this file, raises ``ValueError``. An extract that
    cannot be checked must not be treated as a successful load. The count
    has to be an integer: a non-numeric value is not a record total.
    """
    if not src.partitioned:
        return None
    extract_file = source_path(root, src, extract_date)
    control_path = extract_file[: -len(src.file_name)] + "_control.json"
    try:
        with open(control_path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except FileNotFoundError as exc:
        raise ValueError(
            f"control file missing for {src.table}: {control_path}"
        ) from exc
    counts = payload.get("record_counts") if isinstance(payload, dict) else None
    if not isinstance(counts, dict) or src.file_name not in counts:
        raise ValueError(
            f"control file for {src.table} does not list {src.file_name}"
        )
    count = counts[src.file_name]
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError(
            f"control file for {src.table} has a non-integer count "
            f"for {src.file_name}"
        )
    return count


def reconcile(
    table: str,
    extract_date: str | None,
    expected_rows: int | None,
    file_rows: int,
    loaded_rows: int,
) -> LoadAuditRow:
    """Compare the sender count, the file count and the loaded count.

    ``expected_rows`` comes from :func:`read_control_count` and is None
    for a reference file. ``file_rows`` comes from
    :func:`count_file_records` and ``loaded_rows`` from the DataFrame.
    PASSED requires the file count to equal the loaded count, and the
    sender count to equal the file count when a sender count is present.
    A short file can still match its own line count; the sender count is
    what catches that (ADR-016). Nothing is written here. The caller
    appends the dict to ``dq.load_audit`` and only then fails the job, so
    the mismatch is on record. ``checked_at`` is the UTC time of the
    check. ``extract_date`` is passed through, including None for a
    reference file, which has no extract folder.
    """
    counts_agree = file_rows == loaded_rows and (
        expected_rows is None or expected_rows == file_rows
    )
    status: Literal["PASSED", "FAILED"] = "PASSED" if counts_agree else "FAILED"
    return {
        "table_name": table,
        "extract_date": extract_date,
        "expected_rows": expected_rows,
        "file_rows": file_rows,
        "loaded_rows": loaded_rows,
        "status": status,
        "checked_at": datetime.now(timezone.utc),
    }
