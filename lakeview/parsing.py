"""Safe parsers from bronze text to silver types.

Bronze stores every source value as text. These functions are the only
place that text becomes a date or a number. A value that cannot be parsed
becomes null, and a data-quality rule later decides whether that null is a
reject or a warning (ADR-020). Parsing does not drop the row.

``try_to_date`` is not part of open-source Spark 4.0. A date is
``to_date`` of ``try_to_timestamp`` with a format. That returns null for
SAP's ``00000000`` instead of raising in ANSI mode. Numbers use
``try_cast``. Source text never goes through ``to_date`` with a format
or through ``cast``.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

# Oracle writes ``2025-05-29T15:12:04-06:00``. ``XXX`` is the numeric offset.
_ORACLE_TIMESTAMP_FMT = "yyyy-MM-dd'T'HH:mm:ssXXX"


def _as_column(col: Column | str) -> Column:
    """Turn a column name into a column. A column is returned unchanged.

    Callers pass either ``"budat"`` or ``F.col("budat")``, the same way
    Spark's own functions accept a column.
    """
    if isinstance(col, str):
        return F.col(col)
    return col


def sap_date(col: Column | str) -> Column:
    """SAP ``yyyyMMdd`` text as a date. Empty and invalid text become null.

    SAP stores "no date" as ``00000000``. ``to_date`` with a format raises
    on that value in ANSI mode, and ``try_to_date`` is not in open-source
    Spark 4.0. ``try_to_timestamp`` returns null, and ``to_date`` of a null
    timestamp is null (ADR-020). A rule later decides whether the null date
    is a reject or a warning.
    """
    return F.to_date(F.try_to_timestamp(_as_column(col), F.lit("yyyyMMdd")))


def oracle_local_date(col: Column | str) -> Column:
    """Plant-local calendar date from an Oracle ISO-8601 timestamp string.

    Oracle writes the plant's offset in the text, for example
    ``2025-05-29T22:30:00-06:00``. The business date is the calendar day
    written there: the first 10 characters (ADR-019).

    ``to_date(to_timestamp(...))`` of that example is 2025-05-30 in a UTC
    session, because 22:30 at offset -06:00 is 04:30 the next morning UTC.
    ``try_to_timestamp`` runs only on the ``yyyy-MM-dd`` prefix, so the
    offset is never applied. Blank or malformed text becomes null.
    ``to_date`` of the raw prefix, with no format, raises on a blank cell
    in ANSI mode.
    """
    local_day = F.substring(_as_column(col), 1, 10)
    return F.to_date(F.try_to_timestamp(local_day, F.lit("yyyy-MM-dd")))


def oracle_timestamp(col: Column | str) -> Column:
    """Oracle ISO-8601 timestamp as an instant, for ordering events.

    Silver uses this to keep the latest purchase-order version. The result
    is a point in time. A business date comes from :func:`oracle_local_date`
    (ADR-019). Unparseable text becomes null.
    """
    return F.try_to_timestamp(_as_column(col), F.lit(_ORACLE_TIMESTAMP_FMT))


def qms_date(col: Column | str) -> Column:
    """Spreadsheet inspection date. The first format that parses wins.

    The workbook mixes ``MM/dd/yyyy`` (``11/03/2026``), ``yyyy-MM-dd``
    (``2026-11-03``), and ``dd-MMM-yy`` (``03-Nov-26``). An impossible date
    such as ``13/45/2025`` matches none of them, so the result is null.

    Spark reads a two-digit year as 2000 through 2099, so ``03-Aug-99``
    is 2099-08-03. Years in this extract are 25 and 26, which land in
    2025 and 2026.
    """
    text = _as_column(col)
    parsed = F.coalesce(
        F.try_to_timestamp(text, F.lit("MM/dd/yyyy")),
        F.try_to_timestamp(text, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(text, F.lit("dd-MMM-yy")),
    )
    return F.to_date(parsed)


def iso_date(col: Column | str) -> Column:
    """``yyyy-MM-dd`` text as a date. Blank and invalid text become null.

    Steward files store a calendar day with no time and no offset, for
    example ``2026-06-15``. ``try_to_timestamp`` with that format returns
    null for a blank or an impossible day, and ``to_date`` of a null
    timestamp is null (ADR-020). ``to_date`` with a format raises on a
    blank cell in ANSI mode.
    """
    return F.to_date(F.try_to_timestamp(_as_column(col), F.lit("yyyy-MM-dd")))


def to_double(col: Column | str) -> Column:
    """Text to a double. Invalid text becomes null.

    ``cast("double")`` raises on ``abc`` in ANSI mode and fails the job.
    ``try_cast`` returns null, and a rule decides what that null means
    (ADR-020).
    """
    return _as_column(col).try_cast("double")


def to_int(col: Column | str) -> Column:
    """Text to an integer. Invalid text becomes null.

    ``cast("int")`` raises on non-numeric text in ANSI mode.
    ``try_cast`` returns null instead (ADR-020).
    """
    return _as_column(col).try_cast("int")


def to_long(col: Column | str) -> Column:
    """Text to a bigint. Invalid text becomes null.

    ``cast("bigint")`` raises on non-numeric text in ANSI mode.
    ``try_cast`` returns null instead (ADR-020). Values past 2147483647
    do not fit in :func:`to_int`, so a vendor id uses this parse.
    """
    return _as_column(col).try_cast("bigint")


def clean_text(col: Column | str) -> Column:
    """Trim text. A blank cell becomes null.

    A whitespace-only name would otherwise stay as an empty string and
    fail a later match instead of a null check.
    """
    return F.nullif(F.trim(_as_column(col)), F.lit(""))
