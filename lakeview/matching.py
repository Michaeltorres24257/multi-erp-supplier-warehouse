"""Supplier-name expressions used to decide whether two ERP records are the same company.

SAP ``NAME1`` and Oracle's vendor name are typed by different people, with
different punctuation and legal suffixes, and SAP cuts ``NAME1`` at 35
characters. These functions put both spellings into one comparable form.

A match has to be exact after that, or a whole-word prefix of a name that
was cut off. A partial word (``APEX BEARING`` against ``APEX BEARINGS``)
would merge two companies, and a wrong merge corrupts every report about
both of them (ADR-010, ADR-021). Nothing here guesses. An abbreviation or
DBA name stays different from the legal name; a steward override handles
that pair later.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

# SAP's vendor-name field is 35 characters. A value of that length may have
# been cut off mid-word. A shorter value was stored in full.
SAP_NAME1_WIDTH = 35

# Trailing tokens that are a legal form, not part of the company name.
# Order is the form the spec lists; the suffix pattern below reorders them
# so a short token cannot eat the start of a longer one.
LEGAL_SUFFIXES = (
    "INC",
    "INCORPORATED",
    "CORP",
    "CORPORATION",
    "CO",
    "COMPANY",
    "LLC",
    "LTD",
    "LIMITED",
    "GMBH",
)

# ``CO`` is a prefix of ``COMPANY`` and ``CORP`` is a prefix of ``CORPORATION``.
# Listing the longer token first makes the alternation take the whole word.
_LONGER_SUFFIX_FIRST = "|".join(sorted(LEGAL_SUFFIXES, key=len, reverse=True))

# One or more " INC" / " LLC" / ... at the end. The leading space keeps the
# match on a whole token, so ``ACMECORP`` is left alone.
_TRAILING_SUFFIX_WORDS = rf"(?: (?:{_LONGER_SUFFIX_FIRST}))+$"

# What remains when the name was only suffix tokens (``INC``, or ``INC``
# left after the pattern above removed `` LLC``).
_ONLY_A_SUFFIX = rf"^(?:{_LONGER_SUFFIX_FIRST})$"


def _as_column(col: Column | str) -> Column:
    """Turn a column name into a column. A column is returned unchanged.

    Callers pass either ``"vendor_name"`` or ``F.col("vendor_name")``, the
    same way Spark's own functions accept a column.
    """
    if isinstance(col, str):
        return F.col(col)
    return col


def canonical_name(col: Column | str) -> Column:
    """Comparable form of a supplier name. Blank input becomes null.

    The steps stay in this order. ``&`` is expanded to ``AND`` before any
    other punctuation becomes a space; doing it later would turn
    ``Bolt & Screw`` into ``BOLT SCREW`` and miss the Oracle spelling
    ``Bolt and Screw``. Legal-suffix tokens are removed only from the end,
    and only as whole words, so two different companies that share a stem
    stay different. A result with nothing left is null, same as a blank.
    """
    text = F.upper(_as_column(col))
    text = F.regexp_replace(text, "&", " AND ")
    text = F.regexp_replace(text, "[^A-Z0-9 ]", " ")
    text = F.trim(F.regexp_replace(text, " +", " "))
    text = F.regexp_replace(text, _TRAILING_SUFFIX_WORDS, "")
    text = F.regexp_replace(text, _ONLY_A_SUFFIX, "")
    return F.nullif(F.trim(text), F.lit(""))


def truncated_prefix(col: Column | str) -> Column:
    """Canonical name with the last token removed, only when NAME1 is full.

    A SAP name of exactly :data:`SAP_NAME1_WIDTH` characters may end in a
    word cut in half (``CORPORA`` from ``CORPORATION``). That fragment is
    not a legal suffix, so :func:`canonical_name` keeps it, and it must
    come off before the name is compared. The Oracle name then has to
    start with the words that remain.

    A shorter name was not cut off. Returning null sends it to the exact
    canonical comparison instead of inventing a prefix. ``APEX BEARING INC``
    is complete; treating it as truncated would match every Apex Bearing
    company.
    """
    name = _as_column(col)
    canonical = canonical_name(name)
    # The last token is the cut word. Drop it, and the space in front of it.
    # A name of one token has no earlier word, so there is no prefix.
    without_last = F.regexp_replace(canonical, " [^ ]+$", "")
    prefix = F.when(canonical.contains(" "), without_last)
    full_width = F.length(name) == F.lit(SAP_NAME1_WIDTH)
    return F.when(full_width, prefix)


def starts_with_words(a: Column | str, b: Column | str) -> Column:
    """True when ``a`` equals ``b``, or ``a`` continues past ``b`` at a word boundary.

    ``APEX BEARINGS SUPPLY`` starts with the characters ``APEX BEARING`` and
    is a different company from ``APEX BEARING``. Requiring a space after
    ``b`` (or an exact equality) keeps the comparison on whole words. A null
    on either side is false: an unknown name is not a match.
    """
    left = _as_column(a)
    right = _as_column(b)
    same_name = left == right
    word_boundary = left.startswith(F.concat(right, F.lit(" ")))
    # A null comparison is unknown, not true. Unknown is not a match.
    return F.when(same_name | word_boundary, F.lit(True)).otherwise(F.lit(False))
