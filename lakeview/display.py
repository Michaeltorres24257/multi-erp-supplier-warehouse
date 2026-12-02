"""Supplier names in the spelling a report can show.

SAP stores ``NAME1`` in upper case and cuts it at 35 characters. Oracle
stores the name a person typed. The repair lives here, in gold's supplier
dimension, so every consumer gets one tested column. A report that fixed
the name itself would hide that rule from the next tool (ADR-031).
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from lakeview.matching import SAP_NAME1_WIDTH

# How a whole legal-form token is written for a person. SAP has already
# dropped the period, so ``INC`` has to become ``Inc.`` again. ``LLC``
# stays ``LLC``: that is the form, not an abbreviation to expand.
# A token that is one of these keys is mapped and not treated as a cut
# word. ``INC`` must not grow into ``Incorporated``, and ``CORP`` must
# not grow into ``Corporation``.
_LEGAL_FORM_DISPLAY: tuple[tuple[str, str], ...] = (
    ("CORPORATION", "Corporation"),
    ("CORP", "Corp."),
    ("INCORPORATED", "Incorporated"),
    ("INC", "Inc."),
    ("COMPANY", "Company"),
    ("CO", "Co."),
    ("LLC", "LLC"),
    ("LTD", "Ltd"),
    ("LIMITED", "Limited"),
    ("GMBH", "GmbH"),
)
_LEGAL_FORMS: dict[str, str] = dict(_LEGAL_FORM_DISPLAY)

# The spec's ellipsis (U+2026), not three ASCII periods. A cut word that
# two legal forms could continue is left unfinished so the report does
# not invent a suffix.
_CUT_MARK = "\u2026"


def supplier_display_name(name: str | None) -> str | None:
    """The report spelling of one supplier name.

    A name that is not all upper case is an Oracle spelling and is
    returned unchanged. An all-upper-case name is title-cased. ``&`` is
    kept. A whole legal-form token uses the spelling in
    ``_LEGAL_FORM_DISPLAY``.

    SAP cuts ``NAME1`` at 35 characters. When the stored name is exactly
    that long and the last word is not itself a legal form, that word is
    the start of a form that was cut. It is completed only when exactly
    one legal form starts with it (``INCOR`` becomes Incorporated,
    ``LL`` becomes LLC). Zero matches or two matches keep the fragment
    and append an ellipsis, because guessing would publish the wrong
    company.
    """
    if name is None:
        return None
    if not name.isupper():
        return name

    raw_words = name.split()
    display_words = [_display_word(word) for word in raw_words]
    if len(name) == SAP_NAME1_WIDTH and raw_words:
        last = raw_words[-1]
        if last not in _LEGAL_FORMS:
            matches = [
                form for form in _LEGAL_FORMS if form.startswith(last)
            ]
            if len(matches) == 1:
                display_words[-1] = _LEGAL_FORMS[matches[0]]
            else:
                display_words[-1] = display_words[-1] + _CUT_MARK
    return " ".join(display_words)


def _display_word(word: str) -> str:
    """One token in report spelling. ``&`` is not a word to title-case."""
    if word == "&":
        return "&"
    mapped = _LEGAL_FORMS.get(word)
    if mapped is not None:
        return mapped
    return word.title()


# A Python UDF. Conformed suppliers are about 60 rows, so a row-at-a-time
# call costs less to read than the same legal-form table written out as
# Spark expressions. The function above is the rule the tests call.
_supplier_display_name_udf = F.udf(supplier_display_name, StringType())


def supplier_display_name_column(name: Column | str) -> Column:
    """``supplier_display_name`` for a Spark column.

    A Python UDF is used on purpose. The conformed supplier table is
    about 60 rows, and the rule is the pure function above, so the column
    cannot drift from the unit tests.
    """
    column = F.col(name) if isinstance(name, str) else name
    return _supplier_display_name_udf(column)
