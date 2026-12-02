"""Column-name sanitizer for bronze tables.

Delta cannot store source headers such as ``Qty Inspected `` (a trailing
space) or ``Part #``. Bronze renames every top-level column to lowercase
snake_case before the load-metadata columns are added. Those metadata names
start with ``_``; running this sanitizer afterwards would strip that prefix
(``_source_file`` would become ``source_file``). Nested fields inside Oracle
``LINES`` are left alone here; silver names them.
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame

# After ``#`` has been spelled out and the name lowercased, anything that is
# not a letter or digit is punctuation or whitespace. A run of those becomes
# one underscore so ``PO_HEADER_ID`` stays ``po_header_id`` and ``Part #``
# (already ``part num``) becomes ``part_num``.
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def sanitize_column_name(name: str) -> str:
    """Turn one source header into a Delta-safe snake_case name.

    The steps stay in this order on purpose. ``#`` is replaced with ``num``
    before other punctuation is collapsed, so ``Part #`` becomes ``part_num``.
    Collapsing first would turn the ``#`` into an underscore and then strip
    it, leaving ``part``.
    """
    cleaned = name.strip()
    cleaned = cleaned.replace("#", "num")
    cleaned = cleaned.lower()
    cleaned = _NON_ALNUM.sub("_", cleaned)
    return cleaned.strip("_")


def sanitize_columns(df: DataFrame) -> DataFrame:
    """Rename every column with :func:`sanitize_column_name`.

    Two different headers can land on the same name (``Part #`` and
    ``part_num`` both become ``part_num``). Spark would keep both columns
    under that one name, and a later select-by-name would read only one of
    them. Raise instead of dropping a column.
    """
    original_names = list(df.columns)
    sanitized = [sanitize_column_name(name) for name in original_names]

    first_seen: dict[str, str] = {}
    collisions: list[str] = []
    for original, new_name in zip(original_names, sanitized, strict=True):
        earlier = first_seen.get(new_name)
        if earlier is not None:
            collisions.append(
                f"{earlier!r} and {original!r} both become {new_name!r}"
            )
        else:
            first_seen[new_name] = original

    if collisions:
        detail = "; ".join(collisions)
        raise ValueError(f"sanitized column names are not unique: {detail}")

    # Safe to key the map by the original name: a repeated original would
    # already have been reported as a collision above.
    return df.withColumnsRenamed(dict(zip(original_names, sanitized, strict=True)))
