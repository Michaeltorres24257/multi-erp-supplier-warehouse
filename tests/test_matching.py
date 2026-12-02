"""Tests for supplier-name matching expressions.

Each case is a tiny hand-built frame. The values are the ones in Phase 4
spec section 4.1: the canonical-name table, a SAP name cut at 35 characters,
a DBA abbreviation, and whole-word prefixes.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from lakeview.matching import SAP_NAME1_WIDTH, canonical_name, starts_with_words, truncated_prefix


def _parse(spark: SparkSession, values: list[str | None], parser) -> list:
    """Apply one expression and return Python values in input order.

    Spark does not keep row order, so the id is there only to sort the
    collected rows back into the order of ``values``.
    """
    frame = spark.createDataFrame(
        [(index, value) for index, value in enumerate(values)],
        ["row_id", "raw"],
    )
    rows = (
        frame.select(parser("raw").alias("parsed"), "row_id")
        .orderBy("row_id")
        .collect()
    )
    return [row.parsed for row in rows]


def test_canonical_name_strips_punctuation_and_legal_suffixes(
    spark: SparkSession,
) -> None:
    """Upper case, ``&`` to AND, punctuation to spaces, trailing suffixes off.

    ``Inc``, ``Incorporated``, ``Co``, and ``GmbH`` are the same kind of
    token, so those spellings land on one name. A blank cell is null.
    """
    assert _parse(
        spark,
        [
            "Apex Precision Components, Inc.",
            "APEX PRECISION COMPONENTS INC",
            "Apex Precision Components Incorporated",
            "Summit Bolt & Screw Industries Co.",
            "Summit Bolt and Screw Industries Co",
            "Stuttgart Seal Systems GmbH",
            "",
            None,
        ],
        canonical_name,
    ) == [
        "APEX PRECISION COMPONENTS",
        "APEX PRECISION COMPONENTS",
        "APEX PRECISION COMPONENTS",
        "SUMMIT BOLT AND SCREW INDUSTRIES",
        "SUMMIT BOLT AND SCREW INDUSTRIES",
        "STUTTGART SEAL SYSTEMS",
        None,
        None,
    ]


def test_truncated_prefix_drops_the_cut_token_only_at_name1_width(
    spark: SparkSession,
) -> None:
    """A 35-character NAME1 loses its last token. A shorter name has no prefix.

    ``CORPORA`` is ``CORPORATION`` cut off by the field width, so it is not
    in the suffix list and has to be removed here. ``APEX BEARING INC`` fits
    in the field, so the truncation rule does not apply to it.
    """
    cut_name = "GREAT LAKES FASTENER SUPPLY CORPORA"
    assert len(cut_name) == SAP_NAME1_WIDTH

    assert _parse(
        spark,
        [cut_name, "APEX BEARING INC"],
        truncated_prefix,
    ) == [
        "GREAT LAKES FASTENER SUPPLY",
        None,
    ]


def test_dba_name_does_not_canonicalize_to_the_legal_name(
    spark: SparkSession,
) -> None:
    """Initials are not expanded. A steward override has to make this pair.

    Oracle sometimes holds ``LA Components`` for Liberty Alloys Components
    Inc. Those strings stay different after normalization, which is why a
    name rule cannot match a DBA (ADR-010).
    """
    assert _parse(
        spark,
        ["LA Components", "Liberty Alloys Components Inc."],
        canonical_name,
    ) == [
        "LA COMPONENTS",
        "LIBERTY ALLOYS COMPONENTS",
    ]


def test_starts_with_words_stops_at_a_word_boundary(spark: SparkSession) -> None:
    """A prefix matches on whole words only. A null name is not a match.

    ``APEX BEARINGS SUPPLY`` contains the letters of ``APEX BEARING`` and is
    still a different company. Equal names match. A null on either side is
    false so an unknown name cannot satisfy the truncation rule.
    """
    frame = spark.createDataFrame(
        [
            (0, "APEX BEARING TECHNOLOGIES", "APEX BEARING"),
            (1, "APEX BEARINGS SUPPLY", "APEX BEARING"),
            (2, "APEX BEARING", "APEX BEARING"),
            (3, None, "APEX BEARING"),
            (4, "APEX BEARING", None),
            (5, None, None),
        ],
        ["row_id", "full_name", "prefix"],
    )
    rows = (
        frame.select(
            starts_with_words("full_name", "prefix").alias("matched"),
            "row_id",
        )
        .orderBy("row_id")
        .collect()
    )
    assert [row.matched for row in rows] == [
        True,
        False,
        True,
        False,
        False,
        False,
    ]
