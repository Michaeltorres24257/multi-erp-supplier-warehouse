"""One supplier row across SAP and Oracle.

SAP ``LIFNR`` and Oracle ``VENDOR_ID`` are different numbers for the same
company. This module decides which silver rows are that company. It does
not guess. A steward override is applied first, then an exact canonical
name, then a name SAP may have cut at 35 characters. Each step only sees
suppliers the earlier steps did not take. A rule that finds two
candidates matches nobody: a missed pair can be fixed, and a wrong merge
corrupts every report about both companies (ADR-010, ADR-021).

``supplier_id`` is ``SAP-<lifnr>`` when a SAP row exists, otherwise
``ORA-<vendor_id>``. The same inputs always produce the same key
(ADR-023). ``lifnr`` stays text so the leading zeros survive.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakeview.display import supplier_display_name_column
from lakeview.matching import canonical_name, starts_with_words, truncated_prefix


def _sap_side(sap_suppliers: DataFrame) -> DataFrame:
    """SAP columns, plus the two name forms the later rules compare.

    ``sap_name`` stays the silver text. The canonical form and the
    truncated prefix are only for matching. A numeric cast of ``lifnr``
    would drop the leading zeros, so the key is left as a string.
    """
    return sap_suppliers.select(
        F.col("lifnr"),
        F.col("supplier_name").alias("sap_name"),
        canonical_name("supplier_name").alias("sap_canon"),
        truncated_prefix("supplier_name").alias("sap_prefix"),
        F.col("country").alias("sap_country"),
        F.col("city").alias("sap_city"),
        F.col("_extract_date").alias("sap_extract_date"),
    )


def _oracle_side(oracle_suppliers: DataFrame) -> DataFrame:
    """Oracle columns, plus the canonical name a SAP rule compares to.

    ``vendor_id`` is cast to bigint so a hand-built int and the silver
    long join as the same type. It is already a number in Oracle. This
    cast is not applied to a SAP key.
    """
    return oracle_suppliers.select(
        F.col("vendor_id").cast("bigint").alias("vendor_id"),
        F.col("supplier_name").alias("oracle_name"),
        canonical_name("supplier_name").alias("oracle_canon"),
        F.col("country").alias("oracle_country"),
        F.col("city").alias("oracle_city"),
        F.col("_extract_date").alias("oracle_extract_date"),
    )


def _apply_overrides(
    sap: DataFrame,
    oracle: DataFrame,
    overrides: DataFrame,
) -> DataFrame:
    """Steward pairs whose SAP id and Oracle id are both in this extract.

    A person's decision outranks a name rule, so this runs first. The
    join is inner on both keys. An override that names an id the master
    does not have is not applied, and it does not remove the side that
    does exist. That supplier can still match by name, or it stays
    single-source and the match summary counts it there.
    """
    keys = overrides.select("sap_lifnr", "oracle_vendor_id")
    return (
        keys.alias("ov")
        .join(
            sap.alias("sap"),
            F.col("ov.sap_lifnr") == F.col("sap.lifnr"),
            how="inner",
        )
        .join(
            oracle.alias("ora"),
            F.col("ov.oracle_vendor_id") == F.col("ora.vendor_id"),
            how="inner",
        )
        .select(
            F.col("sap.lifnr").alias("lifnr"),
            F.col("ora.vendor_id").alias("vendor_id"),
            F.col("sap.sap_name").alias("sap_name"),
            F.col("ora.oracle_name").alias("oracle_name"),
            F.col("sap.sap_country").alias("sap_country"),
            F.col("ora.oracle_country").alias("oracle_country"),
            F.col("sap.sap_city").alias("sap_city"),
            F.col("ora.oracle_city").alias("oracle_city"),
            F.col("sap.sap_extract_date").alias("sap_extract_date"),
            F.col("ora.oracle_extract_date").alias("oracle_extract_date"),
        )
    )


def _exact_candidates(sap: DataFrame, oracle: DataFrame) -> DataFrame:
    """SAP and Oracle rows whose canonical names are equal.

    A blank name canonicalizes to null. Two nulls are not the same
    company, so a null canonical name is not a candidate.
    """
    same_name = F.col("sap_canon").isNotNull() & (
        F.col("sap_canon") == F.col("oracle_canon")
    )
    return sap.join(oracle, same_name, how="inner")


def _truncated_candidates(sap: DataFrame, oracle: DataFrame) -> DataFrame:
    """Oracle names that continue a SAP name cut at 35 characters.

    ``truncated_prefix`` is null when NAME1 was stored in full, and those
    rows are not candidates. The prefix test is whole words. A plain
    ``startswith`` would treat ``APEX BEARING`` as the start of
    ``APEX BEARINGS`` and merge two companies.
    """
    cut_name_continues = F.col("sap_prefix").isNotNull() & starts_with_words(
        F.col("oracle_canon"),
        F.col("sap_prefix"),
    )
    return sap.join(oracle, cut_name_continues, how="inner")


def _one_to_one(candidates: DataFrame) -> DataFrame:
    """Keep a pair only when each side has this one candidate.

    The SAP count is how many Oracle rows this step paired with that
    vendor. The Oracle count is how many SAP rows it paired with that
    vendor. Both have to be 1. A name shared by two companies stays
    unmatched on every side, for a later rule or for a single-source row.

    The counts are windows, not a self-join. Self-joining a DataFrame
    with its own aggregates copies its whole lineage into the plan at
    every matching step. On 82 suppliers the plan grew to about 3,500
    lines.
    """
    return (
        candidates.withColumn(
            "_sap_candidates",
            F.count("*").over(Window.partitionBy("lifnr")),
        )
        .withColumn(
            "_oracle_candidates",
            F.count("*").over(Window.partitionBy("vendor_id")),
        )
        .filter(
            (F.col("_sap_candidates") == F.lit(1))
            & (F.col("_oracle_candidates") == F.lit(1))
        )
        .drop("_sap_candidates", "_oracle_candidates")
    )


def _without_matched(
    sap: DataFrame,
    oracle: DataFrame,
    matched: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Suppliers this step did not pair.

    The next rule sees only these rows. A supplier already matched stays
    matched, so a later rule cannot also claim that Oracle vendor.
    """
    return (
        sap.join(matched.select("lifnr"), "lifnr", how="left_anti"),
        oracle.join(matched.select("vendor_id"), "vendor_id", how="left_anti"),
    )


def _matched_rows(
    pairs: DataFrame,
    method: str,
    *,
    use_oracle_name: bool,
) -> DataFrame:
    """One conformed row for a pair both ERPs already agreed on.

    A matched row has a SAP record, so ``supplier_id`` is ``SAP-<lifnr>``.
    ``use_oracle_name`` is true for a name rule: Oracle holds the full
    mixed-case spelling, and SAP may have cut it at 35 characters. It is
    false for a steward override: that pair exists because the Oracle
    name is an abbreviation, so the SAP name is the legal one.

    Country and city prefer SAP, then Oracle. ``_extract_date`` does the
    same. Both ERPs are loaded for one extract, and preferring SAP keeps
    the value from depending on which side of the join is read last.
    """
    supplier_name = F.col("oracle_name") if use_oracle_name else F.col("sap_name")
    return pairs.select(
        F.concat(F.lit("SAP-"), F.col("lifnr")).alias("supplier_id"),
        F.col("lifnr").alias("sap_lifnr"),
        F.col("vendor_id").alias("oracle_vendor_id"),
        supplier_name.alias("supplier_name"),
        F.col("sap_name"),
        F.col("oracle_name"),
        F.coalesce(F.col("sap_country"), F.col("oracle_country")).alias("country"),
        F.coalesce(F.col("sap_city"), F.col("oracle_city")).alias("city"),
        F.lit(method).alias("match_method"),
        F.coalesce(
            F.col("sap_extract_date"),
            F.col("oracle_extract_date"),
        ).alias("_extract_date"),
    )


def _sap_only_rows(sap: DataFrame) -> DataFrame:
    """A SAP vendor no rule paired with an Oracle vendor."""
    return sap.select(
        F.concat(F.lit("SAP-"), F.col("lifnr")).alias("supplier_id"),
        F.col("lifnr").alias("sap_lifnr"),
        F.lit(None).cast("bigint").alias("oracle_vendor_id"),
        F.col("sap_name").alias("supplier_name"),
        F.col("sap_name"),
        F.lit(None).cast("string").alias("oracle_name"),
        F.col("sap_country").alias("country"),
        F.col("sap_city").alias("city"),
        F.lit("SAP_ONLY").alias("match_method"),
        F.col("sap_extract_date").alias("_extract_date"),
    )


def _oracle_only_rows(oracle: DataFrame) -> DataFrame:
    """An Oracle vendor no rule paired with a SAP vendor.

    There is no SAP record, so the key is ``ORA-<vendor_id>`` and the
    displayed name is the Oracle name.
    """
    return oracle.select(
        F.concat(F.lit("ORA-"), F.col("vendor_id").cast("string")).alias(
            "supplier_id"
        ),
        F.lit(None).cast("string").alias("sap_lifnr"),
        F.col("vendor_id").alias("oracle_vendor_id"),
        F.col("oracle_name").alias("supplier_name"),
        F.lit(None).cast("string").alias("sap_name"),
        F.col("oracle_name"),
        F.col("oracle_country").alias("country"),
        F.col("oracle_city").alias("city"),
        F.lit("ORACLE_ONLY").alias("match_method"),
        F.col("oracle_extract_date").alias("_extract_date"),
    )


def build_conformed_suppliers(
    sap_suppliers: DataFrame,
    oracle_suppliers: DataFrame,
    overrides: DataFrame,
) -> DataFrame:
    """One row per real supplier, with the rule that linked the ERPs.

    Steps run in this order, and each one only sees suppliers still
    unmatched:

    1. ``STEWARD_OVERRIDE`` — both ids in the override exist in silver.
    2. ``NAME_EXACT`` — equal canonical names, and one candidate each side.
    3. ``NAME_TRUNCATED`` — Oracle continues a cut SAP name, one each side.
    4. ``SAP_ONLY`` / ``ORACLE_ONLY`` — whatever is left.

    Inputs are the silver master tables, not bronze. ``sap_suppliers``
    uses ``lifnr`` and ``supplier_name``. ``oracle_suppliers`` uses
    ``vendor_id`` and ``supplier_name``. ``overrides`` uses ``sap_lifnr``
    and ``oracle_vendor_id``.

    Every output row, matched or single-source, gets ``display_name``
    from ``supplier_name``. ``supplier_name`` itself stays the spelling
    the match stored, so the source text is still on the row (ADR-031).
    """
    sap = _sap_side(sap_suppliers)
    oracle = _oracle_side(oracle_suppliers)

    by_steward = _apply_overrides(sap, oracle, overrides)
    sap, oracle = _without_matched(sap, oracle, by_steward)

    by_exact_name = _one_to_one(_exact_candidates(sap, oracle))
    sap, oracle = _without_matched(sap, oracle, by_exact_name)

    by_truncated_name = _one_to_one(_truncated_candidates(sap, oracle))
    sap, oracle = _without_matched(sap, oracle, by_truncated_name)

    combined = (
        _matched_rows(by_steward, "STEWARD_OVERRIDE", use_oracle_name=False)
        .unionByName(
            _matched_rows(by_exact_name, "NAME_EXACT", use_oracle_name=True)
        )
        .unionByName(
            _matched_rows(
                by_truncated_name,
                "NAME_TRUNCATED",
                use_oracle_name=True,
            )
        )
        .unionByName(_sap_only_rows(sap))
        .unionByName(_oracle_only_rows(oracle))
    )
    # display_name sits next to supplier_name. The source spelling stays
    # in supplier_name; this column is only the report spelling.
    return combined.withColumn(
        "display_name",
        supplier_display_name_column("supplier_name"),
    ).select(
        "supplier_id",
        "sap_lifnr",
        "oracle_vendor_id",
        "supplier_name",
        "display_name",
        "sap_name",
        "oracle_name",
        "country",
        "city",
        "match_method",
        "_extract_date",
    )


def supplier_match_summary(conformed: DataFrame) -> DataFrame:
    """How many suppliers each rule produced.

    One row per ``match_method`` that is present, with a ``suppliers``
    count. A jump in ``SAP_ONLY`` means a name rule stopped matching.
    That shows up here instead of disappearing inside a merge. An
    override that named an unknown id never becomes its own method: the
    supplier stays in the single-source count.
    """
    return (
        conformed.groupBy("match_method")
        .agg(F.count("*").alias("suppliers"))
        .orderBy("match_method")
    )
