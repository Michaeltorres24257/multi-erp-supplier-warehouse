"""Link each clean inspection to the supplier and PO line the evidence supports.

A PO number is a key the ERP stored. A supplier name in the spreadsheet
was typed by a person. The PO is tried first (ADR-021). A rule that
finds two candidates matches nobody: linking the wrong supplier
corrupts that company's quality numbers, and a miss stays visible as
unresolved.

``part_id`` is the manufacturer part number (ADR-023). The sheet may
name the part by a SAP material number, an Oracle item number, or that
manufacturer number. A vendor that is not in the master leaves
``supplier_id`` null. The purchase still happened (ADR-018). Phase 5
points that row at an unknown supplier.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakeview.matching import canonical_name, starts_with_words

# Notes the spec spells out. A successful PO, single-seller, or name link
# has no note: the method column already says how the row was reached.
_SUPPLIER_UNKNOWN = "supplier not in vendor master"
_NO_SUPPLIER = "no supplier match"
_AMBIGUOUS_NAME = "ambiguous name: "


def _blank_to_null(column: str) -> Column:
    """Trimmed text, or null when the cell is empty.

    A blank PO number or part reference is an unknown value. Left as
    ``""`` it would match another blank key.
    """
    text = F.trim(F.col(column).cast("string"))
    return F.nullif(text, F.lit(""))


def _exactly_one(candidates: DataFrame, key: str) -> DataFrame:
    """Rows whose ``key`` has this one candidate.

    The count is a window. Joining the frame to its own grouped counts
    copies the whole plan into itself at every step, which is the
    self-join supplier matching already grew past. Zero candidates never
    reach this function. Two or more are dropped, and the caller leaves
    that inspection for a later rule.
    """
    return (
        candidates.withColumn(
            "_candidates",
            F.count("*").over(Window.partitionBy(key)),
        )
        .filter(F.col("_candidates") == F.lit(1))
        .drop("_candidates")
    )


def _unmatched(inspections: DataFrame, linked: DataFrame) -> DataFrame:
    """Inspections ``linked`` did not take.

    A stronger method already wrote a row. The next method must not
    write a second one for the same inspection.
    """
    return inspections.join(
        linked.select("inspection_id"),
        "inspection_id",
        how="left_anti",
    )


def _with_priority(links: DataFrame, priority: int) -> DataFrame:
    """Tag a method's rows so a later window can keep the strongest one.

    Lower numbers are stronger evidence. The tag is not an output column.
    """
    return links.withColumn("_priority", F.lit(priority))


def _strongest(matched: DataFrame) -> DataFrame:
    """One row per inspection: the method with the strongest evidence.

    An inspection can satisfy a weaker rule as well as a stronger one
    (a PO line's vendor is also a seller of the part). ``row_number``
    keeps the strongest. A join back to a grouped count would copy this
    plan into itself, which is the same growth a self-join caused.
    """
    ranked = matched.withColumn(
        "_rank",
        F.row_number().over(
            Window.partitionBy("inspection_id").orderBy("_priority")
        ),
    )
    return ranked.filter(F.col("_rank") == F.lit(1)).drop("_rank", "_priority")


def _part_match_keys(sap_parts: DataFrame, oracle_parts: DataFrame) -> DataFrame:
    """Each reference string that names one manufacturer part.

    The sheet uses one of three forms. SAP stores the material number
    with leading zeros; the sheet drops them. The item number and the
    manufacturer part number are compared as written. The same part can
    appear under more than one of these keys. That is still one part.
    An empty key is dropped so it cannot match an empty reference.
    """
    material = sap_parts.select(
        F.regexp_replace(F.col("matnr"), "^0+", "").alias("match_key"),
        F.col("mfr_part_number").alias("part_id"),
    )
    sap_mfr = sap_parts.select(
        F.col("mfr_part_number").alias("match_key"),
        F.col("mfr_part_number").alias("part_id"),
    )
    item = oracle_parts.select(
        F.col("item_number").alias("match_key"),
        F.col("mfr_part_number").alias("part_id"),
    )
    oracle_mfr = oracle_parts.select(
        F.col("mfr_part_number").alias("match_key"),
        F.col("mfr_part_number").alias("part_id"),
    )
    keys = material.unionByName(sap_mfr).unionByName(item).unionByName(oracle_mfr)
    filled = F.col("match_key").isNotNull() & (F.col("match_key") != F.lit(""))
    filled = filled & F.col("part_id").isNotNull() & (F.col("part_id") != F.lit(""))
    return keys.filter(filled).dropDuplicates(["match_key", "part_id"])


def _resolved_part_ids(inspections: DataFrame, keys: DataFrame) -> DataFrame:
    """``inspection_id`` and ``part_id`` where the reference names one part.

    Two keys that lead to the same manufacturer part are one candidate.
    Two different parts are not a match: the inspection would be filed
    under an arbitrary part. Those inspections are absent here, and the
    caller leaves ``part_id`` null.
    """
    hits = (
        inspections.filter(F.col("part_ref").isNotNull())
        .select("inspection_id", "part_ref")
        .join(keys, F.col("part_ref") == F.col("match_key"), how="inner")
        .select("inspection_id", "part_id")
        .dropDuplicates(["inspection_id", "part_id"])
    )
    return _exactly_one(hits, "inspection_id")


def _prepare_inspections(
    qms_inspections: DataFrame,
    sap_parts: DataFrame,
    oracle_parts: DataFrame,
) -> DataFrame:
    """One inspection, with its system and its manufacturer part.

    Plant ``1000`` is the SAP plant and ``204`` is the Oracle plant.
    Any other code has a null system, so it cannot match a PO line.
    ``_typed_canon`` is the form the name rule compares. It is not an
    output column.
    """
    inspections = qms_inspections.select(
        F.col("inspection_id"),
        _blank_to_null("supplier_text").alias("supplier_text"),
        _blank_to_null("po_number").alias("po_number"),
        _blank_to_null("part_ref").alias("part_ref"),
        _blank_to_null("plant_code").alias("plant_code"),
        F.col("_extract_date"),
    ).withColumn(
        "source_system",
        F.when(F.col("plant_code") == F.lit("1000"), F.lit("SAP")).when(
            F.col("plant_code") == F.lit("204"), F.lit("ORACLE")
        ),
    )
    resolved = _resolved_part_ids(
        inspections,
        _part_match_keys(sap_parts, oracle_parts),
    )
    return inspections.join(resolved, "inspection_id", how="left").select(
        F.col("inspection_id"),
        F.col("supplier_text"),
        F.col("po_number"),
        F.col("part_id"),
        F.col("source_system"),
        canonical_name("supplier_text").alias("_typed_canon"),
        F.col("_extract_date"),
    )


def _sap_clean_lines(
    sap_po_lines: DataFrame,
    sap_parts: DataFrame,
    conformed_suppliers: DataFrame,
) -> DataFrame:
    """Clean SAP lines, each carrying the manufacturer part and supplier.

    The line stores ``matnr``. The part the inspection resolved is the
    manufacturer part number, so the material master is the translation.
    The vendor join is a left join: a lifnr missing from the master
    stays on the line with a null supplier (ADR-018). An inner join
    would hide that purchase. ``lifnr`` stays text.
    """
    parts = sap_parts.select(
        F.col("matnr"),
        F.col("mfr_part_number").alias("part_id"),
    )
    vendors = conformed_suppliers.select(
        F.col("sap_lifnr").alias("lifnr"),
        F.col("supplier_id"),
    )
    return (
        sap_po_lines.select("po_number", "po_line", "lifnr", "matnr")
        .join(parts, "matnr", how="inner")
        .join(vendors, "lifnr", how="left")
        .select(
            F.lit("SAP").alias("source_system"),
            F.col("po_number"),
            F.col("po_line").alias("po_line_key"),
            F.col("part_id"),
            F.col("supplier_id"),
        )
    )


def _oracle_clean_lines(
    oracle_po_lines: DataFrame,
    oracle_parts: DataFrame,
    conformed_suppliers: DataFrame,
) -> DataFrame:
    """Clean Oracle lines, each carrying the manufacturer part and supplier.

    The line stores ``item_id``. The inspection's part is the
    manufacturer part number, so the item master is the translation.
    ``po_line_id`` becomes text so it can share a column with SAP's
    ``po_line``. Both ids are cast to bigint: a hand-built int and the
    silver long are the same key. This cast is not applied to a SAP key.
    """
    parts = oracle_parts.select(
        F.col("item_id").cast("bigint").alias("item_id"),
        F.col("mfr_part_number").alias("part_id"),
    )
    vendors = conformed_suppliers.select(
        F.col("oracle_vendor_id").cast("bigint").alias("vendor_id"),
        F.col("supplier_id"),
    )
    return (
        oracle_po_lines.select(
            F.col("po_number"),
            F.col("po_line_id").cast("bigint").cast("string").alias("po_line_key"),
            F.col("vendor_id").cast("bigint").alias("vendor_id"),
            F.col("item_id").cast("bigint").alias("item_id"),
        )
        .join(parts, "item_id", how="inner")
        .join(vendors, "vendor_id", how="left")
        .select(
            F.lit("ORACLE").alias("source_system"),
            F.col("po_number"),
            F.col("po_line_key"),
            F.col("part_id"),
            F.col("supplier_id"),
        )
    )


def _clean_po_lines(
    sap_po_lines: DataFrame,
    oracle_po_lines: DataFrame,
    sap_parts: DataFrame,
    oracle_parts: DataFrame,
    conformed_suppliers: DataFrame,
) -> DataFrame:
    """Clean lines from both ERPs, one row per line and supplier.

    A repeated master row must not look like a second line. Two
    different parts, or two suppliers, on the same line stay as two
    rows, and the PO rule then matches neither.
    """
    sap = _sap_clean_lines(sap_po_lines, sap_parts, conformed_suppliers)
    oracle = _oracle_clean_lines(oracle_po_lines, oracle_parts, conformed_suppliers)
    return sap.unionByName(oracle).dropDuplicates(
        ["source_system", "po_number", "po_line_key", "part_id", "supplier_id"]
    )


def _select_links(
    frame: DataFrame,
    supplier_id: Column,
    po_number: Column,
    po_line_key: Column,
    link_method: str,
    link_note: Column,
) -> DataFrame:
    """The section 4.4 columns, in that order.

    Every method returns this schema, so the union does not reorder
    columns or invent a null for one that a method forgot.
    ``link_method`` is a literal because one inspection has one method.
    """
    return frame.select(
        F.col("inspection_id"),
        supplier_id.alias("supplier_id"),
        F.col("part_id"),
        F.col("source_system"),
        po_number.alias("po_number"),
        po_line_key.alias("po_line_key"),
        F.lit(link_method).alias("link_method"),
        link_note.alias("link_note"),
        F.col("_extract_date"),
    )


def _po_line_links(inspections: DataFrame, lines: DataFrame) -> DataFrame:
    """Inspections whose PO number and part pick out one clean line.

    The line has to be in the inspection's system. A null PO number or
    a null part does not match. Two lines for that part on that PO are
    not one line, so neither is kept. A line whose vendor is not in the
    master is still the line: the supplier is null and the note says why.
    """
    candidates = (
        inspections.alias("insp")
        .join(
            lines.alias("ln"),
            (F.col("insp.source_system") == F.col("ln.source_system"))
            & F.col("insp.po_number").isNotNull()
            & (F.col("insp.po_number") == F.col("ln.po_number"))
            & F.col("insp.part_id").isNotNull()
            & (F.col("insp.part_id") == F.col("ln.part_id")),
            how="inner",
        )
        .select(
            F.col("insp.inspection_id").alias("inspection_id"),
            F.col("ln.supplier_id").alias("supplier_id"),
            F.col("insp.part_id").alias("part_id"),
            F.col("insp.source_system").alias("source_system"),
            F.col("ln.po_number").alias("po_number"),
            F.col("ln.po_line_key").alias("po_line_key"),
            F.col("insp._extract_date").alias("_extract_date"),
        )
        .dropDuplicates(["inspection_id", "po_line_key", "supplier_id"])
    )
    unique = _exactly_one(candidates, "inspection_id")
    missing_vendor = F.when(
        F.col("supplier_id").isNull(),
        F.lit(_SUPPLIER_UNKNOWN),
    ).otherwise(F.lit(None).cast("string"))
    return _select_links(
        unique,
        F.col("supplier_id"),
        F.col("po_number"),
        F.col("po_line_key"),
        "PO_LINE",
        missing_vendor,
    )


def _quarantine_links(
    inspections: DataFrame,
    sap_po_lines_quarantine: DataFrame,
    sap_parts: DataFrame,
) -> DataFrame:
    """Inspections whose PO and part sit on one rejected SAP line.

    Only the SAP quarantine is an input. An Oracle inspection does not
    look here. There is no supplier: the line never reached the clean
    PO table. The note is the rule that rejected the line, so the row
    says why it has no vendor. Two rejected lines for the same part are
    not one line, and neither is kept.
    """
    parts = sap_parts.select(
        F.col("matnr"),
        F.col("mfr_part_number").alias("part_id"),
    )
    rejected = (
        sap_po_lines_quarantine.select(
            F.col("po_number"),
            F.col("po_line").alias("po_line_key"),
            F.col("matnr"),
            F.col("_dq_rule").alias("link_note"),
        )
        .join(parts, "matnr", how="inner")
        .drop("matnr")
        .dropDuplicates(["po_number", "po_line_key", "part_id", "link_note"])
    )
    candidates = (
        inspections.alias("insp")
        .join(
            rejected.alias("bad"),
            (F.col("insp.source_system") == F.lit("SAP"))
            & F.col("insp.po_number").isNotNull()
            & (F.col("insp.po_number") == F.col("bad.po_number"))
            & F.col("insp.part_id").isNotNull()
            & (F.col("insp.part_id") == F.col("bad.part_id")),
            how="inner",
        )
        .select(
            F.col("insp.inspection_id").alias("inspection_id"),
            F.col("insp.part_id").alias("part_id"),
            F.col("insp.source_system").alias("source_system"),
            F.col("bad.po_number").alias("po_number"),
            F.col("bad.po_line_key").alias("po_line_key"),
            F.col("bad.link_note").alias("link_note"),
            F.col("insp._extract_date").alias("_extract_date"),
        )
        .dropDuplicates(["inspection_id", "po_line_key", "link_note"])
    )
    unique = _exactly_one(candidates, "inspection_id")
    return _select_links(
        unique,
        F.lit(None).cast("string"),
        F.col("po_number"),
        F.col("po_line_key"),
        "PO_LINE_QUARANTINED",
        F.col("link_note"),
    )


def _sellers(lines: DataFrame, conformed_suppliers: DataFrame) -> DataFrame:
    """One row per system, part, and supplier who has a clean line for it.

    A line with no vendor is not a seller. The names are both spellings
    on the conformed row, in the form the name rule compares. A supplier
    found through a SAP line can still be recognized by its Oracle name,
    and the other way around. Many lines for the same supplier are one
    seller.
    """
    names = conformed_suppliers.select(
        F.col("supplier_id"),
        canonical_name("sap_name").alias("sap_canon"),
        canonical_name("oracle_name").alias("oracle_canon"),
    )
    who = (
        lines.filter(F.col("supplier_id").isNotNull())
        .select("source_system", "part_id", "supplier_id")
        .dropDuplicates(["source_system", "part_id", "supplier_id"])
    )
    return who.join(names, "supplier_id", how="inner")


def _single_supplier_links(inspections: DataFrame, sellers: DataFrame) -> DataFrame:
    """Inspections whose part has one seller in that system.

    The typed name is not consulted. One approved source is enough, and
    a typo in the sheet must not throw that link away. Two sellers are
    not one seller: those inspections stay for the name rule. No PO line
    is chosen, because this rule identified a supplier, not a line.
    """
    candidates = (
        inspections.alias("insp")
        .join(
            sellers.alias("seller"),
            (F.col("insp.source_system") == F.col("seller.source_system"))
            & F.col("insp.part_id").isNotNull()
            & (F.col("insp.part_id") == F.col("seller.part_id")),
            how="inner",
        )
        .select(
            F.col("insp.inspection_id").alias("inspection_id"),
            F.col("seller.supplier_id").alias("supplier_id"),
            F.col("insp.part_id").alias("part_id"),
            F.col("insp.source_system").alias("source_system"),
            F.col("insp.po_number").alias("po_number"),
            F.col("insp._extract_date").alias("_extract_date"),
        )
        .dropDuplicates(["inspection_id", "supplier_id"])
    )
    unique = _exactly_one(candidates, "inspection_id")
    return _select_links(
        unique,
        F.col("supplier_id"),
        F.col("po_number"),
        F.lit(None).cast("string"),
        "PART_SINGLE_SUPPLIER",
        F.lit(None).cast("string"),
    )


def _name_matches_seller() -> Column:
    """True when the typed name and either stored name share a word prefix.

    Either side may be the longer one. The sheet often keeps the first
    words of the legal name, and a SAP name may be the longer text cut
    at 35 characters. A partial word is not a prefix. That check is
    :func:`starts_with_words`. A null stored name is not a match, so an
    Oracle-only supplier is compared on the Oracle name alone.
    """
    typed = "insp._typed_canon"
    return (
        starts_with_words(F.col(typed), F.col("seller.sap_canon"))
        | starts_with_words(F.col("seller.sap_canon"), F.col(typed))
        | starts_with_words(F.col(typed), F.col("seller.oracle_canon"))
        | starts_with_words(F.col("seller.oracle_canon"), F.col(typed))
    )


def _name_candidate_rows(inspections: DataFrame, sellers: DataFrame) -> DataFrame:
    """Sellers of this part whose name matches, with how many there are.

    ``_name_candidates`` is a window over the inspection. One seller who
    matches both of their own names is still one candidate. The count
    stays on the rows that are not exactly one, because the unresolved
    note has to report it.
    """
    hits = (
        inspections.alias("insp")
        .join(
            sellers.alias("seller"),
            (F.col("insp.source_system") == F.col("seller.source_system"))
            & F.col("insp.part_id").isNotNull()
            & (F.col("insp.part_id") == F.col("seller.part_id"))
            & _name_matches_seller(),
            how="inner",
        )
        .select(
            F.col("insp.inspection_id").alias("inspection_id"),
            F.col("seller.supplier_id").alias("supplier_id"),
            F.col("insp.part_id").alias("part_id"),
            F.col("insp.source_system").alias("source_system"),
            F.col("insp.po_number").alias("po_number"),
            F.col("insp._extract_date").alias("_extract_date"),
        )
        .dropDuplicates(["inspection_id", "supplier_id"])
    )
    return hits.withColumn(
        "_name_candidates",
        F.count("*").over(Window.partitionBy("inspection_id")),
    )


def _part_and_name_links(name_rows: DataFrame) -> DataFrame:
    """Inspections whose typed name matches exactly one seller of the part.

    Exactly one seller sharing a whole-word prefix with the typed name
    is a candidate. Two sellers who both share it are not in this
    result. The caller ranks the only-seller rule ahead of this one, so
    an inspection that already has a single seller is not labeled as a
    name match.
    """
    unique = name_rows.filter(F.col("_name_candidates") == F.lit(1)).drop(
        "_name_candidates"
    )
    return _select_links(
        unique,
        F.col("supplier_id"),
        F.col("po_number"),
        F.lit(None).cast("string"),
        "PART_AND_NAME",
        F.lit(None).cast("string"),
    )


def _ambiguous_note() -> Column:
    """The unresolved note: how many names matched, or that none did.

    Two names is not a closer call than three. The count is the number
    of sellers the typed name matched, not the number who sell the part.
    Zero matched names, and a part with no seller at all, are both
    ``no supplier match``. A null count is the zero case: the name
    matched no seller, so there is no ``_name_candidates`` row to join.
    """
    how_many = F.concat(
        F.lit(_AMBIGUOUS_NAME),
        F.col("_name_candidates").cast("string"),
        F.lit(" candidates"),
    )
    return F.when(F.col("_name_candidates") >= F.lit(2), how_many).otherwise(
        F.lit(_NO_SUPPLIER)
    )


def _unresolved_links(inspections: DataFrame, name_rows: DataFrame) -> DataFrame:
    """Inspections no earlier rule could link to one supplier.

    The supplier is null on purpose. Picking one of the candidates
    would publish a guess. The name count is one row per inspection so
    this join does not multiply the inspection.
    """
    counts = name_rows.dropDuplicates(["inspection_id"]).select(
        "inspection_id",
        "_name_candidates",
    )
    noted = inspections.join(counts, "inspection_id", how="left")
    return _select_links(
        noted,
        F.lit(None).cast("string"),
        F.col("po_number"),
        F.lit(None).cast("string"),
        "UNRESOLVED",
        _ambiguous_note(),
    )


def build_inspection_links(
    qms_inspections: DataFrame,
    sap_po_lines: DataFrame,
    oracle_po_lines: DataFrame,
    sap_po_lines_quarantine: DataFrame,
    sap_parts: DataFrame,
    oracle_parts: DataFrame,
    conformed_suppliers: DataFrame,
) -> DataFrame:
    """One row per inspection, with the strongest link the evidence allows.

    Steps run in this order. Each inspection is decided by the first
    step that finds exactly one candidate:

    1. Resolve ``part_id``. Two different parts for one reference leave
       it null.
    2. ``source_system`` from ``plant_code`` (``1000`` SAP, ``204`` ORACLE).
    3. ``PO_LINE`` — that system's clean lines contain this PO and part.
    4. ``PO_LINE_QUARANTINED`` — the SAP quarantine contains this PO and part.
    5. Otherwise the sellers of this part in this system:

       - one seller → ``PART_SINGLE_SUPPLIER``
       - the typed name matches exactly one seller → ``PART_AND_NAME``
       - otherwise ``UNRESOLVED``

    The name step uses :func:`canonical_name` and :func:`starts_with_words`
    in either direction. ``qms_inspections`` is the clean silver grain.
    ``sap_po_lines`` and ``oracle_po_lines`` are the clean lines.
    ``sap_po_lines_quarantine`` is the rejected SAP lines, including
    ``_dq_rule``. The part frames contribute ``matnr`` or ``item_id`` /
    ``item_number`` and ``mfr_part_number``. ``conformed_suppliers``
    contributes the stable supplier key and both source names.
    """
    inspections = _prepare_inspections(qms_inspections, sap_parts, oracle_parts)
    lines = _clean_po_lines(
        sap_po_lines,
        oracle_po_lines,
        sap_parts,
        oracle_parts,
        conformed_suppliers,
    )
    sellers = _sellers(lines, conformed_suppliers)
    name_rows = _name_candidate_rows(inspections, sellers)
    matched = (
        _with_priority(_po_line_links(inspections, lines), 1)
        .unionByName(
            _with_priority(
                _quarantine_links(
                    inspections,
                    sap_po_lines_quarantine,
                    sap_parts,
                ),
                2,
            )
        )
        .unionByName(_with_priority(_single_supplier_links(inspections, sellers), 3))
        .unionByName(_with_priority(_part_and_name_links(name_rows), 4))
    )
    winner = _strongest(matched)
    unresolved = _unresolved_links(_unmatched(inspections, winner), name_rows)
    return winner.unionByName(unresolved)
