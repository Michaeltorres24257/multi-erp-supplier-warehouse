-- Grain: one real supplier, plus the Unknown member (key -1).
-- supplier_key is xxhash64(supplier_id), so adding a supplier does not
-- renumber keys that facts already point at (ADR-025).
-- supplier_display_name is the spelling a report shows. supplier_name
-- stays the source text (ADR-031).

WITH suppliers AS (
    SELECT
        XXHASH64(supplier_id) AS supplier_key,
        supplier_id,
        supplier_name,
        display_name AS supplier_display_name,
        country,
        city,
        sap_lifnr,
        oracle_vendor_id,
        match_method,
        FALSE AS is_unknown
    FROM silver.conformed_suppliers
    WHERE _extract_date = :extract_date
),
unknown_supplier AS (
    SELECT
        CAST(-1 AS BIGINT) AS supplier_key,
        'UNKNOWN' AS supplier_id,
        'Unknown supplier' AS supplier_name,
        'Unknown supplier' AS supplier_display_name,
        CAST(NULL AS STRING) AS country,
        CAST(NULL AS STRING) AS city,
        CAST(NULL AS STRING) AS sap_lifnr,
        CAST(NULL AS BIGINT) AS oracle_vendor_id,
        CAST(NULL AS STRING) AS match_method,
        TRUE AS is_unknown
)
SELECT
    supplier_key,
    supplier_id,
    supplier_name,
    supplier_display_name,
    country,
    city,
    sap_lifnr,
    oracle_vendor_id,
    match_method,
    is_unknown
FROM suppliers

UNION ALL

SELECT
    supplier_key,
    supplier_id,
    supplier_name,
    supplier_display_name,
    country,
    city,
    sap_lifnr,
    oracle_vendor_id,
    match_method,
    is_unknown
FROM unknown_supplier
