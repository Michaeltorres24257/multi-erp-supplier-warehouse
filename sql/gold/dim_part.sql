-- Grain: one manufacturer part number, plus the Unknown member (key -1).
-- part_key is xxhash64(part_id). A part with no commodity is filed under
-- UNKNOWN so a report can still group every row.

WITH parts AS (
    SELECT
        XXHASH64(part_id) AS part_key,
        part_id,
        description,
        COALESCE(commodity, 'UNKNOWN') AS commodity,
        canonical_uom,
        sap_matnr,
        oracle_item_number,
        in_sap,
        in_oracle
    FROM silver.conformed_parts
    WHERE _extract_date = :extract_date
),
unknown_part AS (
    SELECT
        CAST(-1 AS BIGINT) AS part_key,
        'UNKNOWN' AS part_id,
        'Unknown part' AS description,
        'UNKNOWN' AS commodity,
        CAST(NULL AS STRING) AS canonical_uom,
        CAST(NULL AS STRING) AS sap_matnr,
        CAST(NULL AS STRING) AS oracle_item_number,
        FALSE AS in_sap,
        FALSE AS in_oracle
)
SELECT
    part_key,
    part_id,
    description,
    commodity,
    canonical_uom,
    sap_matnr,
    oracle_item_number,
    in_sap,
    in_oracle
FROM parts

UNION ALL

SELECT
    part_key,
    part_id,
    description,
    commodity,
    canonical_uom,
    sap_matnr,
    oracle_item_number,
    in_sap,
    in_oracle
FROM unknown_part
