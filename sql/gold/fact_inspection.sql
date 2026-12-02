-- Grain: one QMS inspection.
-- xxhash64(NULL) returns 42, so a missing supplier or part is
-- CASE WHEN id IS NULL THEN -1 ELSE XXHASH64(id) END.
-- po_line_key uses the fact_po_line formula only for a clean PO line
-- (link_method PO_LINE). A quarantined or unmatched inspection keeps NULL.

SELECT
    XXHASH64(inspections.inspection_id) AS inspection_key,
    inspections.inspection_id,
    CASE
        WHEN links.supplier_id IS NULL THEN CAST(-1 AS BIGINT)
        ELSE XXHASH64(links.supplier_id)
    END AS supplier_key,
    CASE
        WHEN links.part_id IS NULL THEN CAST(-1 AS BIGINT)
        ELSE XXHASH64(links.part_id)
    END AS part_key,
    CASE inspections.plant_code
        WHEN '1000' THEN 1000
        WHEN '204' THEN 204
        ELSE -1
    END AS plant_key,
    CASE
        WHEN links.link_method = 'PO_LINE'
        THEN XXHASH64(links.source_system, links.po_number, links.po_line_key)
    END AS po_line_key,
    CAST(DATE_FORMAT(inspections.inspection_date, 'yyyyMMdd') AS INT) AS inspection_date_key,
    inspections.qty_inspected,
    inspections.qty_rejected,
    inspections.result,
    inspections.defect_code,
    links.link_method
FROM silver.qms_inspections AS inspections
INNER JOIN silver.inspection_links AS links
    ON inspections.inspection_id = links.inspection_id
    AND links._extract_date = :extract_date
WHERE inspections._extract_date = :extract_date
