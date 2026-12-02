-- Grain: one receipt event (SAP net receipt or Oracle RECEIVE).
-- receipt_key is xxhash64(source_system, receipt reference).
-- po_line_key is xxhash64(source_system, po_number, line_ref), the same
-- formula as fact_po_line, and only when that line is in the fact.
-- A receipt on a quarantined line stays (ADR-018). Its po_line_key is
-- NULL, not a hash that points nowhere, and supplier, part, and plant
-- keys are -1.

WITH
-- SAP net receipts, plus Oracle RECEIVE transactions joined to lines for po_number.
receipt_events AS (
    SELECT
        'SAP' AS source_system,
        po_number,
        po_line AS line_ref,
        CONCAT_WS(
            '|',
            po_number,
            po_line,
            CAST(receipt_date AS STRING)
        ) AS receipt_ref,
        receipt_date,
        net_quantity AS received_qty
    FROM silver.sap_receipts
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        'ORACLE' AS source_system,
        po_lines.po_number,
        CAST(receipts.po_line_id AS STRING) AS line_ref,
        CAST(receipts.transaction_id AS STRING) AS receipt_ref,
        receipts.transaction_date AS receipt_date,
        receipts.quantity AS received_qty
    FROM silver.oracle_receiving_transactions AS receipts
    INNER JOIN silver.oracle_po_lines AS po_lines
        ON receipts.po_line_id = po_lines.po_line_id
        AND po_lines._extract_date = :extract_date
    WHERE receipts._extract_date = :extract_date
        AND receipts.transaction_type = 'RECEIVE'
),
-- Hash once so the fact join and the output use the same po_line_key.
keyed AS (
    SELECT
        XXHASH64(source_system, receipt_ref) AS receipt_key,
        XXHASH64(source_system, po_number, line_ref) AS po_line_key,
        receipt_date,
        received_qty,
        source_system
    FROM receipt_events
)
SELECT
    keyed.receipt_key,
    CASE
        WHEN lines.po_line_key IS NULL THEN CAST(NULL AS BIGINT)
        ELSE keyed.po_line_key
    END AS po_line_key,
    COALESCE(lines.supplier_key, CAST(-1 AS BIGINT)) AS supplier_key,
    COALESCE(lines.part_key, CAST(-1 AS BIGINT)) AS part_key,
    COALESCE(lines.plant_key, -1) AS plant_key,
    CAST(DATE_FORMAT(keyed.receipt_date, 'yyyyMMdd') AS INT) AS receipt_date_key,
    keyed.received_qty,
    keyed.source_system
FROM keyed
LEFT JOIN gold.fact_po_line AS lines
    ON keyed.po_line_key = lines.po_line_key
