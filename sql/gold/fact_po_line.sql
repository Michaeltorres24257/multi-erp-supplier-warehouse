-- Grain: one PO line (SAP or Oracle), an accumulating snapshot.
-- Fully received means cumulative quantity >= ordered_qty - 0.01 (ADR-026).
-- xxhash64(NULL) returns 42, not NULL, so a missing supplier or part is
-- CASE WHEN id IS NULL THEN -1 ELSE XXHASH64(id) END.

WITH
-- SAP lines (line_ref = po_line) and Oracle lines (line_ref = po_line_id) for this extract.
lines AS (
    SELECT
        'SAP' AS source_system,
        po_number,
        po_line AS line_ref,
        lifnr AS sap_lifnr,
        CAST(NULL AS BIGINT) AS oracle_vendor_id,
        matnr AS sap_matnr,
        CAST(NULL AS BIGINT) AS oracle_item_id,
        po_date,
        promised_date,
        ordered_qty,
        canonical_uom,
        currency,
        unit_price_usd,
        is_cancelled,
        _dq_warnings
    FROM silver.sap_po_lines
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        'ORACLE' AS source_system,
        po_number,
        CAST(po_line_id AS STRING) AS line_ref,
        CAST(NULL AS STRING) AS sap_lifnr,
        vendor_id AS oracle_vendor_id,
        CAST(NULL AS STRING) AS sap_matnr,
        item_id AS oracle_item_id,
        po_date,
        promised_date,
        ordered_qty,
        canonical_uom,
        currency,
        unit_price_usd,
        is_cancelled,
        _dq_warnings
    FROM silver.oracle_po_lines
    WHERE _extract_date = :extract_date
),
-- SAP net receipts, plus Oracle RECEIVE transactions joined to lines for po_number.
receipts AS (
    SELECT
        'SAP' AS source_system,
        po_number,
        po_line AS line_ref,
        receipt_date,
        net_quantity AS received_qty
    FROM silver.sap_receipts
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        'ORACLE' AS source_system,
        po_lines.po_number,
        CAST(receipts.po_line_id AS STRING) AS line_ref,
        receipts.transaction_date AS receipt_date,
        receipts.quantity AS received_qty
    FROM silver.oracle_receiving_transactions AS receipts
    INNER JOIN silver.oracle_po_lines AS po_lines
        ON receipts.po_line_id = po_lines.po_line_id
        AND po_lines._extract_date = :extract_date
    WHERE receipts._extract_date = :extract_date
        AND receipts.transaction_type = 'RECEIVE'
),
-- Cumulative received quantity per line, in receipt-date order.
running AS (
    SELECT
        source_system,
        po_number,
        line_ref,
        receipt_date,
        received_qty,
        SUM(received_qty) OVER (
            PARTITION BY
                source_system,
                po_number,
                line_ref
            ORDER BY
                receipt_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_qty
    FROM receipts
),
-- Total received quantity, and the earliest date the running total reaches ordered_qty - 0.01.
completion AS (
    SELECT
        lines.source_system,
        lines.po_number,
        lines.line_ref,
        COALESCE(SUM(running.received_qty), 0) AS received_qty,
        MIN(
            CASE
                WHEN running.cumulative_qty >= lines.ordered_qty - 0.01
                THEN running.receipt_date
            END
        ) AS final_receipt_date
    FROM lines
    LEFT JOIN running
        ON lines.source_system = running.source_system
        AND lines.po_number = running.po_number
        AND lines.line_ref = running.line_ref
    GROUP BY
        lines.source_system,
        lines.po_number,
        lines.line_ref,
        lines.ordered_qty
),
-- Conformed suppliers for this extract. The fact hashes supplier_id, not the ERP id.
suppliers AS (
    SELECT
        supplier_id,
        sap_lifnr,
        oracle_vendor_id
    FROM silver.conformed_suppliers
    WHERE _extract_date = :extract_date
),
-- Conformed parts for this extract. The fact hashes part_id, not the ERP id.
parts AS (
    SELECT
        part_id,
        sap_matnr,
        oracle_item_id
    FROM silver.conformed_parts
    WHERE _extract_date = :extract_date
)
SELECT
    XXHASH64(lines.source_system, lines.po_number, lines.line_ref) AS po_line_key,
    lines.source_system,
    lines.po_number,
    lines.line_ref,
    CASE
        WHEN suppliers.supplier_id IS NULL THEN CAST(-1 AS BIGINT)
        ELSE XXHASH64(suppliers.supplier_id)
    END AS supplier_key,
    CASE
        WHEN parts.part_id IS NULL THEN CAST(-1 AS BIGINT)
        ELSE XXHASH64(parts.part_id)
    END AS part_key,
    CASE lines.source_system
        WHEN 'SAP' THEN 1000
        WHEN 'ORACLE' THEN 204
        ELSE -1
    END AS plant_key,
    CAST(DATE_FORMAT(lines.po_date, 'yyyyMMdd') AS INT) AS po_date_key,
    CAST(DATE_FORMAT(lines.promised_date, 'yyyyMMdd') AS INT) AS promised_date_key,
    CAST(DATE_FORMAT(completion.final_receipt_date, 'yyyyMMdd') AS INT) AS final_receipt_date_key,
    lines.ordered_qty,
    completion.received_qty,
    lines.canonical_uom,
    lines.currency,
    lines.unit_price_usd,
    lines.ordered_qty * lines.unit_price_usd AS extended_amount_usd,
    CASE
        WHEN lines.is_cancelled THEN 'CANCELLED'
        WHEN completion.final_receipt_date IS NOT NULL THEN 'CLOSED'
        ELSE 'OPEN'
    END AS line_status,
    CASE
        WHEN
            NOT lines.is_cancelled
            AND completion.final_receipt_date IS NOT NULL
            AND lines.promised_date IS NOT NULL
        THEN completion.final_receipt_date <= lines.promised_date
    END AS is_on_time,
    DATEDIFF(completion.final_receipt_date, lines.promised_date) AS days_late,
    COALESCE(
        NOT lines.is_cancelled
            AND completion.final_receipt_date IS NULL
            AND lines.promised_date < CAST(:as_of_date AS DATE),
        FALSE
    ) AS is_past_due,
    SIZE(lines._dq_warnings) > 0 AS has_dq_warning
FROM lines
INNER JOIN completion
    ON lines.source_system = completion.source_system
    AND lines.po_number = completion.po_number
    AND lines.line_ref = completion.line_ref
LEFT JOIN suppliers
    ON (
        lines.source_system = 'SAP'
        AND lines.sap_lifnr = suppliers.sap_lifnr
    )
    OR (
        lines.source_system = 'ORACLE'
        AND lines.oracle_vendor_id = suppliers.oracle_vendor_id
    )
LEFT JOIN parts
    ON (
        lines.source_system = 'SAP'
        AND lines.sap_matnr = parts.sap_matnr
    )
    OR (
        lines.source_system = 'ORACLE'
        AND lines.oracle_item_id = parts.oracle_item_id
    )
