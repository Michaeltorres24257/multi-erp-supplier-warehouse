-- Dataset for the paginated report "Past-Due PO Lines by Supplier" (Phase 7, step 7.8).
-- One row per PO line that is still open after its promised date, as of the latest extract.
-- The report groups by supplier, filters by plant (report parameter) and totals per supplier.
-- Known answers: 175 rows; the supplier subtotals match "Past-due lines" on the Scorecard.
WITH as_of AS (
    SELECT MAX(extract_date) AS as_of_date FROM lakeview.gold.dq_load_summary
)
SELECT
    suppliers.supplier_display_name AS supplier,
    plants.plant_name AS plant,
    lines.po_number,
    lines.line_ref,
    parts.description AS part,
    dates.`date` AS due_date,
    DATEDIFF(as_of.as_of_date, dates.`date`) AS days_overdue,
    lines.ordered_qty,
    lines.received_qty,
    lines.ordered_qty - lines.received_qty AS open_qty,
    lines.extended_amount_usd,
    as_of.as_of_date
FROM lakeview.gold.fact_po_line AS lines
INNER JOIN lakeview.gold.dim_supplier AS suppliers ON lines.supplier_key = suppliers.supplier_key
INNER JOIN lakeview.gold.dim_part AS parts ON lines.part_key = parts.part_key
INNER JOIN lakeview.gold.dim_plant AS plants ON lines.plant_key = plants.plant_key
INNER JOIN lakeview.gold.dim_date AS dates ON lines.promised_date_key = dates.date_key
CROSS JOIN as_of
WHERE lines.is_past_due
ORDER BY supplier, due_date
