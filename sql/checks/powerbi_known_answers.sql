-- Known answers for the Power BI report (Phase 7, step 7.6).
-- Run in the Databricks SQL editor. Every card and table cell in the report
-- must show exactly these values. A mismatch means a DAX measure or a
-- relationship is wrong, not that the report is "close enough".

-- 1. KPIs
WITH kpis AS (
    SELECT 'PO lines' AS metric, CAST(COUNT(*) AS DOUBLE) AS expected
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Distinct po_line_key', COUNT(DISTINCT po_line_key)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Completed lines', COUNT(is_on_time)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'On-time lines', COUNT_IF(is_on_time)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'OTD % (completed lines)', ROUND(100 * COUNT_IF(is_on_time) / COUNT(is_on_time), 1)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Known lines', COUNT(is_on_time) + COUNT_IF(is_past_due)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'OTD % incl. past due (headline)',
        ROUND(100 * COUNT_IF(is_on_time) / (COUNT(is_on_time) + COUNT_IF(is_past_due)), 1)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Past due lines', COUNT_IF(is_past_due)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Past-due line value USD (paginated report total)',
        ROUND(SUM(CASE WHEN is_past_due THEN extended_amount_usd END), 0)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Ordered spend USD',
        ROUND(SUM(CASE WHEN line_status <> 'CANCELLED' THEN extended_amount_usd END), 2)
    FROM lakeview.gold.fact_po_line
    UNION ALL
    SELECT 'Receipts', COUNT(*)
    FROM lakeview.gold.fact_receipt
    UNION ALL
    SELECT 'Inspections', COUNT(*)
    FROM lakeview.gold.fact_inspection
    UNION ALL
    SELECT 'Reject rate %', ROUND(100 * SUM(qty_rejected) / SUM(qty_inspected), 2)
    FROM lakeview.gold.fact_inspection
    UNION ALL
    SELECT 'Rejected rows (DQ)', SUM(CASE WHEN severity = 'REJECT' THEN failed_rows END)
    FROM lakeview.gold.dq_rule_summary
    UNION ALL
    SELECT 'Warned rows (DQ)', SUM(CASE WHEN severity = 'WARN' THEN failed_rows END)
    FROM lakeview.gold.dq_rule_summary
    UNION ALL
    SELECT 'Load checks failed', COUNT_IF(status = 'FAILED')
    FROM lakeview.gold.dq_load_summary
)
SELECT metric, expected FROM kpis;

-- 2. Who is getting worse: OTD before vs on/after (as-of date - 180 days),
--    by the line's promised date. The report's "OTD % Prior/Recent",
--    "OTD Change (pts)", "OTD Decline z" and "Delivery Trend" must match.
--    A line counts when its outcome is known: completed (on time or late), or
--    still open but already past due, which counts as late (ADR-033).
--    A change needs at least 10 known lines in BOTH periods. z = change /
--    standard error of the difference of two proportions; |z| >= 3 is the
--    3-sigma rule from statistical process control.
WITH as_of AS (
    SELECT MAX(extract_date) AS as_of_date FROM lakeview.gold.dq_load_summary
),
lines AS (
    SELECT
        fact.supplier_key,
        CASE WHEN fact.is_on_time THEN 1 ELSE 0 END AS on_time,
        dates.`date` < DATE_SUB(as_of.as_of_date, 180) AS is_prior
    FROM lakeview.gold.fact_po_line AS fact
    INNER JOIN lakeview.gold.dim_date AS dates
        ON fact.promised_date_key = dates.date_key
    CROSS JOIN as_of
    WHERE fact.is_on_time IS NOT NULL OR fact.is_past_due
),
by_supplier AS (
    SELECT
        supplier_key,
        COUNT_IF(is_prior) AS lines_prior,
        COUNT_IF(NOT is_prior) AS lines_recent,
        AVG(CASE WHEN is_prior THEN on_time END) AS p_prior,
        AVG(CASE WHEN NOT is_prior THEN on_time END) AS p_recent
    FROM lines
    GROUP BY supplier_key
    HAVING COUNT_IF(is_prior) >= 10 AND COUNT_IF(NOT is_prior) >= 10
),
scored AS (
    SELECT
        *,
        SQRT(p_prior * (1 - p_prior) / lines_prior
             + p_recent * (1 - p_recent) / lines_recent) AS std_error
    FROM by_supplier
)
SELECT
    suppliers.supplier_display_name,
    scored.lines_prior,
    scored.lines_recent,
    ROUND(100 * scored.p_prior, 1) AS otd_prior,
    ROUND(100 * scored.p_recent, 1) AS otd_recent,
    ROUND(100 * (scored.p_recent - scored.p_prior), 1) AS change_pts,
    ROUND((scored.p_recent - scored.p_prior) / NULLIF(scored.std_error, 0), 1) AS z,
    CASE
        WHEN (scored.p_recent - scored.p_prior) / NULLIF(scored.std_error, 0) <= -3 THEN 'Declining'
        WHEN (scored.p_recent - scored.p_prior) / NULLIF(scored.std_error, 0) >= 3 THEN 'Improving'
        ELSE 'Stable'
    END AS delivery_trend
FROM scored
INNER JOIN lakeview.gold.dim_supplier AS suppliers
    ON scored.supplier_key = suppliers.supplier_key
ORDER BY (scored.p_recent - scored.p_prior) / NULLIF(scored.std_error, 0)  -- unrounded, so ties in the rounded z sort like the report
LIMIT 10;
