-- Supplier on-time trend. Same definition as query 2 of
-- sql/checks/powerbi_known_answers.sql.
-- A line counts when its outcome is known: completed, or still open and
-- already past due, which counts as late (ADR-033). The two periods
-- split at the as-of date minus 180 days, by promised date. A supplier
-- needs at least 10 known lines in both periods.
-- z is the change divided by the standard error of two proportions.
-- Delivery trend uses that unrounded z: Declining at or below -3,
-- Improving at or above 3, otherwise Stable. The z column is the same
-- statistic rounded to one decimal, which is what the report shows.

WITH lines AS (
    SELECT
        fact.supplier_key,
        CASE
            WHEN fact.is_on_time THEN 1
            ELSE 0
        END AS on_time,
        dates.`date` < DATE_SUB(CAST(:as_of_date AS DATE), 180) AS is_prior
    FROM gold.fact_po_line AS fact
    INNER JOIN gold.dim_date AS dates
        ON fact.promised_date_key = dates.date_key
    WHERE
        fact.is_on_time IS NOT NULL
        OR fact.is_past_due
),
by_supplier AS (
    SELECT
        supplier_key,
        COUNT_IF(is_prior) AS lines_prior,
        COUNT_IF(NOT is_prior) AS lines_recent,
        AVG(CASE WHEN is_prior THEN on_time END) AS p_prior,
        AVG(CASE WHEN NOT is_prior THEN on_time END) AS p_recent
    FROM lines
    GROUP BY
        supplier_key
    HAVING
        COUNT_IF(is_prior) >= 10
        AND COUNT_IF(NOT is_prior) >= 10
),
scored AS (
    SELECT
        supplier_key,
        lines_prior,
        lines_recent,
        p_prior,
        p_recent,
        (p_recent - p_prior)
            / NULLIF(
                SQRT(
                    p_prior * (1 - p_prior) / lines_prior
                    + p_recent * (1 - p_recent) / lines_recent
                ),
                0
            ) AS z_unrounded
    FROM by_supplier
)
SELECT
    scored.supplier_key,
    suppliers.supplier_display_name,
    suppliers.sap_lifnr,
    suppliers.oracle_vendor_id,
    scored.lines_prior,
    scored.lines_recent,
    ROUND(100 * scored.p_prior, 1) AS otd_prior,
    ROUND(100 * scored.p_recent, 1) AS otd_recent,
    ROUND(100 * (scored.p_recent - scored.p_prior), 1) AS change_pts,
    ROUND(scored.z_unrounded, 1) AS z,
    CASE
        WHEN scored.z_unrounded <= -3 THEN 'Declining'
        WHEN scored.z_unrounded >= 3 THEN 'Improving'
        ELSE 'Stable'
    END AS delivery_trend
FROM scored
INNER JOIN gold.dim_supplier AS suppliers
    ON scored.supplier_key = suppliers.supplier_key
ORDER BY
    scored.z_unrounded
