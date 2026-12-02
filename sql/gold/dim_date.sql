-- Grain: one calendar day, from January 1 of the earliest year through
-- December 31 of the latest year in any silver business date.
-- Spark dayofweek() is 1 = Sunday. weekday() is 0 = Monday, so
-- day_of_week is weekday(date) + 1 and a weekend is weekday(date) >= 5.

WITH business_dates AS (
    SELECT
        po_date AS event_date
    FROM silver.sap_po_lines
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        promised_date AS event_date
    FROM silver.sap_po_lines
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        receipt_date AS event_date
    FROM silver.sap_receipts
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        po_date AS event_date
    FROM silver.oracle_po_lines
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        promised_date AS event_date
    FROM silver.oracle_po_lines
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        transaction_date AS event_date
    FROM silver.oracle_receiving_transactions
    WHERE _extract_date = :extract_date

    UNION ALL

    SELECT
        inspection_date AS event_date
    FROM silver.qms_inspections
    WHERE _extract_date = :extract_date
),
span AS (
    SELECT
        MAKE_DATE(MIN(YEAR(event_date)), 1, 1) AS start_date,
        MAKE_DATE(MAX(YEAR(event_date)), 12, 31) AS end_date
    FROM business_dates
),
days AS (
    SELECT
        EXPLODE(SEQUENCE(start_date, end_date, INTERVAL 1 DAY)) AS calendar_day
    FROM span
)
SELECT
    CAST(DATE_FORMAT(calendar_day, 'yyyyMMdd') AS INT) AS date_key,
    calendar_day AS `date`,
    YEAR(calendar_day) AS year,
    QUARTER(calendar_day) AS quarter,
    MONTH(calendar_day) AS month,
    DATE_FORMAT(calendar_day, 'MMMM') AS month_name,
    DATE_FORMAT(calendar_day, 'yyyy-MM') AS year_month,
    WEEKOFYEAR(calendar_day) AS week_of_year,
    WEEKDAY(calendar_day) + 1 AS day_of_week,
    WEEKDAY(calendar_day) >= 5 AS is_weekend
FROM days
