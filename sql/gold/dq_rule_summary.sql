-- Grain: one rule result for the latest check of that table, rule, and
-- extract date.
-- dq.rule_results appends a row every pipeline run. Summing it would
-- multiply failed_rows by the number of runs. ROW_NUMBER keeps the
-- newest checked_at in one pass. A correlated subquery is not used.

WITH ranked AS (
    SELECT
        table_name,
        rule_name,
        severity,
        failed_rows,
        extract_date,
        checked_at,
        ROW_NUMBER() OVER (
            PARTITION BY
                table_name,
                rule_name,
                extract_date
            ORDER BY checked_at DESC
        ) AS run_rank
    FROM dq.rule_results
)
SELECT
    table_name,
    rule_name,
    severity,
    failed_rows,
    extract_date,
    checked_at
FROM ranked
WHERE run_rank = 1
