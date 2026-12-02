-- Grain: one load audit for the latest check of that table and extract
-- date.
-- dq.load_audit appends a row every pipeline run. The report reads this
-- model so a second run does not double the file, expected, and loaded
-- counts. ROW_NUMBER keeps the newest checked_at. A correlated subquery
-- is not used.

WITH ranked AS (
    SELECT
        table_name,
        extract_date,
        file_rows,
        expected_rows,
        loaded_rows,
        status,
        checked_at,
        ROW_NUMBER() OVER (
            PARTITION BY
                table_name,
                extract_date
            ORDER BY checked_at DESC
        ) AS run_rank
    FROM dq.load_audit
)
SELECT
    table_name,
    extract_date,
    file_rows,
    expected_rows,
    loaded_rows,
    status,
    checked_at
FROM ranked
WHERE run_rank = 1
