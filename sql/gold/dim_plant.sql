-- Grain: one plant, plus the Unknown member (key -1).
-- Keys are the source plant codes themselves: SAP plant 1000 and
-- Oracle organization 204. They are not hashes of a natural key.

SELECT
    plant_key,
    plant_code,
    plant_name,
    source_erp
FROM (
    VALUES
        (1000, '1000', 'Niagara Falls, NY (East Plant)', 'SAP ECC'),
        (204, '204', 'Wichita, KS (West Plant)', 'Oracle EBS'),
        (-1, CAST(NULL AS STRING), 'Unknown plant', CAST(NULL AS STRING))
) AS plants (plant_key, plant_code, plant_name, source_erp)
