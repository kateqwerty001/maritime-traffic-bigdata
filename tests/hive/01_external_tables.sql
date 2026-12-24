-- TC-HIVE-01: the external table reads the HDFS data lake and every dt partition is registered
SELECT 'enriched_positions' AS tbl, COUNT(*) AS n_rows, COUNT(DISTINCT dt) AS partitions, MIN(dt) AS first_dt, MAX(dt) AS last_dt
FROM maritime.enriched_positions;
