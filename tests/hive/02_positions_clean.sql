-- TC-HIVE-02: positions_clean keeps real vessels with a valid position, one row per vessel and time
SELECT (SELECT COUNT(*) FROM maritime.enriched_positions) AS raw_rows,
       (SELECT COUNT(*) FROM maritime.enriched_positions WHERE is_vessel AND has_position) AS valid_reports,
       COUNT(*) AS clean_rows,
       COUNT(DISTINCT MMSI, time_utc) AS distinct_keys,
       SUM(CASE WHEN Latitude IS NULL OR Longitude IS NULL THEN 1 ELSE 0 END) AS null_coords
FROM maritime.positions_clean;
