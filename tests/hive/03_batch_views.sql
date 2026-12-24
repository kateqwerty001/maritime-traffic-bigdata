-- TC-HIVE-03: every batch view agrees with a recomputation from positions_clean
SELECT chk, view_value, expected, CASE WHEN view_value = expected THEN 'PASS' ELSE 'FAIL' END AS result FROM (
  SELECT 'daily_risk_status: days that differ' AS chk, COUNT(*) AS view_value, CAST(0 AS BIGINT) AS expected FROM (
    SELECT d.day FROM (SELECT day, SUM(vessels) s FROM maritime.daily_risk_status GROUP BY day) d
    JOIN (SELECT to_date(time_utc) day, COUNT(DISTINCT MMSI) c FROM maritime.positions_clean WHERE risk_status IS NOT NULL GROUP BY to_date(time_utc)) p
      ON d.day = p.day WHERE d.s <> p.c) x
  UNION ALL
  SELECT 'hourly_traffic: hours that differ', COUNT(*), CAST(0 AS BIGINT) FROM (
    SELECT h.hour FROM maritime.hourly_traffic h
    JOIN (SELECT date_trunc('HOUR', time_utc) hr, COUNT(DISTINCT MMSI) c FROM maritime.positions_clean GROUP BY 1) p
      ON h.hour = p.hr WHERE h.vessels <> p.c) y
  UNION ALL
  SELECT 'traffic_density: reports in grid', (SELECT SUM(reports) FROM maritime.traffic_density), (SELECT COUNT(*) FROM maritime.positions_clean)
  UNION ALL
  SELECT 'behaviour_by_type: all = sum of months', (SELECT SUM(reports) FROM maritime.behaviour_by_type WHERE month = 'all'),
         (SELECT SUM(reports) FROM maritime.behaviour_by_type WHERE month <> 'all')
  UNION ALL
  SELECT 'station_weather_hourly: duplicate rows', COUNT(*) - COUNT(DISTINCT station_id, hour), CAST(0 AS BIGINT) FROM maritime.station_weather_hourly
) r;
