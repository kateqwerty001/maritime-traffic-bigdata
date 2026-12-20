-- Batch views for the History tab of the dashboard

-- Positions used by every view: real vessels (MMSI 2xx-7xx) with a valid position, one row per report.
CREATE OR REPLACE VIEW maritime.positions_clean AS
SELECT MMSI, time_utc, date_format(time_utc, 'yyyy-MM') AS month, vessel_category, risk_status, risk_level,
       risk_known, Sog, Cog, Latitude, Longitude
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY MMSI, time_utc ORDER BY dt) AS rn
    FROM maritime.enriched_positions
    WHERE is_vessel AND has_position
) t
WHERE rn = 1;


-- "Vessels by worst risk status, per day": every vessel counted once per day, under the worst status it had
-- that day (in_hazard > leaving_hazard > approaching_hazard > watch > clear > no_data), so a bar = vessels seen.
DROP TABLE IF EXISTS maritime.daily_risk_status;
CREATE TABLE maritime.daily_risk_status USING PARQUET AS
SELECT month, day, risk_status, COUNT(*) AS vessels
FROM (
    SELECT month, to_date(time_utc) AS day, MMSI,
           min_by(risk_status, CASE risk_status WHEN 'in_hazard' THEN 1 WHEN 'leaving_hazard' THEN 2
                                                WHEN 'approaching_hazard' THEN 3 WHEN 'watch' THEN 4
                                                WHEN 'clear' THEN 5 ELSE 6 END) AS risk_status
    FROM maritime.positions_clean
    WHERE risk_status IS NOT NULL
    GROUP BY month, to_date(time_utc), MMSI
) t
GROUP BY month, day, risk_status;


-- "Traffic by hour of day": distinct vessels in every clock hour. The chart averages them by hour_of_day.
DROP TABLE IF EXISTS maritime.hourly_traffic;
CREATE TABLE maritime.hourly_traffic USING PARQUET AS
SELECT month, hour, hour(hour) AS hour_of_day, COUNT(DISTINCT MMSI) AS vessels
FROM (SELECT MMSI, month, date_trunc('HOUR', time_utc) AS hour FROM maritime.positions_clean) t
GROUP BY month, hour;


-- "Median speed / average course change by vessel type", inside vs. outside hazard conditions.
-- Moving vessels (SOG > 0.5 kn) with known risk; hazard = risk level 2 or higher. Course change is the angle
-- between two consecutive reports of a vessel no more than 10 minutes apart, computed separately within each
-- month (monthly rows) and over the whole archive ('all' rows).
DROP TABLE IF EXISTS maritime.behaviour_by_type;
CREATE TABLE maritime.behaviour_by_type USING PARQUET AS
WITH turns AS (
    SELECT *,
           CASE WHEN time_utc <= LAG(time_utc) OVER (PARTITION BY MMSI, month ORDER BY time_utc) + INTERVAL 10 MINUTES
                THEN abs(pmod(Cog - LAG(Cog) OVER (PARTITION BY MMSI, month ORDER BY time_utc) + 180, 360) - 180)
           END AS turn_month,
           CASE WHEN time_utc <= LAG(time_utc) OVER (PARTITION BY MMSI ORDER BY time_utc) + INTERVAL 10 MINUTES
                THEN abs(pmod(Cog - LAG(Cog) OVER (PARTITION BY MMSI ORDER BY time_utc) + 180, 360) - 180)
           END AS turn_all
    FROM maritime.positions_clean
),
moving AS (
    SELECT *, CASE WHEN risk_level >= 2 THEN 'hazard' ELSE 'no hazard' END AS conditions
    FROM turns
    WHERE Sog > 0.5 AND risk_known
)
SELECT month, vessel_category, conditions,
       percentile(Sog, 0.5) AS speed, AVG(turn_month) AS course_change,
       COUNT(*) AS reports, COUNT(DISTINCT MMSI) AS vessels
FROM moving GROUP BY month, vessel_category, conditions
UNION ALL
SELECT 'all', vessel_category, conditions,
       percentile(Sog, 0.5), AVG(turn_all), COUNT(*), COUNT(DISTINCT MMSI)
FROM moving GROUP BY vessel_category, conditions;


-- "Traffic density": reports per ~1 km cell (0.01 degree). Counts add up, so 'all' = sum over months.
DROP TABLE IF EXISTS maritime.traffic_density;
CREATE TABLE maritime.traffic_density USING PARQUET AS
SELECT month, bround(Latitude, 2) AS lat, bround(Longitude, 2) AS lon, COUNT(*) AS reports
FROM maritime.positions_clean
GROUP BY month, bround(Latitude, 2), bround(Longitude, 2);


-- Station weather map: the first reading of every station in every hour (normally HH:00).
DROP TABLE IF EXISTS maritime.station_weather_hourly;
CREATE TABLE maritime.station_weather_hourly USING PARQUET AS
SELECT station_id, hour, date_format(hour, 'yyyy-MM') AS month,
       r.ts AS reading_time, r.latitude, r.longitude, r.wave_height, r.wave_period, r.wave_direction,
       r.ocean_current_velocity, r.ocean_current_direction, r.sea_surface_temperature, r.sea_level_height_msl
FROM (
    SELECT station_id, date_trunc('HOUR', timestamp) AS hour,
           min(struct(timestamp AS ts, latitude, longitude, wave_height, wave_period, wave_direction,
                      ocean_current_velocity, ocean_current_direction, sea_surface_temperature,
                      sea_level_height_msl)) AS r
    FROM maritime.station_weather
    WHERE station_id IS NOT NULL AND timestamp IS NOT NULL
    GROUP BY station_id, date_trunc('HOUR', timestamp)
) t;
