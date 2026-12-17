CREATE DATABASE IF NOT EXISTS maritime;

-- one row per AIS position report, with weather, alerts and risk (enrich.py)
DROP TABLE IF EXISTS maritime.enriched_positions;
CREATE TABLE maritime.enriched_positions
USING PARQUET LOCATION 'hdfs://namenode:9000/datalake/enriched/ais_positions';

-- one reading per station per minute (curate.py)
DROP TABLE IF EXISTS maritime.station_weather;
CREATE TABLE maritime.station_weather
USING PARQUET LOCATION 'hdfs://namenode:9000/datalake/curated/weather';

-- Meteoalarm warnings, every lifecycle event (curate.py)
DROP TABLE IF EXISTS maritime.alert_events;
CREATE TABLE maritime.alert_events
USING PARQUET LOCATION 'hdfs://namenode:9000/datalake/curated/meteoalarm_events';

-- AIS static messages: name, type, size, destination (curate.py)
DROP TABLE IF EXISTS maritime.vessel_static;
CREATE TABLE maritime.vessel_static
USING PARQUET LOCATION 'hdfs://namenode:9000/datalake/curated/static';

-- register the dt partitions (without this the tables return 0 rows)
MSCK REPAIR TABLE maritime.enriched_positions;
MSCK REPAIR TABLE maritime.station_weather;
MSCK REPAIR TABLE maritime.alert_events;
MSCK REPAIR TABLE maritime.vessel_static;
