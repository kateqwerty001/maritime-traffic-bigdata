from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, LongType, BooleanType
)

# 1. ais_vessel_positions
AIS_POSITION_SCHEMA = StructType([
    StructField("MessageType", StringType(), True),
    StructField("MMSI", StringType(), True),
    StructField("ShipName", StringType(), True),
    StructField("time_utc", StringType(), True),
    StructField("MessageID", IntegerType(), True),
    StructField("RepeatIndicator", IntegerType(), True),
    StructField("NavigationalStatus", IntegerType(), True),
    StructField("RateOfTurn", DoubleType(), True),
    StructField("Sog", DoubleType(), True),
    StructField("PositionAccuracy", BooleanType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Cog", DoubleType(), True),
    StructField("TrueHeading", IntegerType(), True),
    StructField("Timestamp", IntegerType(), True),
    StructField("SpecialManoeuvreIndicator", IntegerType(), True),
])

# 2. ais_vessel_static
AIS_STATIC_SCHEMA = StructType([
    StructField("MessageType", StringType(), True),
    StructField("MMSI", StringType(), True),
    StructField("ShipName", StringType(), True),
    StructField("ImoNumber", LongType(), True),
    StructField("CallSign", StringType(), True),
    StructField("Type", IntegerType(), True),
    StructField("Destination", StringType(), True),
    StructField("MaximumStaticDraught", DoubleType(), True),
    StructField("DimensionA", IntegerType(), True),
    StructField("DimensionB", IntegerType(), True),
    StructField("DimensionC", IntegerType(), True),
    StructField("DimensionD", IntegerType(), True),
    StructField("EtaDay", IntegerType(), True),
    StructField("EtaMonth", IntegerType(), True),
    StructField("EtaHour", IntegerType(), True),
    StructField("EtaMinute", IntegerType(), True),
])

# 3. marine_weather
MARINE_WEATHER_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("wave_height", DoubleType(), True),
    StructField("wave_direction", DoubleType(), True),
    StructField("wave_period", DoubleType(), True),
    StructField("ocean_current_velocity", DoubleType(), True),
    StructField("ocean_current_direction", DoubleType(), True),
    StructField("sea_surface_temperature", DoubleType(), True),
    StructField("sea_level_height_msl", DoubleType(), True),
])

# 4. meteoalarm_hazards
METEOALARM_SCHEMA = StructType([
    StructField("alert_id", StringType(), True),
    StructField("cap_severity", StringType(), True),
    StructField("cap_area_desc", StringType(), True),
    StructField("alert_updated", StringType(), True),
    StructField("cap_msg_type", StringType(), True),
    StructField("cap_event", StringType(), True),
    StructField("cap_onset", StringType(), True),
    StructField("cap_status", StringType(), True),
    StructField("cap_geocode", StringType(), True),
    StructField("cap_link", StringType(), True),
    StructField("cap_expires", StringType(), True),
    StructField("cap_polygon", StringType(), True),
])