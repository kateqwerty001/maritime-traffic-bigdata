import math
from pyspark.sql import Window as W, functions as F

from common.config import BUCKET_S, GAP_S, ML_LOOKBACK_MIN, MOVING_KN
from common.geo import hav_km


def circular_diff(a, b):
    return F.abs(F.pmod(a - b + 180.0, F.lit(360.0)) - 180.0)


def prepare_buckets(df):
    df = (df.filter(F.col('is_vessel') & F.col('has_position'))
          .filter(F.col('MMSI').isNotNull() & F.col('time_utc').isNotNull())
          .filter(F.col('Latitude').between(-90, 90) & F.col('Longitude').between(-180, 180))
          .dropDuplicates(['MMSI', 'time_utc']))

    df = (df.withColumn('Sog', F.when(F.col('Sog').between(0.0, 102.2), F.col('Sog')))
          .withColumn('Cog', F.when((F.col('Cog') >= 0) & (F.col('Cog') < 360), F.col('Cog')))
          .withColumn('TrueHeading', F.when((F.col('TrueHeading') >= 0) & (F.col('TrueHeading') < 360), F.col('TrueHeading'))))

    w = W.partitionBy('MMSI').orderBy('time_utc')
    cumulative = w.rowsBetween(W.unboundedPreceding, W.currentRow)
    df = (df.withColumn('_prev_time', F.lag('time_utc').over(w))
          .withColumn('_prev_lat', F.lag('Latitude').over(w))
          .withColumn('_prev_lon', F.lag('Longitude').over(w))
          .withColumn('report_gap_s', F.col('time_utc').cast('long') - F.col('_prev_time').cast('long'))
          .withColumn('_track_break', F.when(F.col('_prev_time').isNull() | (F.col('report_gap_s') > GAP_S), 1).otherwise(0))
          .withColumn('track_id', F.sum('_track_break').over(cumulative)))
    distance = hav_km(F.col('_prev_lat'), F.col('_prev_lon'), F.col('Latitude'), F.col('Longitude'))
    df = (df.withColumn('gps_implied_speed_kn', F.when((F.col('report_gap_s') > 0) & (F.col('report_gap_s') <= GAP_S), distance * 3600.0 / (F.col('report_gap_s') * 1.852)))
          .withColumn('gps_jump_flag', F.coalesce(F.col('gps_implied_speed_kn') > 60.0, F.lit(False)))
          .drop('_prev_time', '_prev_lat', '_prev_lon', '_track_break'))

    df = (df.filter(F.col('Sog').isNotNull())
          .withColumn('bucket_ts', (F.floor(F.col('time_utc').cast('long') / BUCKET_S) * BUCKET_S).cast('long')))
    bucket = W.partitionBy('MMSI', 'bucket_ts')
    last = bucket.orderBy(F.col('time_utc').desc())
    return (df.withColumn('reports_in_bucket', F.count(F.lit(1)).over(bucket))
            .withColumn('_rn', F.row_number().over(last)).filter(F.col('_rn') == 1).drop('_rn')
            .withColumn('prediction_time', F.timestamp_seconds(F.col('bucket_ts') + BUCKET_S)))


def add_history_features(df):
    w = W.partitionBy('MMSI', 'track_id').orderBy('bucket_ts')
    for minutes in (5, 10, 15):
        seconds = minutes * 60
        exact = w.rangeBetween(-seconds, -seconds)
        sog, cog = f'sog_lag_{minutes}m', f'cog_lag_{minutes}m'
        df = (df.withColumn(sog, F.max('Sog').over(exact))
              .withColumn(cog, F.max(F.when(F.col('Sog') > MOVING_KN, F.col('Cog'))).over(exact))
              .withColumn(f'delta_sog_{minutes}m', F.col('Sog') - F.col(sog))
              .withColumn(f'delta_cog_{minutes}m', F.when(F.col('Sog') > MOVING_KN, circular_diff(F.col('Cog'), F.col(cog)))))

    history = w.rangeBetween(-ML_LOOKBACK_MIN * 60, 0)
    return (df.withColumn('sog_mean_15m', F.avg('Sog').over(history))
            .withColumn('sog_std_15m', F.stddev_pop('Sog').over(history))
            .withColumn('sog_min_15m', F.min('Sog').over(history))
            .withColumn('sog_max_15m', F.max('Sog').over(history))
            .withColumn('history_bucket_count', F.count(F.lit(1)).over(history))
            .withColumn('sog_range_15m', F.col('sog_max_15m') - F.col('sog_min_15m'))
            .withColumn('has_history_15m', F.col('sog_lag_15m').isNotNull()))


def add_point_features(df):
    for source, prefix in [('Cog', 'cog'), ('TrueHeading', 'heading'),
                           ('wave_direction', 'wave_direction'),
                           ('ocean_current_direction', 'current_direction')]:
        angle = F.when((F.col(source) >= 0) & (F.col(source) < 360), F.radians(F.col(source)))
        df = (df.withColumn(f'{prefix}_sin', F.sin(angle))
              .withColumn(f'{prefix}_cos', F.cos(angle)))
    hour = F.hour('prediction_time') + F.minute('prediction_time') / 60.0
    return (df.withColumn('heading_cog_diff', circular_diff(F.col('TrueHeading'), F.col('Cog')))
            .withColumn('wave_steepness', F.when((F.col('wave_period') > 0) & (F.col('wave_height') >= 0), F.col('wave_height') / (1.56 * F.pow('wave_period', 2))))
            .withColumn('length_width_ratio', F.when((F.col('Length') > 0) & (F.col('Width') > 0), F.col('Length') / F.col('Width')))
            .withColumn('hour_sin', F.sin(hour * (2 * math.pi / 24)))
            .withColumn('hour_cos', F.cos(hour * (2 * math.pi / 24)))
            .withColumn('day_of_week', F.dayofweek('prediction_time')))
