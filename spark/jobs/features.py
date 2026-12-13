from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from common.config import (HDFS, ENR, FEAT, BUCKET_S, MOVING_KN,
                           ML_HORIZON_MIN, ML_LOOKBACK_MIN, SHUFFLE_PARTITIONS,
                           SOG_CHANGE_THRESHOLD_KN, COG_CHANGE_THRESHOLD_DEG)
from common.features import (prepare_buckets, add_history_features,
                             add_point_features, circular_diff)


def add_labels(features, grid):
    horizon_s = ML_HORIZON_MIN * 60
    future = grid.select(
        'MMSI', 'track_id',
        (F.col('bucket_ts') - horizon_s).alias('bucket_ts'),
        F.col('time_utc').alias('future_time_utc'),
        F.col('prediction_time').alias('target_prediction_time'),
        F.col('Sog').alias('future_sog'), F.col('Cog').alias('future_cog'),
        F.col('gps_jump_flag').alias('future_gps_jump_flag'),
    )
    df = features.join(future, ['MMSI', 'track_id', 'bucket_ts'], 'left')
    df = (df.withColumn('has_future_report', F.col('future_time_utc').isNotNull())
          .withColumn('actual_horizon_s', F.col('future_time_utc').cast('long') - F.col('time_utc').cast('long'))
          .withColumn('target_delta_sog', F.col('future_sog') - F.col('Sog'))
          .withColumn('target_delta_cog', F.when((F.col('Sog') > MOVING_KN) & (F.col('future_sog') > MOVING_KN), circular_diff(F.col('future_cog'), F.col('Cog'))))
          .withColumn('label_speed_change', (F.abs(F.col('target_delta_sog')) >= SOG_CHANGE_THRESHOLD_KN).cast('int'))
          .withColumn('label_course_change', (F.col('target_delta_cog') >= COG_CHANGE_THRESHOLD_DEG).cast('int')))
    speed, course = F.col('label_speed_change'), F.col('label_course_change')
    return (df.withColumn('label_manoeuvre', F.when((speed == 1) | (course == 1), 1)
                          .when((speed == 0) & (course == 0), 0))
            .withColumn('label_manoeuvre_type', speed + 2 * course))


def main():
    if ML_HORIZON_MIN <= 0 or ML_HORIZON_MIN * 60 % BUCKET_S:
        raise ValueError('ML_HORIZON_MIN must be a positive multiple of BUCKET_S')
    if BUCKET_S != 300 or ML_LOOKBACK_MIN != 15:
        raise ValueError('V1 expects BUCKET_S=300 and ML_LOOKBACK_MIN=15; update feature definitions to change them')
    spark = (SparkSession.builder.appName('features')
             .config('spark.hadoop.fs.defaultFS', HDFS)
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.shuffle.partitions', str(SHUFFLE_PARTITIONS))
             .config('spark.sql.sources.partitionOverwriteMode', 'static')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    grid = None
    path = f'{FEAT}/vessel_manoeuvres'
    try:
        source = spark.read.parquet(f'{ENR}/ais_positions')
        grid = prepare_buckets(source).persist(StorageLevel.MEMORY_AND_DISK)
        print(f'[grid] valid-SOG buckets: {grid.count():,}', flush=True)
        features = add_point_features(add_history_features(grid))
        moving = features.filter(F.col('Sog') > MOVING_KN)
        out = add_labels(moving, grid).withColumn('dt', F.to_date('prediction_time'))
        (out.repartition('dt').write.mode('overwrite').partitionBy('dt')
         .option('compression', 'snappy').parquet(path))
        saved = spark.read.parquet(path)
        saved.agg(
            F.count('*').alias('moving_buckets'),
            F.sum(F.col('has_future_report').cast('long')).alias('paired_buckets'),
            F.count('label_manoeuvre').alias('known_binary_labels'),
            F.count('label_speed_change').alias('known_speed_labels'),
            F.count('label_course_change').alias('known_course_labels'),
            F.count('label_manoeuvre_type').alias('known_multiclass_labels'),
            F.sum(F.col('gps_jump_flag').cast('long')).alias('gps_jump_anchors'),
        ).show(truncate=False)
        for name in ['label_manoeuvre', 'label_manoeuvre_type', 'label_speed_change', 'label_course_change']:
            print(f'[labels] {name}', flush=True)
            saved.groupBy(name).count().orderBy(name).show()
        print(f'[done] {path}', flush=True)
    finally:
        if grid is not None:
            grid.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
