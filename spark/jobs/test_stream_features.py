"""Offline cross-batch parity / restart test; does not touch production data.

Run via spark-submit in the Spark container. Optional --source tests an
additional real one-hour historical AIS sample without starting Kafka.
"""
import argparse
import math
import tempfile
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T

from common.config import BUCKET_S, HDFS, MOVING_KN, ML_HORIZON_MIN
from common.features import prepare_buckets, add_history_features, add_point_features
from common.ml import FULL_COLS, FULL_SPEC
from streaming.ml_features import RollingFeatureStore, SOURCE_COLS, source_rows

BASE = 1764547200
assert BASE % BUCKET_S == 0
COMPARE = ["time_utc", "bucket_ts", "gps_jump_flag", "gps_implied_speed_kn",
           "forecast_time"] + FULL_COLS


def synthetic(spark):
    booleans = set(FULL_SPEC[1]) | {"is_vessel", "has_position"}
    integers = {"NavigationalStatus", "TrueHeading", "Length", "Width",
                "n_active_alerts", "n_upcoming_alerts", "max_active_severity",
                "risk_wave", "risk_current", "risk_alert", "risk_level",
                "risk_level_ahead", "h30_risk_level", "h60_risk_level", "risk_trend"}
    strings = {"MMSI", "vessel_category"}
    schema = T.StructType([
        T.StructField(c, T.TimestampType() if c == "time_utc" else
                      T.BooleanType() if c in booleans else
                      T.IntegerType() if c in integers else
                      T.StringType() if c in strings else T.DoubleType(), True)
        for c in SOURCE_COLS])

    def row(mmsi, sec, speed, course, weather=True):
        values = {c: (True if c in booleans else
                      1 if c in integers else
                      1.0 if c not in strings and c != "time_utc" else None)
                  for c in SOURCE_COLS}
        values.update(MMSI=mmsi, time_utc=datetime.fromtimestamp(BASE + sec, timezone.utc),
                      Sog=speed, Cog=course, TrueHeading=1, Latitude=50.0,
                      Longitude=0.1, Length=100, Width=20, vessel_category="cargo",
                      has_weather=weather, wave_height=1.5 if weather else None,
                      wave_period=7.0 if weather else None, wave_direction=45.0 if weather else None,
                      ocean_current_direction=90.0, NavigationalStatus=0,
                      n_active_alerts=0, n_upcoming_alerts=0, dist_to_active_alert_km=None)
        return tuple(values[c] for c in SOURCE_COLS)

    rows = []
    for i in range(5):
        # two reports per bucket: verify that the last valid-SOG report is used
        rows += [row("211000001", i * 300 + 15, 11.0 + i, 359.0 if i == 0 else 1.0),
                 row("211000001", i * 300 + 250, 12.0 + i, 359.0 if i == 0 else 1.0),
                 row("211000002", i * 300 + 200, 0.0 if i == 1 else 65.0 if i == 4 else 10.0, 100.0,
                     weather=(i != 2))]
    # Invalid SOG still matters as a preceding position.
    rows += [row("211000001", 300 + 180, 102.3, 10.0),
             row("211000001", 5250, 13.0, 20.0),  # a >1h gap
             row("211000002", 5260, 11.0, 100.0)]
    full = spark.createDataFrame(rows, schema)
    t = F.col("time_utc").cast("long")
    batches = [
        (full.filter(t < BASE + 200), BASE),
        (full.filter((t >= BASE + 200) & (t < BASE + 900)), BASE + 600),
        (full.filter((t >= BASE + 900) & (t < BASE + 1500))
             # exact repeat of an OPEN bucket plus a deliberately late repeat
             .unionByName(full.filter(t == BASE + 615))
             .unionByName(full.filter(t == BASE + 15)), BASE + 1200),
        (full.limit(0), BASE + 4500),  # advance without new positions; trim history
        (full.filter(t >= BASE + 1500), BASE + 6000),
    ]
    return full, batches


def check_parity(spark, full, batches, root, name, test_replay=False):
    """Compare every FULL input column against the independently run batch FE."""
    actual = {}
    last_id = None
    for i, (microbatch, close) in enumerate(batches):
        # A new store object each time simulates driver restart; no RAM state.
        store = RollingFeatureStore(spark, root)
        out, meta = store.process(microbatch, i, close)
        assert meta["feature_rows"] == out.count()
        assert "label_manoeuvre" not in out.columns
        assert set(FULL_COLS) <= set(out.columns)
        print(f"[{name}][batch {i}] {meta}", flush=True)
        for r in out.select("MMSI", "prediction_time", *COMPARE, "ml_eligible", "ml_skip_reason").collect():
            key = (r.MMSI, r.prediction_time)
            assert key not in actual, f"Duplicate prediction key: {key}"
            actual[key] = r.asDict()
        if test_replay and i == 2:
            assert meta["late_rows"] == 1, meta
            again, again_meta = RollingFeatureStore(spark, root).process(
                microbatch, i, close)
            assert again_meta == meta and again.count() == meta["feature_rows"]
            print("[replay] immutable commit reused", flush=True)
        last_id = i

    reference = (add_point_features(add_history_features(prepare_buckets(source_rows(full))))
                 .filter((F.col("Sog") > MOVING_KN) &
                         (F.col("prediction_time").cast("long") <= batches[-1][1]))
                 .withColumn("forecast_time", F.timestamp_seconds(
                     F.col("prediction_time").cast("long") + ML_HORIZON_MIN * 60)))
    expected = {(r.MMSI, r.prediction_time): r.asDict()
                for r in reference.select("MMSI", "prediction_time", *COMPARE).collect()}
    assert actual and actual.keys() == expected.keys(), (
        f"Key mismatch: expected={len(expected)} actual={len(actual)}",
        expected.keys() - actual.keys(), actual.keys() - expected.keys())

    for key in expected:
        for c in COMPARE:
            a, b = actual[key][c], expected[key][c]
            if isinstance(a, float) and isinstance(b, float):
                assert math.isclose(a, b, rel_tol=1e-8, abs_tol=1e-8) or (
                    math.isnan(a) and math.isnan(b)), (key, c, a, b)
            else:
                assert a == b, (key, c, a, b)

    if test_replay:
        second = next(v for v in actual.values()
                      if v["MMSI"] == "211000001" and v["bucket_ts"] == BASE + 300)
        assert second["delta_cog_5m"] == 2.0
        assert second["report_gap_s"] == 70
        assert second["reports_in_bucket"] == 2
        high_speed = next(v for v in actual.values()
                          if v["MMSI"] == "211000002" and v["bucket_ts"] == BASE + 1200)
        assert high_speed["ml_eligible"] is False and high_speed["ml_skip_reason"] == "speed_quality"
        after_gap = next(v for v in actual.values()
                         if v["MMSI"] == "211000001" and v["bucket_ts"] == BASE + 5100)
        assert after_gap["report_gap_s"] > 3600 and after_gap["history_bucket_count"] == 1
        # The latest commit kept history; older feature snapshots remain readable.
        store = RollingFeatureStore(spark, root)
        assert store.fs.exists(store.Path(f"{root}/batches/{last_id}/history"))
        assert not store.fs.exists(store.Path(f"{root}/batches/0/history"))
        assert store.fs.exists(store.Path(f"{root}/batches/0/features"))
    print(f"[PASS] {name}: {len(actual)} unique keys; all 66 input features match batch FE",
          flush=True)


def historical_sample(spark, path):
    raw = spark.read.parquet(path)
    valid = source_rows(raw)
    epoch = F.col("time_utc").cast("long")
    # Select a populated vessel-hour based on moving 5 minute buckets.
    selected = (valid.filter(F.col("Sog").between(0.500001, 102.2))
                .withColumn("_hour", F.floor(epoch / 3600) * 3600)
                .withColumn("_bucket", F.floor(epoch / BUCKET_S))
                .groupBy("MMSI", "_hour")
                .agg(F.countDistinct("_bucket").alias("_n"))
                .filter(F.col("_n") >= 6).orderBy("MMSI", "_hour").first())
    if selected is None:
        raise ValueError("No suitable historical vessel-hour with 6 moving buckets")
    base = int(selected["_hour"])
    print("[historical sample]", selected.MMSI, base, flush=True)
    full = valid.filter((F.col("MMSI") == selected.MMSI) &
                        (epoch >= base) & (epoch < base + 3600))
    # Deterministic reference: at most one observation per MMSI + report time.
    # This avoids comparing two arbitrary selections of conflicting duplicates
    # by the original batch function.
    full = full.dropDuplicates(["MMSI", "time_utc"]).cache()
    full.count()
    batches = [(full.filter((epoch >= base + i * 900) &
                            (epoch < base + (i + 1) * 900)),
                base + (i + 1) * 900) for i in range(4)]
    return full, batches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", help="Optional historical enriched Parquet path")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("stream_features_parity_test")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.hadoop.fs.defaultFS", HDFS).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # All test state stays inside a unique, temporary local directory.
        # Full project output paths and HDFS historical data are not modified.
        with tempfile.TemporaryDirectory(prefix="ais-ml-fe-test-") as tmp:
            root = "file://" + tmp
            full, batches = synthetic(spark)
            check_parity(spark, full, batches, root + "/synthetic", "synthetic", True)
            if args.source:
                full, batches = historical_sample(spark, args.source)
                try:
                    check_parity(spark, full, batches, root + "/historical", "historical")
                finally:
                    full.unpersist()
        print("[PASS] streaming feature engineering checks completed", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
