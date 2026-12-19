"""Small HDFS/model test. Does not rebuild the training features."""
import argparse
import time
from pyspark.sql import SparkSession, functions as F
from common.config import HDFS, FEAT, ML_HORIZON_MIN, MOVING_KN
from common.ml import FULL_COLS, KEYS, VERSION
from streaming.ml_inference import load_model, PredictionStore, PRED_ROOT, validate_id
from streaming.ml_io import filesystem
from streaming.ml_features import MAX_SOG_KN


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-version", default="v001")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--allow-retrospective", action="store_true")
    args = parser.parse_args()
    validate_id(args.run_id)
    spark = (SparkSession.builder.appName("ml_hdfs_smoke")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.hadoop.dfs.replication", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        model, manifest = load_model(spark, args.model_version, args.allow_retrospective)
        root = f"{PRED_ROOT}/_tests/{args.run_id}"
        P, fs = filesystem(spark, root)
        if fs.exists(P(root)):
            raise ValueError(f"{root} already exists. Choose a new run-id.")
        # Existing batch snapshot; no target or future columns included.
        fields = list(dict.fromkeys(KEYS + ["time_utc"] + FULL_COLS))
        features = (spark.read.parquet(f"{FEAT}/vessel_manoeuvres")
                    .filter(F.col("Sog").between(MOVING_KN, MAX_SOG_KN) &
                            F.col("sog_max_15m").between(0.0, MAX_SOG_KN) &
                            ~F.coalesce(F.col("gps_jump_flag"), F.lit(False)))
                    .select(*fields).limit(32).dropDuplicates(KEYS)
                    .withColumn("forecast_time", F.timestamp_seconds(
                        F.col("prediction_time").cast("long") + ML_HORIZON_MIN * 60))
                    .withColumn("ml_eligible", F.lit(True))
                    .withColumn("ml_skip_reason", F.lit(None).cast("string"))
                    .withColumn("feature_definition_version", F.lit(VERSION))
                    .withColumn("feature_batch_id", F.lit(0).cast("long"))
                    .withColumn("feature_batch_started_at", F.timestamp_seconds(
                        F.lit(int(time.time()))))
                    .cache())
        try:
            n = features.count()
            if not n:
                raise ValueError("No compatible training feature rows found")
            print(f"[smoke] {n} existing feature rows, no labels", flush=True)
            out = PredictionStore(spark, root, model, manifest, "replay")
            pred, meta = out.process(features, 0)
            if meta["statuses"] != {"replay_scored": n}:
                raise AssertionError(meta)
            threshold = float(manifest["decision_threshold"])
            assert pred.filter(~F.col("predicted_label").eqNullSafe(
                (F.col("manoeuvre_score") >= threshold).cast("int"))).count() == 0
            assert pred.select(*KEYS).distinct().count() == n
            _, retry_meta = out.process(features, 0)
            assert retry_meta == meta
            pred.select("MMSI", "prediction_time", "manoeuvre_score", "predicted_label",
                        "prediction_status", "model_version").show(10, False)
            print(f"[PASS] model loaded, {n} scores saved, retry safe: {root}", flush=True)
        finally:
            features.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
