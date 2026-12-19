"""Inspect committed prediction batches after stopping the live test."""
import argparse
from pyspark.sql import SparkSession, functions as F
from common.config import HDFS
from common.ml import KEYS
from streaming.ml_inference import PRED_ROOT, validate_id
from streaming.ml_io import filesystem, numeric_dirs, read_json


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", required=True)
    args = p.parse_args()
    validate_id(args.run_id)
    spark = (SparkSession.builder.appName("inspect_live_ml")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        root = f"{PRED_ROOT}/{args.run_id}/batches"
        P, fs = filesystem(spark, root)
        ids = numeric_dirs(fs, P, root)
        if not ids:
            print("[inspect] no completed prediction batches yet. Check [fe] and [ml] logs.")
            return
        meta = [(i, int(read_json(spark, f"{root}/{i}/meta.json")["commit_prepared_s"]))
                for i in ids]
        commits = spark.createDataFrame(meta, "feature_batch_id long, commit_prepared_s long")
        paths = [f"{root}/{i}/predictions" for i in ids]
        pred = spark.read.parquet(*paths).join(F.broadcast(commits), "feature_batch_id")
        print(f"[inspect] committed prediction batches: {len(ids)}", flush=True)
        pred.groupBy("model_version", "inference_mode", "prediction_status").count().show(100, False)
        live = pred.filter(F.col("prediction_status") == "live_scored")
        live.agg(F.count("*").alias("live_scored"),
                 F.countDistinct("MMSI").alias("vessels"),
                 F.avg("prediction_latency_s").alias("mean_score_latency_s"),
                 F.min("lead_time_s").alias("min_lead_time_s"),
                 F.count(F.when(F.col("has_weather"), 1)).alias("with_weather"),
                 F.count(F.when(F.col("has_static"), 1)).alias("with_static"),
                 F.count(F.when(F.col("commit_prepared_s") <
                                F.col("target_window_start").cast("long"), 1))
                  .alias("commit_prepared_before_target")).show(20, False)
        if pred.groupBy(*KEYS).count().filter("count > 1").limit(1).count():
            raise AssertionError("Duplicate prediction keys")
        if live.filter((F.col("lead_time_s") <= 0) |
                       ~F.col("predicted_label").eqNullSafe(
                           (F.col("manoeuvre_score") >= F.col("decision_threshold")).cast("int"))
                       ).limit(1).count():
            raise AssertionError("Invalid live score or threshold")
        live.select("MMSI", "prediction_time", "scored_at", "target_window_start", "forecast_time",
                    "model_version", "manoeuvre_score", "predicted_label", "lead_time_s",
                    "has_weather", "has_static").orderBy(F.desc("prediction_time")).show(30, False)
        print("[inspect] no duplicate keys; live prediction threshold/score timing checks passed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
