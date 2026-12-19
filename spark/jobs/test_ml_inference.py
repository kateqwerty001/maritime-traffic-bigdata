"""Read-only historical replay + isolated HDFS prediction commits."""
import argparse
import math
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.functions import vector_to_array

from common.config import HDFS, ENR, MOVING_KN
from common.features import prepare_buckets, add_history_features, add_point_features
from common.ml import FULL_COLS, KEYS
from streaming.ml_features import RollingFeatureStore, source_rows
from streaming.ml_inference import (load_model, PredictionStore, validate_id,
                                    FEATURE_ROOT, PRED_ROOT, _fs)
from test_stream_features import historical_sample


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--model-version", default="v001")
    p.add_argument("--run-id", required=True, help="Unique, new test ID")
    p.add_argument("--source", default=f"{ENR}/ais_positions")
    p.add_argument("--allow-retrospective", action="store_true")
    args = p.parse_args()
    validate_id(args.run_id)
    spark = (SparkSession.builder.appName("ml_inference_replay_test")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    full = None
    try:
        model, manifest = load_model(spark, args.model_version, args.allow_retrospective)
        feature_root = f"{FEATURE_ROOT}/_tests/{args.run_id}"
        pred_root = f"{PRED_ROOT}/_tests/{args.run_id}"
        for root in (feature_root, pred_root):
            Path, fs = _fs(spark, root)
            if fs.exists(Path(root)):
                raise ValueError(f"Test path exists: {root}; choose another --run-id")
        store = RollingFeatureStore(spark, feature_root)
        out = PredictionStore(spark, pred_root, model, manifest, "replay")
        full, batches = historical_sample(spark, args.source)
        actual = {}
        replay_checked = False
        for i, (microbatch, close) in enumerate(batches):
            features, fm = store.process(microbatch, i, close)
            # Verify actual model input does not require the target label.
            assert "label_manoeuvre" not in features.columns
            predictions, pm = out.process(features, i)
            print(f"[replay batch {i}] FE={fm} ML={pm}", flush=True)
            for row in predictions.collect():
                key = (row.MMSI, row.prediction_time)
                assert key not in actual
                actual[key] = row.asDict()
            if fm["eligible_rows"] and not replay_checked:
                again, again_meta = out.process(features, i)
                assert again_meta == pm and again.count() == pm["rows"]
                # Historical data must not be presented as a fresh live forecast.
                expired, expired_meta = PredictionStore(
                    spark, pred_root + "/_expired_test", model, manifest, "live"
                ).process(features, i)
                assert expired.filter(F.col("predicted_label").isNotNull()).count() == 0
                assert expired_meta["statuses"].get("expired", 0) == fm["eligible_rows"]
                print("[PASS] retry preserved output; historical live forecast suppressed", flush=True)
                replay_checked = True

        # Independently score the batch-built feature set with the same model.
        ref = (add_point_features(add_history_features(prepare_buckets(source_rows(full))))
               .filter((F.col("Sog") > MOVING_KN) &
                       (F.col("prediction_time").cast("long") <= batches[-1][1]) &
                       F.col("Sog").between(MOVING_KN, 60.0) &
                       F.col("sog_max_15m").between(0.0, 60.0) &
                       ~F.col("gps_jump_flag")))
        expected = {(r.MMSI, r.prediction_time): r.score for r in
                    model.transform(ref.select(*KEYS, *FULL_COLS)).select(
                        *KEYS, vector_to_array("probability")[1].alias("score")).collect()}
        scored = {k: v for k, v in actual.items() if v["prediction_status"] == "replay_scored"}
        assert expected and expected.keys() == scored.keys()
        threshold = float(manifest["decision_threshold"])
        for key, score in expected.items():
            assert math.isclose(score, scored[key]["manoeuvre_score"],
                                rel_tol=1e-10, abs_tol=1e-10), key
            assert scored[key]["predicted_label"] == int(score >= threshold), key
        print(f"[PASS] {len(scored)} replay scores/labels match direct batch inference", flush=True)
        predictions = spark.read.parquet(pred_root + "/batches/*/predictions")
        predictions.select("MMSI", "prediction_time", "forecast_time", "manoeuvre_score",
                           "predicted_label", "prediction_status", "model_version").show(20, False)
        print(f"[PASS] prediction replay finished: {pred_root}/batches/*/predictions", flush=True)
    finally:
        if full is not None:
            full.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
