"""One scheduled maintenance cycle, after the production stream has stopped.

Freeze a new label snapshot if possible. Refit once only if there are enough
NEW mature labels and a later chronological holdout with both classes.
The project uses the latest completed compatible artifact, not metric-based
automatic promotion. Historical point-in-time availability remains unverified.
"""
import argparse
from bisect import bisect_right
from datetime import datetime, timezone
from types import SimpleNamespace
from pyspark.sql import SparkSession, functions as F
from common.config import HDFS, ML_HORIZON_MIN
from common.ml import LABEL
from prepare_training_updates import UPDATE_ROOT, FEATURE_ROOT, PRED_ROOT, committed_prefix, build_update
from retrain_model import retrain
from streaming.ml_inference import REGISTRY, completed_versions, latest_version, validate_id
from streaming.ml_io import filesystem, read_json, numeric_dirs

MIN_TRAIN = 500
MIN_TEST_PER_CLASS = 30


def choose_cutoff(buckets, parent_end, min_train=MIN_TRAIN, min_test=MIN_TEST_PER_CLASS):
    """Choose chronological ~80/20 split using recent bucket counts only.
    Purge training labels whose target endpoint crosses the cutoff.
    """
    buckets = [(int(t), int(n0), int(n1)) for t, n0, n1 in buckets if t > parent_end]
    buckets.sort()
    times = [x[0] for x in buckets]
    prefix = [(0, 0)]
    for _, n0, n1 in buckets:
        a, b = prefix[-1]
        prefix.append((a+n0, b+n1))
    total = sum(prefix[-1])
    choices = []
    for i, t in enumerate(times):
        j = min(i, bisect_right(times, t - ML_HORIZON_MIN*60))
        train0, train1 = prefix[j]
        test0, test1 = prefix[-1][0]-prefix[i][0], prefix[-1][1]-prefix[i][1]
        if (train0+train1 >= min_train and min(train0, train1) > 0
                and min(test0, test1) >= min_test):
            ratio = (train0+train1) / max(total, 1)
            choices.append((abs(ratio-0.8), t, train0+train1, test0, test1))
    return min(choices) if choices else None


def cycle(spark, run):
    P, fs = filesystem(spark, FEATURE_ROOT)
    feature_root = f"{FEATURE_ROOT}/{run}"
    if not fs.exists(P(feature_root + "/run.json")):
        print("[cycle] no production data yet; skip retraining", flush=True)
        return
    fids, _ = committed_prefix(spark, run)
    pids = [i for i in numeric_dirs(fs, P, f"{PRED_ROOT}/{run}/batches")
            if fids and i <= fids[-1]]
    if not fids or not pids:
        print("[cycle] no complete scored buckets yet; skip", flush=True)
        return
    identifier = f"auto_{fids[-1]:012d}"
    root = f"{UPDATE_ROOT}/{run}/{identifier}"
    if not fs.exists(P(root + "/_SUCCESS")):
        build_update(spark, run, identifier)
    else:
        print("[cycle] reuse immutable training update", identifier, flush=True)
    stats = read_json(spark, root + "/metrics.json")
    if not stats["training_rows"]:
        print("[cycle] no mature labels; no new model", flush=True)
        return
    parent = latest_version(spark)
    base = read_json(spark, f"{REGISTRY}/{parent}/manifest.json")
    parent_end = int(base["training_last_target_s"]) if "training_last_target_s" in base else int(
        datetime.strptime(base["validation_start_utc"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
    recent = (spark.read.parquet(root + "/training")
              .filter(F.col("prediction_time").cast("long") > parent_end)
              .groupBy(F.col("prediction_time").cast("long").alias("t"))
              .agg(F.sum(F.when(F.col(LABEL) == 0, 1).otherwise(0)).alias("n0"),
                   F.sum(F.when(F.col(LABEL) == 1, 1).otherwise(0)).alias("n1"))
              .orderBy("t").collect())
    buckets = [(r.t, r.n0, r.n1) for r in recent]
    n = sum(b+c for _, b, c in buckets)
    choice = choose_cutoff(buckets, parent_end)
    print(f"[cycle] mature recent examples={n}; need >=500 fresh training "
          "and >=30 per class in a later holdout", flush=True)
    if choice is None:
        print("[cycle] insufficient chronological data; keep", parent, flush=True)
        return
    _, cutoff, train_n, test0, test1 = choice
    versions = completed_versions(spark)
    version = f"v{int(versions[-1][1:])+1:03d}"
    utc = datetime.fromtimestamp(cutoff, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[cycle] train {version} from {parent}: cutoff UTC {utc}, "
          f"new train={train_n}, fresh holdout classes={test0}/{test1}", flush=True)
    args = SimpleNamespace(base_model_version=parent, model_version=version,
                           update=[f"{run}/{identifier}"], demo=False, holdout_start=utc,
                           holdout_s=cutoff, allow_retrospective=True)
    retrain(spark, args)
    print(f"[cycle] latest completed model={version}; next streaming start will use it", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="main")
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args()
    validate_id(args.run_id)
    if args.self_test:
        # Plenty of mature data, followed by both classes, and a 15m purge.
        counts = [(10000 + 300*i, 50, 25) for i in range(20)]
        cut = choose_cutoff(counts, 9000)
        assert cut and cut[2] >= MIN_TRAIN and min(cut[3:]) >= MIN_TEST_PER_CLASS
        assert choose_cutoff(counts[:3], 9000) is None
        assert choose_cutoff([(x, y, 0) for x, y, z in counts], 9000) is None
        print("[PASS] scheduler holdout and minimum-data gates")
        return
    spark = (SparkSession.builder.appName("maritime_automatic_retraining")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.hadoop.dfs.replication", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        cycle(spark, args.run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
