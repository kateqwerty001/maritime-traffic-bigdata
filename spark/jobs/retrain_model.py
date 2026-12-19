"""Refit the frozen FULL GBT recipe with observed, mature live labels.

Immutable HDFS version packages, one cumulative update per streaming run.
Demo: all new labels train the candidate; old holdouts are backward benchmarks.
Prospective mode: chronological new-data holdout, with boundary label purge.
Neither mode promotes a model or modifies historical datasets.
"""
import argparse
import math
import re
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from common.config import HDFS, FEAT, ML_HORIZON_MIN
from common.ml import (KEYS, LABEL, VERSION, FULL_COLS, FULL_SPEC,
    class_counts, training_spec, build_preprocessor, assemble_pipeline,
    score_model, evaluate_default)
from train_experiments import QUALITY, POLICY, SCOPE, quality_splits, fingerprint
from streaming.ml_inference import REGISTRY, load_model, validate_id
from streaming.ml_io import filesystem, read_json, write_json

UPDATE_ROOT = f"{FEAT}/vessel_manoeuvres_updates"
INPUTS = KEYS + FULL_COLS
COLUMNS = INPUTS + [LABEL]
WITH_END = COLUMNS + ["target_prediction_time"]
HISTORICAL_COLS = list(dict.fromkeys(COLUMNS + QUALITY))
LABEL_POLICY = "batch_add_labels_v1_frozen_anchor_mature_same_track_quality"
TRAIN_POLICY = "timely_live_scored_valid_observed_binary_label_v1"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def msg(*args):
    print(*args, flush=True)


def utc_iso(seconds):
    return datetime.fromtimestamp(int(seconds), timezone.utc).isoformat()


def version_id(s):
    require(re.fullmatch(r"v[0-9]{3,}", s) is not None, "Use a model version such as v002")
    return s


def update_id(s):
    parts = s.split("/")
    require(len(parts) == 2, "Use --update RUN_ID/UPDATE_ID")
    return tuple(validate_id(p) for p in parts)


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base-model-version", default="v001")
    p.add_argument("--model-version")
    p.add_argument("--update", action="append", default=[],
                   help="Repeat for distinct RUN_ID/UPDATE_ID snapshots")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--demo", action="store_true", help="Allow small update; no fresh holdout")
    mode.add_argument("--holdout-start", help="UTC YYYY-MM-DD HH:MM:SS")
    p.add_argument("--allow-retrospective", action="store_true")
    p.add_argument("--shuffle-partitions", type=int, default=8)
    p.add_argument("--self-test", action="store_true")
    a = p.parse_args()
    if a.shuffle_partitions < 1:
        p.error("shuffle partitions must be positive")
    if a.self_test:
        return a
    if not a.model_version or not a.update or not (a.demo or a.holdout_start):
        p.error("Specify --model-version, --update and either --demo or --holdout-start")
    if not a.allow_retrospective:
        p.error("Historical source availability is not certified; use --allow-retrospective")
    version_id(a.base_model_version)
    version_id(a.model_version)
    require(int(a.model_version[1:]) > int(a.base_model_version[1:]),
            "New version must be greater than parent version")
    require(len({update_id(x)[0] for x in a.update}) == len(a.update),
            "Only one snapshot per streaming run")
    if a.holdout_start:
        dt = datetime.strptime(a.holdout_start, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        a.holdout_s = int(dt.timestamp())
    return a


def exists(spark, path):
    P, fs = filesystem(spark, path)
    return fs.exists(P(path))


def complete(spark, path):
    require(exists(spark, path + "/_SUCCESS"), f"Incomplete artifact: {path}")


def check_columns(df, columns, name):
    require(set(columns) <= set(df.columns), f"{name}: missing {sorted(set(columns)-set(df.columns))}")


def check_schema(df, m):
    fields = {f.name: f.dataType.simpleString() for f in df.schema}
    wrong = [(f["name"], fields.get(f["name"]), f["spark_type"])
             for f in m["input_schema"] + m["key_schema"]
             if fields.get(f["name"]) != f["spark_type"]]
    require(not wrong, f"Input schema mismatch: {wrong}")


def unique_keys(df, name):
    require(df.filter(F.col(KEYS[0]).isNull() | F.col(KEYS[1]).isNull())
            .limit(1).count() == 0, f"{name}: null prediction key")
    require(df.groupBy(*KEYS).count().filter("count > 1").limit(1).count() == 0,
            f"{name}: conflicting or repeated prediction keys")


def deduplicate_updates(df):
    # Identical feature/label rows from overlapping runs are harmless.
    # Conflicting values at the same prediction key must not be resolved arbitrarily.
    result = df.dropDuplicates()
    unique_keys(result, "combined live updates")
    return result


def time_limits(df):
    r = df.agg(F.min(F.col("prediction_time").cast("long")).alias("first_prediction_s"),
               F.max(F.col("prediction_time").cast("long")).alias("last_prediction_s"),
               F.max(F.col("target_prediction_time").cast("long")).alias("last_target_s")).first()
    require(all(v is not None for v in r), "Dataset is empty or target timestamps missing")
    return r.asDict()


def historical_cohorts(spark, ref, cache):
    require(ref["quality_policy"] == POLICY and ref["availability_scope"] == SCOPE,
            "Unexpected historical quality/availability policy")
    source = spark.read.parquet(ref["data_source"])
    check_columns(source, HISTORICAL_COLS, "historical features")
    check_schema(source, ref)
    a = SimpleNamespace(validation_start=ref["validation_start_utc"],
                        test_start=ref["test_start_utc"],
                        max_sog_kn=float(ref["feature_settings"]["max_sog_kn"]))
    clean = quality_splits(source.select(*HISTORICAL_COLS), a).filter("_gps_ok AND _speed_ok")
    out = {}
    stats = {}
    for name in ("train", "validation", "test"):
        df = clean.filter(F.col("split") == name).select(*WITH_END).persist(StorageLevel.DISK_ONLY)
        cache.append(df)
        counts = class_counts(df)
        unique_keys(df, name)
        fp = fingerprint(df)
        require(fp == ref[name + "_fingerprint"],
                f"Historical {name} changed. Restore the original snapshot; do not overwrite it.")
        out[name] = df
        stats[name] = dict(class_counts=counts, fingerprint=fp, **time_limits(df))
        msg("[historical]", name, counts, "fingerprint verified")
    return out, stats


def read_update(spark, identifier, base):
    run, uid = update_id(identifier)
    root = f"{UPDATE_ROOT}/{run}/{uid}"
    complete(spark, root)
    complete(spark, root + "/training")
    m = read_json(spark, root + "/manifest.json")
    metrics = read_json(spark, root + "/metrics.json")
    expected = dict(run_id=run, update_id=uid, feature_definition_version=VERSION,
                    label=LABEL, label_policy=LABEL_POLICY, training_policy=TRAIN_POLICY,
                    status="ready_for_retraining_review", output_training_path=root + "/training")
    for k, v in expected.items():
        require(m.get(k) == v, f"{identifier}: incompatible {k}")
    require(m.get("source_scope") in ("isolated_live_test_observed_AIS", "production_live_observed_AIS"),
            f"{identifier}: invalid observed-data source")
    require(m["model_input_columns"] == FULL_COLS and
            m["feature_settings"] == base["feature_settings"],
            f"{identifier}: feature definitions differ from parent")
    require({x["name"]: x["spark_type"] for x in m["input_schema"]} ==
            {x["name"]: x["spark_type"] for x in base["input_schema"]},
            f"{identifier}: source model schema differs")
    df = spark.read.parquet(root + "/training")
    check_columns(df, HISTORICAL_COLS + ["source_run_id", "update_id",
                  "feature_definition_version", "forecast_time", "label_cutoff_utc",
                  "future_time_utc", "time_utc", "has_future_report"], identifier)
    check_schema(df, base)
    unique_keys(df, identifier)
    cutoff = int(m["cutoff_s"])
    end = F.col("target_prediction_time").cast("long")
    pred = F.col("prediction_time").cast("long")
    cap = float(base["feature_settings"]["max_sog_kn"])
    moving = float(base["feature_settings"]["moving_kn"])
    valid = (F.col(LABEL).isin(0, 1) & F.col("has_future_report") &
             (F.col("source_run_id") == run) & (F.col("update_id") == uid) &
             (F.col("feature_definition_version") == VERSION) &
             (end == pred + ML_HORIZON_MIN * 60) &
             (end == F.col("forecast_time").cast("long")) &
             (end <= cutoff) & (F.col("label_cutoff_utc").cast("long") == cutoff) &
             (F.col("future_time_utc") > F.col("time_utc")) &
             (F.col("future_time_utc").cast("long") <= end) &
             (~F.coalesce(F.col("gps_jump_flag"), F.lit(False))) &
             (~F.coalesce(F.col("future_gps_jump_flag"), F.lit(False))) &
             (F.col("Sog") > moving) & F.col("Sog").between(moving, cap) &
             F.col("sog_max_15m").between(0.0, cap) &
             F.col("future_sog").between(0.0, cap))
    require(df.filter(~F.coalesce(valid, F.lit(False))).limit(1).count() == 0,
            f"{identifier}: data failed mature-label/quality check")
    counts = {str(r[LABEL]): int(r["count"]) for r in df.groupBy(LABEL).count().collect()}
    require(sum(counts.values()) == metrics["training_rows"] > 0 and
            counts == metrics["label_counts"], f"{identifier}: manifest count mismatch")
    fp = fingerprint(df)
    msg("[update]", identifier, counts, "closed", utc_iso(cutoff))
    return df.select(*WITH_END), dict(identifier=identifier, run_id=run, update_id=uid,
             training_path=root + "/training", cutoff_s=cutoff, rows=sum(counts.values()),
             fingerprint=fp, source_model_version=m["model_version"],
             source_model_versions=m.get("source_model_versions", [m["model_version"]]))


def split_live(df, cutoff):
    pred = F.col("prediction_time").cast("long")
    end = F.col("target_prediction_time").cast("long")
    train = df.filter((pred < cutoff) & (end <= cutoff))
    test = df.filter(pred >= cutoff)
    return train, test


def evaluate(model, version, threshold, df, cohort, staging):
    n = df.count()
    pred = (score_model(model, df.select(*COLUMNS))
            .withColumn("prediction", (F.col("score") >= threshold).cast("int"))
            .withColumn("model_version", F.lit(version))
            .persist(StorageLevel.DISK_ONLY))
    try:
        require(pred.count() == n, "Scoring changed row count")
        require(pred.filter(F.col("score").isNull() | F.isnan("score") |
                            ~F.col("score").between(0.0, 1.0)).limit(1).count() == 0,
                "Invalid model score")
        # Use the frozen threshold, not Spark's default 0.5.
        result = evaluate_default(pred.withColumn("default_prediction", F.col("prediction")))
        result["threshold"] = threshold
        pred.write.mode("errorifexists").parquet(
            f"{staging}/evaluation/{cohort}/{version}/predictions")
        msg("[evaluation]", cohort, version,
            {k: round(result[k], 4) for k in ("accuracy", "precision", "recall", "f1", "pr_auc", "roc_auc")})
        return result
    finally:
        pred.unpersist()


def score_unlabelled(model, sample):
    value = float(model.transform(sample).select(vector_to_array("probability")[1]).first()[0])
    require(math.isfinite(value) and 0 <= value <= 1, "Invalid smoke-test score")
    return value


def commit(spark, P, staging, dest):
    # FileContext with Rename.NONE is atomic on HDFS and refuses an existing version.
    fc = spark._jvm.org.apache.hadoop.fs.FileContext.getFileContext(
        P(dest).toUri(), spark._jsc.hadoopConfiguration())
    opts = spark.sparkContext._gateway.new_array(spark._jvm.org.apache.hadoop.fs.Options.Rename, 1)
    opts[0] = spark._jvm.org.apache.hadoop.fs.Options.Rename.NONE
    fc.rename(P(staging), P(dest), opts)


def retrain(spark, a):
    dest = f"{REGISTRY}/{a.model_version}"
    staging = f"{REGISTRY}/_staging_{a.model_version}_{uuid4().hex}"
    P, fs = filesystem(spark, dest)
    require(not fs.exists(P(dest)), f"{dest} already exists. Choose a new version.")
    cache = []
    owns_staging = False
    try:
        parent, base = load_model(spark, a.base_model_version, a.allow_retrospective)
        ref_version = version_id(base.get("historical_reference_version", a.base_model_version))
        complete(spark, f"{REGISTRY}/{ref_version}")
        ref = read_json(spark, f"{REGISTRY}/{ref_version}/manifest.json")
        require(ref["model_version"] == ref_version and ref["feature_settings"] == base["feature_settings"]
                and ref["feature_definition_version"] == VERSION, "Historical reference differs")
        history, hist_stats = historical_cohorts(spark, ref, cache)

        # Keep older run snapshots unless a newer cumulative snapshot of that run replaces one.
        old = {x["run_id"]: x for x in base.get("training_updates", [])}
        chosen = {run: x["identifier"] for run, x in old.items()}
        for identifier in a.update:
            run, _ = update_id(identifier)
            chosen[run] = identifier
        live = None
        update_records = []
        for run, identifier in sorted(chosen.items()):
            frame, record = read_update(spark, identifier, base)
            if run in old:
                require(record["cutoff_s"] >= old[run]["cutoff_s"],
                        f"{identifier}: cannot replace a newer snapshot with an older one")
                if identifier == old[run]["identifier"]:
                    require(record["fingerprint"] == old[run]["fingerprint"],
                            f"{identifier}: immutable snapshot changed")
            live = frame if live is None else live.unionByName(frame)
            update_records.append(record)
        live = deduplicate_updates(live).persist(StorageLevel.DISK_ONLY)
        cache.append(live)
        limits = time_limits(live)
        require(limits["first_prediction_s"] > max(x["last_target_s"] for x in hist_stats.values()),
                "Live update overlaps original historical cohort. Use later observations.")
        msg("[live] unique rows:", live.count(), "UTC:", utc_iso(limits["first_prediction_s"]),
            "to", utc_iso(limits["last_prediction_s"]))

        fresh = None
        if a.demo:
            new_train = live
            purged = 0
            msg("[demo] no new chronological holdout; historical comparison is backward-only")
        else:
            parent_end = int(base.get("training_last_target_s", hist_stats["train"]["last_target_s"]))
            require(a.holdout_s > parent_end, "Holdout starts before or inside parent training period")
            new_train, fresh = split_live(live, a.holdout_s)
            new_train = new_train.persist(StorageLevel.DISK_ONLY)
            fresh = fresh.persist(StorageLevel.DISK_ONLY)
            cache.extend([new_train, fresh])
            train_counts = class_counts(new_train)
            fresh_counts = class_counts(fresh)
            require(sum(train_counts.values()) >= 500, "Need at least 500 new training rows for non-demo mode")
            require(min(fresh_counts.values()) >= 30, "Need at least 30 fresh holdout rows per class")
            purged = live.count() - new_train.count() - fresh.count()
            msg("[fresh holdout]", fresh_counts, "purged at boundary:", purged)

        new_counts = class_counts(new_train)
        train = history["train"].unionByName(new_train).persist(StorageLevel.DISK_ONLY)
        cache.append(train)
        unique_keys(train, "combined train")
        counts = class_counts(train)
        combined_fp = fingerprint(train)
        require(combined_fp != base["train_fingerprint"], "No change to the parent's training dataset")
        train_limits = time_limits(train)
        msg("[training] original:", hist_stats["train"]["class_counts"], "new:", new_counts,
            "combined:", counts)
        msg("[preprocess] refit all 66 inputs, only on the combined training rows")
        spec, _ = training_spec(train)
        require(spec == FULL_SPEC, "A FULL input is entirely missing; do not change the model schema")
        prep = build_preprocessor(FULL_SPEC).fit(train.select(*COLUMNS))
        vectors = prep.transform(train.select(*COLUMNS)).select(LABEL, "features").persist(StorageLevel.DISK_ONLY)
        cache.append(vectors)
        msg("[fit] GBT, rows:", vectors.count(), "hyperparameters:", base["hyperparameters"])
        classifier = GBTClassifier(labelCol=LABEL, featuresCol="features",
                     seed=int(base["feature_settings"]["seed"]), **base["hyperparameters"]).fit(vectors)
        candidate = assemble_pipeline(prep, classifier)
        vectors.unpersist()
        threshold = float(base["decision_threshold"])
        msg("[fit] completed; threshold unchanged:", threshold)

        require(fs.mkdirs(P(staging)), "Cannot create model staging directory")
        owns_staging = True
        metrics = {}
        cohorts = {"historical_validation": history["validation"], "historical_test": history["test"]}
        if fresh is not None:
            cohorts["fresh_holdout"] = fresh
        for name, cohort in cohorts.items():
            metrics[name] = {
                a.base_model_version: evaluate(parent, a.base_model_version, threshold, cohort, name, staging),
                a.model_version: evaluate(candidate, a.model_version, threshold, cohort, name, staging),
            }

        msg("[save] serialize and reload candidate pipeline")
        candidate.write().save(staging + "/pipeline")
        restored = PipelineModel.load(staging + "/pipeline")
        sample = spark.createDataFrame(train.select(*INPUTS).take(1), train.select(*INPUTS).schema)
        x, y = score_unlabelled(candidate, sample), score_unlabelled(restored, sample)
        require(abs(x-y) <= 1e-12 and (x >= threshold) == (y >= threshold),
                "Saved candidate differs from trained model")
        evaluation_note = ("Historical validation/test are frozen backward benchmarks, not prospective tests: "
                           "new training data are later than those cohorts. No model selection or promotion.")
        report = dict(parent_model_version=a.base_model_version, candidate_model_version=a.model_version,
                      demo=a.demo, historical_benchmark_note=evaluation_note,
                      fresh_holdout_note=("No fresh holdout" if a.demo else
                          "New chronological holdout after all parent training; no tuning on this holdout"),
                      historical_training_rows=sum(hist_stats["train"]["class_counts"].values()),
                      new_training_rows=sum(new_counts.values()), new_training_class_counts=new_counts,
                      total_training_rows=sum(counts.values()), training_class_counts=counts,
                      boundary_purged_rows=purged, cohorts=metrics)
        write_json(fs, P, staging + "/evaluation/metrics.json", report)

        # Compatible with the existing streaming loader. Only immutable model
        # provenance fields are carried forward; metrics and fingerprints are rebuilt.
        inherited = ("task", "algorithm", "feature_set", "label", "feature_definition_version",
                     "spark_version", "decision_rule", "score_definition", "label_mapping",
                     "input_schema", "key_schema", "hyperparameters", "feature_settings",
                     "quality_policy", "inference_note")
        manifest = {k: base[k] for k in inherited}
        manifest.update(dict(model_version=a.model_version,
            created_at_utc=datetime.now(timezone.utc).isoformat(),
            pipeline_path=dest + "/pipeline", parent_model_version=a.base_model_version,
            historical_reference_version=ref_version, source_run_id="retrain_" + a.model_version,
            original_model_path=base["pipeline_path"], decision_threshold=threshold,
            schema_provenance="Verified historical and update schemas; unlabeled serialization smoke test",
            selection_rule="Frozen parent GBT recipe and threshold; no model selection",
            data_source=ref["data_source"], validation_start_utc=ref["validation_start_utc"],
            test_start_utc=ref["test_start_utc"],
            train_fingerprint=combined_fp, validation_fingerprint=hist_stats["validation"]["fingerprint"],
            test_fingerprint=hist_stats["test"]["fingerprint"],
            historical_train_fingerprint=hist_stats["train"]["fingerprint"],
            historical_cohorts=hist_stats, training_updates=update_records,
            training_last_target_s=train_limits["last_target_s"], training_time_limits=train_limits,
            training_rows=sum(counts.values()), new_training_rows=sum(new_counts.values()),
            training_class_counts=counts, new_training_class_counts=new_counts,
            fresh_holdout_start_utc=None if a.demo else utc_iso(a.holdout_s),
            fresh_holdout_fingerprint=None if fresh is None else fingerprint(fresh),
            fresh_holdout_metrics=None if fresh is None else metrics["fresh_holdout"][a.model_version],
            validation_metrics=metrics["historical_validation"][a.model_version],
            test_metrics=metrics["historical_test"][a.model_version],
            validation_metrics_path=dest + "/evaluation/metrics.json",
            test_metrics_path=dest + "/evaluation/metrics.json",
            evaluation_note=evaluation_note,
            test_evaluated=True, refit=True, availability_scope=SCOPE,
            temporal_availability_verified=False, active=False,
            demo=a.demo, status="retrained_demo_candidate" if a.demo else "retrained_review_candidate",
            serialization_smoke_test="passed"))
        write_json(fs, P, staging + "/manifest.json", manifest)
        fs.create(P(staging + "/_SUCCESS"), False).close()
        commit(spark, P, staging, dest)
        owns_staging = False
        msg("[PASS] saved independent version:", dest)
        msg("[status] parent unchanged; candidate NOT active; no automatic promotion")
        msg("[metrics]", dest + "/evaluation/metrics.json")
    finally:
        for df in reversed(cache):
            df.unpersist()
        if owns_staging:
            fs.delete(P(staging), True)


def self_test(spark):
    df = spark.createDataFrame(
        [("A", 100, 200), ("B", 150, 300), ("C", 250, 350), ("D", 300, 400), ("E", 400, 500)],
        ["MMSI", "p", "e"]).select(
            "MMSI", F.timestamp_seconds("p").alias("prediction_time"),
            F.timestamp_seconds("e").alias("target_prediction_time"))
    train, test = split_live(df, 300)
    require({r.MMSI for r in train.collect()} == {"A", "B"}, "Train boundary mismatch")
    require({r.MMSI for r in test.collect()} == {"D", "E"}, "Test boundary mismatch")
    require(deduplicate_updates(df.unionByName(df)).count() == 5, "Identical duplicate rejected")
    conflict = df.filter("MMSI = 'A'").withColumn("target_prediction_time", F.timestamp_seconds(F.lit(250)))
    try:
        deduplicate_updates(df.unionByName(conflict))
    except ValueError:
        pass
    else:
        raise AssertionError("Conflicting key accepted")
    msg("[PASS] chronological boundary, purge, exact duplicates and conflicting keys")


def main():
    a = parse_args()
    spark = (SparkSession.builder.appName("manoeuvre_gbt_retraining")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(a.shuffle_partitions))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if a.self_test:
            self_test(spark)
        else:
            retrain(spark, a)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
