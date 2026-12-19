"""Label immutable live feature snapshots using subsequently observed AIS.

Run after stopping the isolated streaming job. The output is a versioned
snapshot, not an append log; choose one snapshot per run for retraining.
Neither historical features nor any trained model are modified.
"""
import argparse
from datetime import datetime, timezone
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

from common.config import (HDFS, ENR, FEAT, BUCKET_S, ML_HORIZON_MIN, ML_LOOKBACK_MIN,
                           MOVING_KN, SOG_CHANGE_THRESHOLD_KN, COG_CHANGE_THRESHOLD_DEG)
from common.features import prepare_buckets
from common.ml import FULL_COLS, KEYS, LABEL, VERSION, confusion_metrics
# Use the exact batch label definition, rather than duplicate its thresholds.
from features import add_labels
from streaming.ml_features import MAX_SOG_KN
from streaming.ml_inference import FEATURE_ROOT, PRED_ROOT, REGISTRY, validate_id
from streaming.ml_io import filesystem, read_json, write_json, numeric_dirs, publish

UPDATE_ROOT = f"{FEAT}/vessel_manoeuvres_updates"
QUALITY = ["gps_jump_flag", "future_gps_jump_flag", "future_sog", "target_prediction_time"]
AIS_COLS = ["MMSI", "time_utc", "is_vessel", "has_position", "Latitude", "Longitude",
            "Sog", "Cog", "TrueHeading"]
LABEL_COLS = ["has_future_report", "future_time_utc", "target_prediction_time",
              "future_sog", "future_cog", "future_gps_jump_flag", "actual_horizon_s",
              "target_delta_sog", "target_delta_cog", "label_speed_change",
              "label_course_change", LABEL, "label_manoeuvre_type"]
LABEL_POLICY = "batch_add_labels_v1_frozen_anchor_mature_same_track_quality"
TRAIN_POLICY = "timely_live_scored_valid_observed_binary_label_v1"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def require_columns(df, columns, name):
    missing = set(columns) - set(df.columns)
    require(not missing, f"{name}: missing columns {sorted(missing)}")


def assert_unique(df, keys, name):
    require(not df.filter(F.col(keys[0]).isNull() | F.col(keys[1]).isNull()).limit(1).count(),
            f"{name}: null prediction key")
    require(not df.groupBy(*keys).count().filter("count > 1").limit(1).count(),
            f"{name}: duplicate keys {keys}")


def observed_grid(raw, cutoff_s):
    """Retrospective AIS truth from committed enriched positions only.

    Use the original batch validity/bucketing/track logic, including reports
    with invalid SOG as possible GPS predecessors. Deterministic first-record
    handling when duplicate timestamps occur; later corrected anchors are
    detected and excluded by label_frozen_features.
    """
    require_columns(raw, AIS_COLS + ["_source_batch"], "enriched")
    df = (raw.select(*AIS_COLS, "_source_batch",
                     *[(F.col(c) if c in raw.columns else F.lit(None)).cast(t).alias(c)
                       for c, t in [("kafka_ts", "timestamp"),
                                    ("kafka_partition", "int"), ("kafka_offset", "long")]])
          .filter(F.col("is_vessel") & F.col("has_position") &
                  F.col("MMSI").isNotNull() & F.col("time_utc").isNotNull() &
                  F.col("Latitude").between(-90, 90) & F.col("Longitude").between(-180, 180) &
                  (F.col("time_utc").cast("long") < cutoff_s)))
    tie = F.sha2(F.to_json(F.struct(*[F.col(c) for c in AIS_COLS])), 256)
    order = Window.partitionBy("MMSI", "time_utc").orderBy(
        F.col("_source_batch"), F.col("kafka_ts").asc_nulls_last(),
        F.col("kafka_partition").asc_nulls_last(), F.col("kafka_offset").asc_nulls_last(), tie)
    df = df.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").select(*AIS_COLS)
    return prepare_buckets(df)


def label_frozen_features(features, grid, cutoff_s):
    """Keep live feature values; recover the batch track ID from actual AIS.

    A target is mature only when its entire target bucket is closed by the
    stream's committed close boundary, not merely by today's wall clock.
    No nearest-neighbour/lookahead fallback; add_labels keeps the exact
    original 15-minute bucket match within the same vessel track.
    """
    needed = KEYS + ["time_utc", "bucket_ts", "Sog", "Cog", "Latitude",
                     "Longitude", "gps_jump_flag", "sog_max_15m", "ml_eligible",
                     "forecast_time"]
    require_columns(features, needed, "features")
    # track_id is intentionally NOT saved by online FE; local track numbers
    # are not stable across state truncation. Reconstruct them from raw AIS.
    anchor_cols = ["time_utc", "Sog", "Cog", "Latitude", "Longitude"]
    actual_anchors = grid.select(*KEYS, "track_id",
                                 F.col("gps_jump_flag").alias("_observed_anchor_gps_jump"),
                                 *[F.col(c).alias("_observed_" + c) for c in anchor_cols])
    rows = features.join(actual_anchors, KEYS, "left")
    same = F.col("track_id").isNotNull()
    for c in anchor_cols:
        same = same & F.col(c).eqNullSafe(F.col("_observed_" + c))
    rows = (rows.withColumn("anchor_matches", same)
            .withColumn("target_mature", F.coalesce(
                F.col("forecast_time").cast("long") <= cutoff_s, F.lit(False))))
    rows = add_labels(rows, grid)

    # Reuse training quality criteria: GPS jumps at either endpoint and
    # observed/current/history speeds outside the trained model's bounds.
    current_gps_ok = ~(F.coalesce(F.col("gps_jump_flag"), F.lit(False)) |
                       F.coalesce(F.col("_observed_anchor_gps_jump"), F.lit(False)))
    current_speed_ok = F.coalesce(
        (F.col("Sog") > MOVING_KN) & F.col("Sog").between(MOVING_KN, MAX_SOG_KN) &
        F.col("sog_max_15m").between(0.0, MAX_SOG_KN), F.lit(False))
    future_ok = (~F.coalesce(F.col("future_gps_jump_flag"), F.lit(False)) &
                 F.coalesce(F.col("future_sog").between(0.0, MAX_SOG_KN), F.lit(False)))
    rows = (rows.withColumn("label_status",
        F.when(~F.col("target_mature"), "awaiting_target_window")
         .when(~F.col("anchor_matches"), "anchor_missing_or_changed")
         .when(~F.coalesce(F.col("ml_eligible"), F.lit(False)) |
               ~current_gps_ok | ~current_speed_ok, "current_quality_excluded")
         .when(~F.col("has_future_report"), "no_future_report_same_track")
         .when(~future_ok, "future_quality_excluded")
         .when(~F.coalesce(F.col(LABEL).isin(0, 1), F.lit(False)), "unknown_binary_label")
         .otherwise("labelled")))
    # An immature or mismatched observation is not ground truth. Keep the
    # reasons but null out all target diagnostics for these cases.
    valid_target = F.col("target_mature") & F.col("anchor_matches")
    for c in LABEL_COLS:
        rows = rows.withColumn(c, F.when(valid_target, F.col(c)))
    rows = rows.withColumn(LABEL, F.when(F.col("label_status") == "labelled", F.col(LABEL)))
    return rows.drop("track_id", "_observed_anchor_gps_jump",
                     *["_observed_" + c for c in anchor_cols])


def attach_predictions(labelled, predictions, cutoff_s):
    """Attach the original scores for monitoring; never derive labels from them."""
    pred_cols = KEYS + ["feature_batch_id", "model_version", "prediction_status",
                       "inference_mode", "manoeuvre_score", "predicted_label",
                       "decision_threshold", "scored_at", "lead_time_s",
                       "commit_prepared_s", "availability_scope", "model_active"]
    require_columns(predictions, pred_cols, "predictions")
    joined = labelled.join(predictions.select(*pred_cols), KEYS + ["feature_batch_id"], "left")
    timely = F.coalesce(
        (F.col("inference_mode") == "live") &
        (F.col("prediction_status") == "live_scored") &
        (F.col("feature_batch_started_at").cast("long") <= F.col("scored_at").cast("long")) &
        (F.col("scored_at").cast("long") < F.col("forecast_time").cast("long") - BUCKET_S) &
        (F.col("commit_prepared_s") < F.col("forecast_time").cast("long") - BUCKET_S) &
        (F.col("predicted_label").isin(0, 1)) &
        F.col("manoeuvre_score").between(0.0, 1.0) &
        (F.col("predicted_label") ==
         (F.col("manoeuvre_score") >= F.col("decision_threshold")).cast("int")),
        F.lit(False))
    return (joined.withColumn("timely_live_prediction", timely)
            .withColumn("training_eligible", (F.col("label_status") == "labelled") & timely)
            .withColumn("label_cutoff_utc", F.timestamp_seconds(F.lit(cutoff_s))))


def committed_prefix(spark, run_id):
    """Stop at a partially scored last batch (e.g. supervisor shutdown)."""
    froot = f"{FEATURE_ROOT}/{run_id}"
    proot = f"{PRED_ROOT}/{run_id}"
    P, fs = filesystem(spark, froot)
    fids, fmeta = [], []
    for i in numeric_dirs(fs, P, froot + "/batches"):
        m = read_json(spark, f"{froot}/batches/{i}/meta.json")
        if m["feature_rows"] and not fs.exists(P(f"{proot}/batches/{i}/meta.json")):
            break
        fids.append(i)
        fmeta.append(m)
    return fids, fmeta


def read_committed_run(spark, run_id):
    """Read immutable enrichment, feature and prediction commits for one run."""
    froot = f"{FEATURE_ROOT}/{run_id}"
    proot = f"{PRED_ROOT}/{run_id}"
    P, fs = filesystem(spark, froot)
    identity = read_json(spark, froot + "/run.json")
    runtime = identity.get("runtime_config", {})
    production = runtime.get("production") is True
    eroot = (f"{ENR}/ais_positions_stream/_ml_commits/{run_id}/batches" if production
             else f"{ENR}/ais_positions_stream_tests/{run_id}/batches")
    require(identity.get("run_id") == run_id and identity.get("mode") == "live" and
            identity.get("feature_definition_version") == VERSION and
            ((production and runtime.get("commit_root") == eroot.rsplit("/batches", 1)[0]
              and runtime.get("enriched_sink") == f"{ENR}/ais_positions_stream") or
             (runtime.get("isolated") is True and runtime.get("enriched_sink") == eroot.rsplit("/batches", 1)[0])),
            "Unexpected live run configuration")
    fids, fmeta = committed_prefix(spark, run_id)
    require(fids, "No completed feature batches found")
    cutoff_s = int(fmeta[-1]["closed_s"])
    for j, (i, m) in enumerate(zip(fids, fmeta)):
        require(m["batch_id"] == i and m["closed_s"] % BUCKET_S == 0 and
                (j == 0 or m["previous_closed_s"] == fmeta[j-1]["closed_s"]) and
                (j == 0 or m["closed_s"] >= fmeta[j-1]["closed_s"]),
                "Inconsistent FE commit sequence")
    eids = set(numeric_dirs(fs, P, eroot))
    require(set(fids) <= eids, "A feature batch has no committed enriched snapshot")
    fpaths = [f"{froot}/batches/{i}/features" for i in fids]
    epaths = [f"{eroot}/{i}/positions" for i in fids]
    pids = [i for i in numeric_dirs(fs, P, proot + "/batches") if i <= fids[-1]]
    require(pids and set(pids) <= set(fids), "No matching committed prediction batches")
    ppaths = [f"{proot}/batches/{i}/predictions" for i in pids]
    for path in fpaths + epaths + ppaths:
        require(fs.exists(P(path + "/_SUCCESS")), f"Missing completed Parquet write: {path}")
    pmeta = [read_json(spark, f"{proot}/batches/{i}/meta.json") for i in pids]
    versions = sorted({m["model_version"] for m in pmeta})
    require(identity["model_version"] == "latest" or versions == [identity["model_version"]],
            "Run model identity differs from prediction commits")
    manifests = {}
    expected = dict(bucket_seconds=BUCKET_S, horizon_min=ML_HORIZON_MIN,
                    lookback_min=ML_LOOKBACK_MIN, moving_kn=MOVING_KN,
                    sog_threshold_kn=SOG_CHANGE_THRESHOLD_KN, cog_threshold_deg=COG_CHANGE_THRESHOLD_DEG,
                    max_sog_kn=MAX_SOG_KN)
    for version in versions:
        validate_id(version)
        require(fs.exists(P(f"{REGISTRY}/{version}/_SUCCESS")), "Incomplete source model")
        m = read_json(spark, f"{REGISTRY}/{version}/manifest.json")
        require(m.get("feature_definition_version") == VERSION and m.get("label") == LABEL
                and m.get("model_version") == version
                and {x["name"] for x in m["input_schema"]} == set(FULL_COLS)
                and all(m["feature_settings"].get(k) == v for k, v in expected.items()),
                f"Source model {version} incompatible with label/feature recipe")
        manifests[version] = m
    manifest = manifests[versions[-1]]
    settings = manifest["feature_settings"]
    require(all(m["feature_settings"] == settings and m["input_schema"] == manifest["input_schema"]
                and m["key_schema"] == manifest["key_schema"] for m in manifests.values()),
            "Model input/quality contract changed during streaming")
    require(all(m["batch_id"] == i and m["inference_mode"] == "live" and
                m["threshold"] == manifests[m["model_version"]]["decision_threshold"]
                for i, m in zip(pids, pmeta)), "Inconsistent prediction commit metadata")
    commit_df = spark.createDataFrame(
        [(i, int(m["commit_prepared_s"]), m["model_version"], float(m["threshold"]))
         for i, m in zip(pids, pmeta)],
        "feature_batch_id long, commit_prepared_s long, _commit_version string, _commit_threshold double")
    features = spark.read.parquet(*fpaths)
    raw = spark.read.parquet(*epaths).withColumn("_source_batch",
        F.regexp_extract(F.input_file_name(), r"/batches/([0-9]+)/positions/", 1).cast("long"))
    pred = spark.read.parquet(*ppaths).join(F.broadcast(commit_df), "feature_batch_id")
    require(not pred.filter(~F.col("model_version").eqNullSafe(F.col("_commit_version")) |
                            ~F.col("decision_threshold").eqNullSafe(F.col("_commit_threshold"))).limit(1).count(),
            "Prediction rows differ from their committed model")
    pred = pred.drop("_commit_version", "_commit_threshold")
    require_columns(features, FULL_COLS + KEYS + ["feature_definition_version", "feature_batch_id",
                    "feature_batch_started_at", "forecast_time", "bucket_ts"], "features")
    types = {f.name: f.dataType.simpleString() for f in features.schema}
    require(all(types.get(x["name"]) == x["spark_type"] for x in
                manifest["input_schema"] + manifest["key_schema"]),
            "Live feature schema no longer matches packaged model")
    require(not features.filter(
        ~F.col("feature_definition_version").eqNullSafe(F.lit(VERSION)) |
        ~F.col("forecast_time").cast("long").eqNullSafe(
            F.col("prediction_time").cast("long") + ML_HORIZON_MIN * 60) |
        ~F.col("bucket_ts").eqNullSafe(F.col("prediction_time").cast("long") - BUCKET_S)
        ).limit(1).count(), "Inconsistent live feature metadata")
    require(not raw.filter(F.col("_source_batch").isNull()).limit(1).count(),
            "Could not resolve enriched source batch")
    assert_unique(features, KEYS, "feature snapshots")
    assert_unique(pred, KEYS, "predictions")
    require(not pred.join(features.select(*KEYS, "feature_batch_id"),
                          KEYS + ["feature_batch_id"], "left_anti").limit(1).count(),
            "Prediction does not refer to an existing feature snapshot")
    require(features.count() == sum(m["feature_rows"] for m in fmeta),
            "Feature row count disagrees with commit metadata")
    require(pred.count() == sum(m["rows"] for m in pmeta),
            "Prediction row count disagrees with commit metadata")
    print(f"[source] {len(fids)} FE batches, {len(pids)} prediction batches, "
          f"last closed UTC={datetime.fromtimestamp(cutoff_s, timezone.utc).isoformat()}", flush=True)
    metadata = dict(feature_batches=fids, prediction_batches=pids, position_batches=fids,
                    cutoff_s=cutoff_s, model_version=versions[0] if len(versions) == 1 else "mixed",
                    source_model_versions=versions, feature_settings=settings,
                    availability_scope=manifest.get("availability_scope"),
                    temporal_availability_verified=all(m.get("temporal_availability_verified") for m in manifests.values()),
                    input_schema=manifest["input_schema"], run_identity=identity,
                    feature_rows=sum(m["feature_rows"] for m in fmeta),
                    prediction_rows=sum(m["rows"] for m in pmeta))
    return features, raw, pred, metadata


def summarize(audit):
    status = {r.label_status: int(r["count"]) for r in
              audit.groupBy("label_status").count().collect()}
    eligible = audit.filter(F.col("training_eligible"))
    counts = {int(r[LABEL]): int(r["count"]) for r in eligible.groupBy(LABEL).count().collect()}
    cm = {(r.model_version, int(r[LABEL]), int(r.predicted_label)): int(r["count"])
          for r in eligible.groupBy("model_version", LABEL, "predicted_label").count().collect()}
    metrics = {}
    for version in sorted({k[0] for k in cm}):
        tn, fp, fn, tp = [cm.get((version, y, p), 0)
                         for y, p in ((0, 0), (0, 1), (1, 0), (1, 1))]
        m = confusion_metrics(tn, fp, fn, tp)
        m["true_negative_support"] = tn + fp
        m["true_positive_support"] = tp + fn
        # Avoid pretending that unsupported class-wise metrics are meaningful.
        if tn + fp == 0:
            m["specificity"] = m["balanced_accuracy"] = None
        if tp + fn == 0:
            m["recall"] = m["balanced_accuracy"] = None
        if tp + fp == 0:
            m["precision"] = None
        if 2 * tp + fp + fn == 0:
            m["f1"] = None
        metrics[version] = m
    return dict(feature_rows=sum(status.values()), label_status_counts=status,
                training_rows=sum(counts.values()), label_counts={str(k): v for k, v in counts.items()},
                live_evaluation=metrics,
                evaluation_note="Descriptive evaluation on timely, mature, quality-valid live predictions; not an independent model-selection test.")


def build_update(spark, run_id, update_id):
    root = f"{UPDATE_ROOT}/{run_id}"
    dest = f"{root}/{update_id}"
    P, fs = filesystem(spark, dest)
    require(not fs.exists(P(dest)), f"Update {dest} exists. Choose a new --update-id.")
    features, raw, pred, manifest = read_committed_run(spark, run_id)
    cutoff = manifest["cutoff_s"]
    grid = observed_grid(raw, cutoff).persist(StorageLevel.MEMORY_AND_DISK)
    audit = None
    staging = f"{root}/_staging_{uuid4().hex}"
    committed = False
    try:
        print("[labels] reconstruct observed AIS grid", flush=True)
        grid.count()
        labelled = label_frozen_features(features, grid, cutoff)
        audit = (attach_predictions(labelled, pred, cutoff)
                 .withColumn("source_run_id", F.lit(run_id))
                 .withColumn("update_id", F.lit(update_id))
                 .withColumn("dt", F.to_date("prediction_time"))
                 .persist(StorageLevel.MEMORY_AND_DISK))
        summary = summarize(audit)
        require(summary["feature_rows"] == manifest["feature_rows"],
                "Label join changed the number of feature rows")
        # No scores, predicted labels or later weather inputs enter training.
        # Future observations stay only for quality checks / label auditing.
        train_cols = list(dict.fromkeys(KEYS + FULL_COLS + QUALITY + LABEL_COLS +
            ["time_utc", "forecast_time", "feature_definition_version", "feature_batch_id",
             "source_run_id", "update_id", "label_cutoff_utc", "dt"]))
        train = audit.filter(F.col("training_eligible")).select(*train_cols)
        fs.mkdirs(P(staging))
        print("[save] audit and training records", flush=True)
        audit.coalesce(2).write.mode("errorifexists").parquet(staging + "/audit")
        train.coalesce(2).write.mode("errorifexists").parquet(staging + "/training")
        saved = spark.read.parquet(staging + "/training")
        require(saved.count() == summary["training_rows"], "Training row count mismatch")
        assert_unique(saved, KEYS, "saved training records")
        require(not saved.filter(~F.coalesce(F.col(LABEL).isin(0, 1), F.lit(False)))
                .limit(1).count(), "Unknown label in training output")
        manifest.update(dict(run_id=run_id, update_id=update_id,
            created_at_utc=datetime.now(timezone.utc).isoformat(),
            feature_definition_version=VERSION, label=LABEL, label_policy=LABEL_POLICY,
            training_policy=TRAIN_POLICY, model_input_columns=FULL_COLS,
            source_scope=("production_live_observed_AIS" if manifest["run_identity"]["runtime_config"].get("production")
                          else "isolated_live_test_observed_AIS"),
            status="ready_for_retraining_review" if summary["training_rows"] else "no_ready_labels",
            output_training_path=dest + "/training", output_audit_path=dest + "/audit",
            note="Immutable cumulative snapshot of one run, not an append delta. Choose one snapshot per run; deduplicate KEYS across runs. Model unchanged."))
        write_json(fs, P, staging + "/manifest.json", manifest)
        write_json(fs, P, staging + "/metrics.json", summary)
        fs.create(P(staging + "/_SUCCESS"), False).close()
        publish(fs, P, staging, dest)
        committed = True
        print("[labels] status counts:", summary["label_status_counts"], flush=True)
        print("[training] rows:", summary["training_rows"], "class counts:", summary["label_counts"], flush=True)
        print("[evaluation]", summary["live_evaluation"], flush=True)
        audit.groupBy("label_status", "timely_live_prediction").count().orderBy("label_status").show(30, False)
        audit.filter("training_eligible").select("MMSI", "prediction_time", "forecast_time",
            "Sog", "future_sog", "target_delta_cog", "predicted_label", LABEL).show(20, False)
        print(f"[done] {dest}", flush=True)
        if not summary["training_rows"]:
            print("[note] No usable ground truth yet. Collect a longer run or wait for additional committed AIS target buckets.", flush=True)
    finally:
        if audit is not None:
            audit.unpersist()
        grid.unpersist()
        if not committed:
            fs.delete(P(staging), True)


def self_test(spark):
    """Small deterministic label tests without reading/writing historical data."""
    base = 1800000000
    data = []
    def add(mmsi, sec, sog, cog, lat=50.0):
        data.append((mmsi, base + sec, True, True, lat, 1.0, sog, cog, 0, 0))
    cases = {
        "speed": (10.0, 100.0, 7.0, 100.0),
        "course": (10.0, 350.0, 10.0, 20.0),
        "wrap_no": (10.0, 350.0, 10.0, 5.0),
        "unknown": (10.0, None, 10.0, None),
        "partial_positive": (10.0, None, 7.0, None),
        "fast_future": (10.0, 100.0, 70.0, 100.0),
        "gps": (10.0, 100.0, 10.0, 100.0),
        "changed": (10.0, 100.0, 10.0, 100.0),
        "missing": (10.0, 100.0, None, None),
        "immature": (10.0, 100.0, None, None),
    }
    for m, (s, c, fs, fc) in cases.items():
        add(m, 330 if m == "immature" else 30, s, c)
        if fs is not None:
            add(m, 930, fs, fc, lat=55.0 if m == "gps" else 50.0)
    schema = ("MMSI string, _time long, is_vessel boolean, has_position boolean, "
              "Latitude double, Longitude double, Sog double, Cog double, TrueHeading int, _source_batch long")
    raw = spark.createDataFrame(data, schema).withColumn("time_utc", F.timestamp_seconds("_time")).drop("_time")
    cutoff = base + 1200
    original = observed_grid(raw, cutoff)
    features = (original.filter(F.col("bucket_ts") <= base + 300).drop("track_id")
                .withColumn("forecast_time", F.timestamp_seconds(F.col("prediction_time").cast("long") + 900))
                .withColumn("sog_max_15m", F.col("Sog"))
                .withColumn("ml_eligible", F.lit(True)))
    # A later report changes the anchor that a retrospective re-bucketing would
    # select. Never replace the originally persisted feature values.
    extra = spark.createDataFrame([("changed", base+60, True, True, 50.0, 1.0,
                                   11.0, 100.0, 0, 1)], schema).withColumn("time_utc",
                                   F.timestamp_seconds("_time")).drop("_time")
    grid = observed_grid(raw.unionByName(extra), cutoff)
    labelled = (label_frozen_features(features, grid, cutoff)
                .withColumn("feature_batch_id", F.lit(0).cast("long"))
                .withColumn("feature_batch_started_at", F.timestamp_seconds(F.lit(base + 350))))
    got = {r.MMSI: (r.label_status, r[LABEL]) for r in
           labelled.select("MMSI", "label_status", LABEL).collect()}
    expected = {
        "speed": ("labelled", 1), "course": ("labelled", 1),
        "wrap_no": ("labelled", 0), "unknown": ("unknown_binary_label", None),
        "partial_positive": ("labelled", 1), "fast_future": ("future_quality_excluded", None),
        "gps": ("future_quality_excluded", None), "changed": ("anchor_missing_or_changed", None),
        "missing": ("no_future_report_same_track", None),
        "immature": ("awaiting_target_window", None),
    }
    require(got == expected, f"Synthetic label mismatch: {got}")
    print("[PASS] 10 synthetic label cases: thresholds, circular course, missing values, "
          "future quality, changed anchor, missing future and maturity", flush=True)

    # These are intentionally independent of the true labels; e.g. the
    # positive 'course' case has model output zero, yielding a false negative.
    predictions = (labelled.filter(F.col("MMSI") != "partial_positive")
                   .select(*KEYS, "feature_batch_id", "forecast_time")
                   .withColumn("model_version", F.lit("test"))
                   .withColumn("prediction_status", F.lit("live_scored"))
                   .withColumn("inference_mode", F.lit("live"))
                   .withColumn("manoeuvre_score", F.when(F.col("MMSI") == "speed", 0.8).otherwise(0.1))
                   .withColumn("decision_threshold", F.lit(0.35))
                   .withColumn("predicted_label",
                               (F.col("manoeuvre_score") >= F.col("decision_threshold")).cast("int"))
                   .withColumn("scored_at", F.timestamp_seconds(F.lit(base+360)))
                   .withColumn("lead_time_s", F.lit(540))
                   # wrap_no was scored in time but not prepared before target.
                   .withColumn("commit_prepared_s", F.when(F.col("MMSI") == "wrap_no",
                               base+901).otherwise(base+365).cast("long"))
                   .withColumn("availability_scope", F.lit("synthetic"))
                   .withColumn("model_active", F.lit(False)))
    audit = attach_predictions(labelled, predictions, cutoff)
    summary = summarize(audit)
    require(summary["training_rows"] == 2 and summary["label_counts"] == {"1": 2},
            f"Unexpected synthetic training selection: {summary}")
    require(summary["live_evaluation"]["test"]["tp"] == 1 and
            summary["live_evaluation"]["test"]["fn"] == 1,
            "Synthetic metrics mismatch")
    print("[PASS] training gate rejects missing and late commits; scores do not define true labels",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", help="Existing isolated streaming run, e.g. live19a")
    parser.add_argument("--update-id", help="New immutable snapshot ID, e.g. update001")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if not args.self_test:
        if not args.run_id or not args.update_id:
            parser.error("--run-id and --update-id are required")
        validate_id(args.run_id)
        validate_id(args.update_id)
    spark = (SparkSession.builder.appName("prepare_training_updates")
             .config("spark.hadoop.fs.defaultFS", HDFS)
             .config("spark.hadoop.dfs.replication", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.self_test:
            self_test(spark)
        else:
            build_update(spark, args.run_id, args.update_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
