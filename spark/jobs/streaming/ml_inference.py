"""Versioned GBT inference over closed vessel features (course-project deployment)."""
import math
import re
import time
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.classification import GBTClassificationModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common.config import (
    HDFS, FEAT, MODELS, BUCKET_S, ML_LOOKBACK_MIN, ML_HORIZON_MIN, MOVING_KN,
    SOG_CHANGE_THRESHOLD_KN, COG_CHANGE_THRESHOLD_DEG,
)
from common.ml import FULL_COLS, KEYS, VERSION, LABEL
from streaming.ml_features import RollingFeatureStore, MAX_SOG_KN

PRED_ROOT = f"{HDFS}/datalake/predictions/vessel_manoeuvres_stream"
FEATURE_ROOT = f"{FEAT}/vessel_manoeuvres_stream"
REGISTRY = f"{MODELS}/manoeuvre_binary_full/final"


def validate_id(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", value):
        raise ValueError(f"Invalid ID: {value!r}")
    return value


# Retain the old helper names for the existing replay test.
from streaming.ml_io import (
    filesystem as _fs, read_json as _read_json, write_json as _write_json, publish
)


def completed_versions(spark):
    """Only atomically published numbered packages; ignore staging dirs."""
    P, fs = _fs(spark, REGISTRY)
    if not fs.exists(P(REGISTRY)):
        return []
    versions = []
    for status in fs.listStatus(P(REGISTRY)):
        name = status.getPath().getName()
        if (status.isDirectory() and re.fullmatch(r"v[0-9]{3,}", name)
                and all(fs.exists(P(f"{REGISTRY}/{name}/{part}"))
                        for part in ("_SUCCESS", "manifest.json", "pipeline"))):
            versions.append(name)
    return sorted(versions, key=lambda x: int(x[1:]))


def latest_version(spark):
    versions = completed_versions(spark)
    if not versions:
        raise ValueError(f"No completed models in {REGISTRY}; package v001 first")
    return versions[-1]


def load_model(spark, version, allow_retrospective=False):
    """Load immutable packaged model and fail fast on incompatible metadata."""
    validate_id(version)
    if not re.fullmatch(r"v[0-9]{3,}", version):
        raise ValueError("Model version must be v001, v002, ...")
    root = f"{REGISTRY}/{version}"
    Path, fs = _fs(spark, root)
    if not fs.exists(Path(root + "/_SUCCESS")):
        raise ValueError(f"Missing completed model package: {root}")
    m = _read_json(spark, root + "/manifest.json")
    expected = {
        "model_version": version, "feature_definition_version": VERSION,
        "task": "manoeuvre_binary_full", "algorithm": "gbt", "feature_set": "full",
        "label": LABEL, "decision_rule": "score_ge_threshold",
        "spark_version": spark.version, "pipeline_path": root + "/pipeline",
    }
    for k, v in expected.items():
        if m.get(k) != v:
            raise ValueError(f"Model manifest {k}: {m.get(k)!r} != {v!r}")
    if not m.get("temporal_availability_verified") or not m.get("active"):
        if not allow_retrospective:
            raise ValueError("Model is experimental/inactive. Explicitly acknowledge with "
                             "--allow-retrospective (offline) or --ml-allow-retrospective (stream).")
    settings = m["feature_settings"]
    for k, v in dict(bucket_seconds=BUCKET_S, lookback_min=ML_LOOKBACK_MIN,
                     horizon_min=ML_HORIZON_MIN, moving_kn=MOVING_KN,
                     sog_threshold_kn=SOG_CHANGE_THRESHOLD_KN,
                     cog_threshold_deg=COG_CHANGE_THRESHOLD_DEG,
                     max_sog_kn=MAX_SOG_KN).items():
        if settings.get(k) != v:
            raise ValueError(f"Incompatible feature setting: {k}={settings.get(k)!r}, expected {v}")
    input_names = [f["name"] for f in m["input_schema"]]
    if len(input_names) != len(FULL_COLS) or set(input_names) != set(FULL_COLS):
        raise ValueError("Expected the complete FULL schema (66 inputs)")
    if {f["name"] for f in m["key_schema"]} != set(KEYS):
        raise ValueError("Unexpected prediction key schema")
    threshold = float(m["decision_threshold"])
    if not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("Invalid classification threshold")
    pipeline = PipelineModel.load(m["pipeline_path"])
    if not isinstance(pipeline.stages[-1], GBTClassificationModel):
        raise ValueError("Expected a complete trained GBT pipeline")
    print(f"[ml] loaded {version}, threshold={threshold}, "
          f"scope={m.get('availability_scope')}, active={m.get('active')}", flush=True)
    return pipeline, m


class PredictionStore:
    """One immutable output per FEATURE batch, retry-safe, single writer.

    A row is also saved for an excluded anchor (NULL score / label), with a
    status explaining why. Live scores that miss target-bucket start are
    discarded, not presented as future predictions.
    """
    def __init__(self, spark, root, pipeline, manifest, mode, rolling_model=False):
        if mode not in ("live", "replay"):
            raise ValueError("mode must be live or replay")
        self.spark, self.root = spark, root.rstrip("/")
        self.pipeline, self.manifest, self.mode = pipeline, manifest, mode
        self.rolling_model = rolling_model
        self.version = manifest["model_version"]
        self.threshold = float(manifest["decision_threshold"])
        self.Path, self.fs = _fs(spark, self.root)
        self.fs.mkdirs(self.Path(self.root + "/batches"))

    def _check_schema(self, df):
        expected = self.manifest["input_schema"] + self.manifest["key_schema"]
        fields = {f.name: f.dataType.simpleString() for f in df.schema}
        wrong = [(f["name"], fields.get(f["name"]), f["spark_type"]) for f in expected
                 if fields.get(f["name"]) != f["spark_type"]]
        if wrong:
            raise ValueError(f"Model input schema mismatch (name, actual, expected): {wrong}")
        required = {"time_utc", "forecast_time", "ml_eligible", "ml_skip_reason",
                    "feature_definition_version", "feature_batch_id", "feature_batch_started_at",
                    "has_weather", "has_static", "history_bucket_count"}
        if required - set(df.columns):
            raise ValueError(f"Missing feature metadata: {sorted(required-set(df.columns))}")

    def process(self, features, batch_id):
        batch_id = int(batch_id)
        if batch_id < 0:
            raise ValueError("Invalid batch ID")
        dest = f"{self.root}/batches/{batch_id}"
        if self.fs.exists(self.Path(dest)):
            meta = _read_json(self.spark, dest + "/meta.json")
            if (not self.rolling_model and meta["model_version"] != self.version) or meta["inference_mode"] != self.mode:
                raise ValueError("Retry refers to a different model version/mode. Keep the same run.")
            return self.spark.read.parquet(dest + "/predictions"), meta

        self._check_schema(features)
        started = int(time.time())
        start_of_target = F.col("forecast_time").cast("long") - BUCKET_S
        base_cols = KEYS + [
            "time_utc", "forecast_time", "feature_batch_id", "feature_batch_started_at",
            "feature_definition_version", "ml_eligible", "ml_skip_reason",
            "has_weather", "has_static", "history_bucket_count",
        ]
        candidate = F.coalesce(F.col("ml_eligible"), F.lit(False))
        if self.mode == "live":
            candidate = candidate & F.coalesce(start_of_target > started, F.lit(False))
        # Keep metadata alongside each transformed row. No score-key join or
        # extra shuffle; only the model's declared 66 inputs reach its pipeline.
        model_cols = list(dict.fromkeys(base_cols + FULL_COLS))
        print(f"[ml][{batch_id}] score model={self.version}, mode={self.mode}", flush=True)
        scores = (self.pipeline.transform(features.filter(candidate).select(*model_cols))
                  .select(*base_cols, vector_to_array("probability")[1].alias("_score"))
                  .persist(StorageLevel.MEMORY_AND_DISK))
        staging = self.root + "/_staging_" + uuid4().hex
        committed = False
        try:
            # Materialize scores and verify them before recording completion time.
            counts = scores.agg(F.count("*").alias("n"),
                F.count(F.when(F.col("_score").isNull() | F.isnan("_score") |
                               ~F.col("_score").between(0.0, 1.0), 1)).alias("invalid")).first()
            if counts.invalid:
                raise ValueError("Model returned invalid scores")
            scored_at = int(time.time())
            excluded = (features.filter(~candidate).select(*base_cols)
                        .withColumn("_score", F.lit(None).cast("double")))
            rows = scores.unionByName(excluded)
            status = F.when(~F.coalesce(F.col("ml_eligible"), F.lit(False)), "quality_excluded")
            if self.mode == "live":
                status = status.when(start_of_target <= scored_at, "expired")
            status = status.when(F.col("_score").isNull(), "missing_score").otherwise(
                "live_scored" if self.mode == "live" else "replay_scored")
            rows = (rows.withColumn("prediction_status", status)
                    .withColumn("manoeuvre_score", F.when(
                        F.col("prediction_status").isin("live_scored", "replay_scored"), F.col("_score")))
                    .withColumn("predicted_label", (F.col("manoeuvre_score") >= self.threshold).cast("int"))
                    .withColumn("model_version", F.lit(self.version))
                    .withColumn("decision_threshold", F.lit(self.threshold))
                    .withColumn("inference_mode", F.lit(self.mode))
                    .withColumn("availability_scope", F.lit(self.manifest.get("availability_scope", "unknown")))
                    .withColumn("model_active", F.lit(bool(self.manifest.get("active"))))
                    .withColumn("scored_at", F.timestamp_seconds(F.lit(scored_at)))
                    .withColumn("prediction_latency_s", F.lit(scored_at) - F.col("prediction_time").cast("long"))
                    .withColumn("target_window_start", F.timestamp_seconds(start_of_target))
                    .withColumn("lead_time_s", start_of_target - F.lit(scored_at))
                    .drop("_score"))
            self.fs.mkdirs(self.Path(staging))
            print(f"[ml][{batch_id}] write prediction Parquet", flush=True)
            rows.coalesce(1).write.mode("errorifexists").parquet(staging + "/predictions")
            saved = self.spark.read.parquet(staging + "/predictions")
            bad = (~F.col("feature_definition_version").eqNullSafe(F.lit(VERSION)) |
                   ~F.col("feature_batch_id").eqNullSafe(F.lit(batch_id).cast("long")))
            status_rows = saved.groupBy("prediction_status").agg(
                F.count("*").alias("count"),
                F.count(F.when(bad, 1)).alias("bad")).collect()
            statuses = {r.prediction_status: r["count"] for r in status_rows}
            if any(r["bad"] for r in status_rows):
                raise ValueError("Mismatch in feature commit metadata")
            if statuses.get("missing_score", 0):
                raise ValueError("Eligible rows did not receive a model score")
            meta = dict(batch_id=batch_id, model_version=self.version, inference_mode=self.mode,
                        threshold=self.threshold, rows=sum(statuses.values()), statuses=statuses,
                        score_started_s=started, score_completed_s=scored_at,
                        commit_prepared_s=int(time.time()))
            _write_json(self.fs, self.Path, staging + "/meta.json", meta)
            publish(self.fs, self.Path, staging, dest)
            committed = True
        finally:
            scores.unpersist()
            if not committed:
                self.fs.delete(self.Path(staging), True)
        return self.spark.read.parquet(dest + "/predictions"), meta


class StreamingML:
    """Live bridge called from the existing enriched foreachBatch.

    An ML run ID is bound to the position checkpoint, model and lateness.
    Restart with the same configuration to resume. Test runs must use an
    independent checkpoint / enriched sink. Model is loaded only once.
    """
    def __init__(self, spark, run_id, version, checkpoint, lateness_s=120,
                 allow_retrospective=False, runtime_config=None):
        validate_id(run_id)
        if not 0 <= lateness_s < (ML_HORIZON_MIN * 60 - BUCKET_S):
            raise ValueError("Lateness must be less than the start of the target bucket")
        self.spark = spark
        self.lateness_s = int(lateness_s)
        self.allow_retrospective = allow_retrospective
        self.rolling_model = version == "latest"
        selected = latest_version(spark) if self.rolling_model else version
        pipeline, manifest = load_model(spark, selected, allow_retrospective)
        feature_root = f"{FEATURE_ROOT}/{run_id}"
        pred_root = f"{PRED_ROOT}/{run_id}"
        P, fs = _fs(spark, feature_root)
        identity = dict(run_id=run_id, checkpoint=checkpoint, model_version=version,
                        lateness_s=self.lateness_s, mode="live", feature_definition_version=VERSION,
                        runtime_config=runtime_config or {}, online_policy=(
                            "production_live_v1" if (runtime_config or {}).get("production") else "isolated_live_v2"))
        fs.mkdirs(P(feature_root))
        path = feature_root + "/run.json"
        if fs.exists(P(path)):
            if _read_json(spark, path) != identity:
                raise ValueError("ML run configuration differs from saved run.json; use a new run")
        else:
            _write_json(fs, P, path, identity)
        self.features = RollingFeatureStore(spark, feature_root)
        self.pred_root = pred_root
        self.predictions = PredictionStore(spark, pred_root, pipeline, manifest, "live", self.rolling_model)

    def refresh_model(self):
        if not self.rolling_model:
            return
        selected = latest_version(self.spark)
        if selected == self.predictions.version:
            return
        # Do not silently fall back to an older or incompatible package.
        if int(selected[1:]) < int(self.predictions.version[1:]):
            raise RuntimeError("Latest model disappeared; restore the immutable registry")
        pipeline, manifest = load_model(self.spark, selected, self.allow_retrospective)
        self.predictions = PredictionStore(self.spark, self.pred_root, pipeline, manifest, "live", True)
        print(f"[ml] now using latest completed model {selected}", flush=True)

    def process(self, enriched, pending, batch_id):
        # Wall-clock cutoff minus explicit lateness budget. A pending weather
        # row in an unclosed bucket can delay closure of that bucket.
        now = int(time.time())
        cutoff = ((now - self.lateness_s) // BUCKET_S) * BUCKET_S
        previous = self.features.last_closed_s()
        p = pending.filter(F.col("is_vessel") & F.col("has_position") &
                           (F.col("time_utc").cast("long") <= now + 120))
        if previous is not None:
            p = p.filter(F.col("time_utc").cast("long") >= previous)
        earliest = p.agg(F.min(F.col("time_utc").cast("long"))).first()[0]
        if earliest is not None:
            cutoff = min(cutoff, (int(earliest) // BUCKET_S) * BUCKET_S)
        if previous is not None:
            cutoff = max(previous, cutoff)
        # Future-dated reports are not eligible for live history.
        safe_enriched = enriched.filter(F.col("time_utc").cast("long") <= now + 120)
        features, fm = self.features.process(safe_enriched, batch_id, cutoff)
        if fm["feature_rows"] == 0:
            # Nothing to score; the history/feature commit still makes the
            # batch retry-safe. Do not start a pointless ML job.
            print(f"[ml][{batch_id}] features={fm}; no closed moving anchors", flush=True)
            return None
        self.refresh_model()
        predictions, pm = self.predictions.process(features, batch_id)
        print(f"[ml][{batch_id}] features={fm} predictions={pm}", flush=True)
        return predictions
