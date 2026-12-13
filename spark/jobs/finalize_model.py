import argparse
import json
from types import SimpleNamespace
from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.classification import GBTClassificationModel
from pyspark.sql import SparkSession, functions as F
from common.config import (HDFS, MODELS, METRICS, ML_SEED, MOVING_KN, BUCKET_S,
    ML_HORIZON_MIN, ML_LOOKBACK_MIN, SOG_CHANGE_THRESHOLD_KN, COG_CHANGE_THRESHOLD_DEG)
from common.ml import (LABEL, VERSION, FEATURE_SET, FULL_COLS, KEYS, DIAGNOSTICS,
    class_counts, score_model, evaluate_default, confusion_metrics)
from train_experiments import (TASK, SCOPE, POLICY, QUALITY, quality_splits,
    fingerprint, ensure_new, write_json)

RUN_ID = '20261213T161018Z_d91cfe44'
ALGORITHM = 'gbt'
THRESHOLD = 0.35


def one_json(spark, path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path + '/_SUCCESS')
    if not p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p):
        raise ValueError(f'Incomplete artifact: {path}')
    rows = spark.read.json(path).take(2)
    if len(rows) != 1:
        raise ValueError(f'Expected a single record at {path}')
    return rows[0].asDict()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def package_model(version):
    import math
    import re
    from datetime import datetime, timezone
    from uuid import uuid4
    from pyspark.ml.functions import vector_to_array

    require(re.fullmatch(r'v[0-9]{3,}', version) is not None, 'Use a version such as v001')
    spark = (SparkSession.builder.appName('package_final_gbt')
             .config('spark.hadoop.fs.defaultFS', HDFS)
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    root = f'{METRICS}/{TASK}/{RUN_ID}'
    model_path = f'{MODELS}/{TASK}/{RUN_ID}/{ALGORITHM}'
    registry = f'{MODELS}/{TASK}/final'
    destination = f'{registry}/{version}'
    staging = f'{registry}/_staging_{version}_{uuid4().hex}'
    conf = spark._jsc.hadoopConfiguration()
    Path = spark._jvm.org.apache.hadoop.fs.Path
    fs = Path(destination).getFileSystem(conf)
    owns_staging = False
    try:
        ensure_new(spark, destination)
        manifest = one_json(spark, root + '/manifest')
        completed = one_json(spark, root + '/completed')
        val = one_json(spark, root + '/validation/' + ALGORITHM)
        test = one_json(spark, root + '/test_evaluation/metrics')
        test_done = one_json(spark, root + '/test_evaluation/completed')
        for rec in (manifest, completed, val, test, test_done):
            require(rec.get('run_id') == RUN_ID, 'Run ID mismatch')
        require(manifest.get('version') == VERSION and manifest.get('task') == TASK
                and manifest.get('feature_set') == FEATURE_SET and manifest.get('label') == LABEL,
                'Training manifest mismatch')
        require(manifest.get('spark_version') == spark.version, 'Spark version differs from training')
        require(manifest.get('availability_scope') == SCOPE and test.get('availability_scope') == SCOPE,
                'Unexpected availability scope')
        require(manifest.get('quality_policy') == POLICY and test.get('quality_policy') == POLICY,
                'Quality policy mismatch')
        require(completed.get('best_in_run') == ALGORITHM, 'Candidate differs from validation winner')
        for rec in (val, test):
            require(rec.get('model') == ALGORITHM and rec.get('model_path') == model_path
                    and rec.get('feature_set') == FEATURE_SET and rec.get('decision_rule') == 'score_ge_threshold'
                    and abs(float(rec['threshold']) - THRESHOLD) < 1e-12, 'Frozen candidate mismatch')
        require(test_done.get('model') == ALGORITHM and abs(float(test_done['threshold']) - THRESHOLD) < 1e-12
                and test_done.get('test_evaluated') is True and test.get('test_evaluated') is True
                and test.get('refit') is False, 'Expected completed test of original pipeline')
        require(test.get('n') == manifest.get('test_reserved_n') == 29033 and
                val.get('n') == manifest['validation_0'] + manifest['validation_1'], 'Cohort count mismatch')
        for name in ('train_fingerprint', 'validation_fingerprint', 'source_path', 'test_start_utc'):
            require(test.get(name) == manifest.get(name), f'Mismatch: {name}')
        inputs = json.loads(manifest['features_json'])
        require(len(inputs) == len(set(inputs)) == len(FULL_COLS) and set(inputs) == set(FULL_COLS),
                'Expected all 66 trained input features')
        require(json.loads(manifest['dropped_features_json']) == [], 'Unexpected dropped features')

        source = spark.read.parquet(manifest['source_path'])
        fields = {f.name: f for f in source.schema.fields}
        require(set(inputs + KEYS) <= set(fields), 'Feature schema missing required fields')
        schema = [dict(name=c, spark_type=fields[c].dataType.simpleString(), nullable=fields[c].nullable)
                  for c in inputs]
        key_schema = [dict(name=c, spark_type=fields[c].dataType.simpleString(), nullable=fields[c].nullable)
                      for c in KEYS]
        pipeline = PipelineModel.load(model_path)
        require(isinstance(pipeline.stages[-1], GBTClassificationModel), 'Expected original GBT pipeline')

        example = (source.filter(F.col('prediction_time') < F.to_timestamp(F.lit(manifest['validation_start_utc'])))
                   .select(*(KEYS + inputs)).take(1))
        require(len(example) == 1, 'No smoke-test input row')
        sample = spark.createDataFrame(example, source.select(*(KEYS + inputs)).schema)
        def score(m):
            r = m.transform(sample).select(vector_to_array('probability')[1].alias('score')).first()
            x = float(r.score)
            require(math.isfinite(x) and 0 <= x <= 1, 'Invalid smoke-test score')
            return x
        original_score = score(pipeline)
        require(fs.mkdirs(Path(staging)), 'Could not create staging directory')
        owns_staging = True
        pipeline.write().save(staging + '/pipeline')
        restored = PipelineModel.load(staging + '/pipeline')
        restored_score = score(restored)
        require(abs(restored_score - original_score) <= 1e-12 and
                (restored_score >= THRESHOLD) == (original_score >= THRESHOLD), 'Saved model smoke test failed')
        metric_names = ['n','accuracy','precision','recall','specificity','f1','balanced_accuracy',
                        'roc_auc','pr_auc','brier','tn','fp','fn','tp']
        record = {
            'model_version': version, 'feature_definition_version': VERSION,
            'created_at_utc': datetime.now(timezone.utc).isoformat(),
            'task': TASK, 'algorithm': ALGORITHM, 'source_run_id': RUN_ID,
            'pipeline_path': destination + '/pipeline', 'original_model_path': model_path,
            'decision_threshold': THRESHOLD, 'decision_rule': 'score_ge_threshold',
            'score_definition': 'probability vector index 1; not guaranteed calibrated',
            'label_mapping': {'0': 'no_manoeuvre', '1': 'manoeuvre'},
            'input_schema': schema, 'key_schema': key_schema,
            'schema_provenance': 'current feature Parquet schema; smoke-tested on one unlabeled training-period row',
            'feature_set': FEATURE_SET, 'label': LABEL, 'spark_version': spark.version,
            'hyperparameters': json.loads(val['params_json']),
            'feature_settings': {k: manifest[k] for k in ('bucket_seconds','horizon_min','lookback_min',
                'moving_kn','sog_threshold_kn','cog_threshold_deg','max_sog_kn','seed')},
            'quality_policy': POLICY,
            'inference_note': 'Future labels and future quality filters are evaluation-only; do not require them at inference. Reproduce causal current/history features.',
            'selection_rule': manifest['selection_rule'],
            'data_source': manifest['source_path'],
            'validation_start_utc': manifest['validation_start_utc'], 'test_start_utc': manifest['test_start_utc'],
            'train_fingerprint': manifest['train_fingerprint'], 'validation_fingerprint': manifest['validation_fingerprint'],
            'test_fingerprint': test['test_fingerprint'],
            'validation_metrics': {k: val[k] for k in metric_names},
            'test_metrics': {k: test[k] for k in metric_names},
            'validation_metrics_path': root + '/validation/' + ALGORITHM,
            'test_metrics_path': root + '/test_evaluation/metrics',
            'test_evaluated': True, 'refit': False, 'availability_scope': SCOPE,
            'temporal_availability_verified': False, 'active': False,
            'status': 'packaged_retrospective_candidate', 'serialization_smoke_test': 'passed'
        }

        out = fs.create(Path(staging + '/manifest.json'), False)
        try:
            out.writeBytes(json.dumps(record, indent=2, ensure_ascii=True, allow_nan=False) + '\n')
        finally:
            out.close()
        marker = fs.create(Path(staging + '/_SUCCESS'), False)
        marker.close()
        fc = spark._jvm.org.apache.hadoop.fs.FileContext.getFileContext(Path(destination).toUri(), conf)
        opts = spark.sparkContext._gateway.new_array(spark._jvm.org.apache.hadoop.fs.Options.Rename, 1)
        opts[0] = spark._jvm.org.apache.hadoop.fs.Options.Rename.NONE
        fc.rename(Path(staging), Path(destination), opts)
        owns_staging = False
        print('[packaged]', destination, flush=True)
        print('[verified] saved pipeline reload and identical unlabeled smoke-test score', flush=True)
        print('[status] immutable retrospective candidate; not active for real-time', flush=True)
    finally:
        if owns_staging:
            fs.delete(Path(staging), True)
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--allow-retrospective', action='store_true',
                        help='Acknowledge that point-in-time availability is not certified')
    parser.add_argument('--package-only', action='store_true', help='Package already evaluated model; do not evaluate test again')
    parser.add_argument('--model-version', default='v001', help='Immutable package version')
    args = parser.parse_args()
    if not args.allow_retrospective:
        parser.error('Use --allow-retrospective to acknowledge the remaining temporal limitation.')
    if args.package_only:
        package_model(args.model_version)
        return
    spark = (SparkSession.builder.appName('final_gbt_test_evaluation')
        .config('spark.hadoop.fs.defaultFS', HDFS)
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.sql.shuffle.partitions', '16').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    test = pred = None
    root = f'{METRICS}/{TASK}/{RUN_ID}'
    out = root + '/test_evaluation'
    model_path = f'{MODELS}/{TASK}/{RUN_ID}/{ALGORITHM}'
    try:
        ensure_new(spark, out)
        manifest = one_json(spark, root + '/manifest')
        completed = one_json(spark, root + '/completed')
        val = one_json(spark, root + '/validation/' + ALGORITHM)
        expected = dict(run_id=RUN_ID, version=VERSION, task=TASK, feature_set=FEATURE_SET,
                        label=LABEL, availability_scope=SCOPE, quality_policy=POLICY,
                        validation_start_utc='2026-12-05 00:00:00', test_start_utc='2026-12-07 00:00:00',
                        seed=ML_SEED, moving_kn=MOVING_KN, bucket_seconds=BUCKET_S,
                        horizon_min=ML_HORIZON_MIN, lookback_min=ML_LOOKBACK_MIN,
                        sog_threshold_kn=SOG_CHANGE_THRESHOLD_KN,
                        cog_threshold_deg=COG_CHANGE_THRESHOLD_DEG, spark_version=spark.version)
        for k, v in expected.items():
            require(manifest.get(k) == v, f'Manifest mismatch: {k}: {manifest.get(k)!r} != {v!r}')
        require(manifest.get('test_evaluated') is False and completed.get('test_evaluated') is False,
                'Expected a validation-only training run')
        require(completed.get('best_in_run') == ALGORITHM, 'Frozen candidate was not the selected model')
        require(set(json.loads(completed['completed_algorithms_json'])) == {'logistic_regression','random_forest','gbt'},
                'Expected all three completed classifiers in the selected run')
        require(set(json.loads(manifest['features_json'])) == set(FULL_COLS), 'Unexpected feature list')
        require(val['run_id'] == RUN_ID and val['model'] == ALGORITHM and val['model_path'] == model_path,
                'Candidate artifact does not match frozen selection')
        require(abs(float(val['threshold']) - THRESHOLD) < 1e-12 and val['decision_rule'] == 'score_ge_threshold',
                'Frozen decision threshold differs from validation artifact')
        require(val['n'] == manifest['validation_0'] + manifest['validation_1'], 'Validation count mismatch')
        print('[candidate]', model_path, '| threshold:', THRESHOLD, flush=True)
        print('[scope]', SCOPE, flush=True)

        a = SimpleNamespace(validation_start=manifest['validation_start_utc'],
                            test_start=manifest['test_start_utc'], max_sog_kn=float(manifest['max_sog_kn']))
        source = spark.read.parquet(manifest['source_path'])
        needed = list(dict.fromkeys(KEYS + [LABEL] + FULL_COLS + QUALITY))
        require(not (set(needed)-set(source.columns)), f'Missing columns: {sorted(set(needed)-set(source.columns))}')
        split = quality_splits(source.select(*needed), a)
        clean = split.filter(F.col('_gps_ok') & F.col('_speed_ok'))
        cols = KEYS + [LABEL] + FULL_COLS
        for name in ('train', 'validation'):
            cohort = clean.filter(F.col('split') == name).select(*cols)
            require(fingerprint(cohort) == manifest[name + '_fingerprint'],
                    f'{name} fingerprint changed; do not score a different snapshot')
            print(f'[verified] {name} fingerprint', flush=True)
        test = clean.filter(F.col('split') == 'test').select(*cols).persist(StorageLevel.DISK_ONLY)
        n = test.count()
        require(n == int(manifest['test_reserved_n']) == 29033, f'Unexpected test count: {n}')
        require(test.select(*KEYS).distinct().count() == n, 'Duplicate test prediction keys')
        counts = class_counts(test)
        test_hash = fingerprint(test)  # Training did not store a test hash; record it now.
        print('[test] rows:', n, '| classes:', counts, flush=True)

        pipeline = PipelineModel.load(model_path)
        require(isinstance(pipeline.stages[-1], GBTClassificationModel), 'Expected a fitted GBT model')
        pred = (score_model(pipeline, test)
                .withColumn('prediction', (F.col('score') >= F.lit(THRESHOLD)).cast('int'))
                .persist(StorageLevel.DISK_ONLY))
        require(pred.count() == n, 'Prediction count differs from test population')
        require(pred.filter(F.col('score').isNull() | F.isnan('score') | ~F.col('score').between(0.0,1.0)).count() == 0,
                'Invalid probability scores')
        default = evaluate_default(pred)
        cm = {(int(r.label),int(r.prediction)):int(r['count']) for r in pred.groupBy('label','prediction').count().collect()}
        result = confusion_metrics(*[cm.get(k,0) for k in ((0,0),(0,1),(1,0),(1,1))])
        require(result['n'] == n, 'Confusion matrix count differs from test population')
        result.update(roc_auc=default['roc_auc'], pr_auc=default['pr_auc'], brier=default['brier'],
                      default_f1=default['f1'], default_accuracy=default['accuracy'],
                      default_precision=default['precision'], default_recall=default['recall'])
        print('[test metrics]', json.dumps(result, sort_keys=True), flush=True)
        pred_path = out + '/predictions'
        pred.write.mode('errorifexists').parquet(pred_path)
        record = dict(result, run_id=RUN_ID, model=ALGORITHM, feature_set=FEATURE_SET,
                      decision_rule='score_ge_threshold', threshold=THRESHOLD, split='test',
                      model_path=model_path, prediction_path=pred_path, test_fingerprint=test_hash,
                      train_fingerprint=manifest['train_fingerprint'], validation_fingerprint=manifest['validation_fingerprint'],
                      source_path=manifest['source_path'], test_start_utc=manifest['test_start_utc'],
                      availability_scope=SCOPE, quality_policy=POLICY, test_evaluated=True, active=False,
                      refit=False, test_0=counts[0], test_1=counts[1])
        write_json(spark, [record], out + '/metrics')
        write_json(spark, [dict(run_id=RUN_ID, model=ALGORITHM, threshold=THRESHOLD, test_evaluated=True,
                                active=False, availability_scope=SCOPE)], out + '/completed')
        spark.createDataFrame([dict(split='validation', **{k:val[k] for k in ('n','accuracy','precision','recall','f1','roc_auc','pr_auc','brier')}),
                               dict(split='test', **{k:result[k] for k in ('n','accuracy','precision','recall','f1','roc_auc','pr_auc','brier')})]).show(truncate=False)
        print('[done]', out, flush=True)
        print('[status] test evaluated; retrospective only; no model promoted to active', flush=True)
    finally:
        for df in (pred, test):
            if df is not None:
                df.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
