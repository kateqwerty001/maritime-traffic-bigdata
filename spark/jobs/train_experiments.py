import argparse
import hashlib
import json
import re
from datetime import datetime, timezone
from uuid import uuid4
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from common.config import (HDFS, FEAT, MODELS, METRICS, ML_SEED, MOVING_KN, BUCKET_S,
    ML_HORIZON_MIN, ML_LOOKBACK_MIN, SOG_CHANGE_THRESHOLD_KN, COG_CHANGE_THRESHOLD_DEG)
from common.ml import (LABEL, VERSION, FEATURE_SET, FULL_COLS, KEYS, DIAGNOSTICS, ALGORITHMS,
    training_spec, build_preprocessor, build_classifier, assemble_pipeline, parameters,
    class_counts, score_model, score_majority, evaluate_default, threshold_sweep, feature_effects)

TASK = 'manoeuvre_binary_full'
SCOPE = 'retrospective_event_time_only_unverified_source_availability'
POLICY = 'v1_exclude_current_future_GPS_and_speed_cap_current_history_future_purge_label_boundary'
QUALITY = ['gps_jump_flag','future_gps_jump_flag','future_sog','target_prediction_time']


def parse_args():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--algorithms', nargs='+', choices=ALGORITHMS, default=list(ALGORITHMS))
    p.add_argument('--allow-retrospective', action='store_true', help='Acknowledge unverified point-in-time data; not a deployable model')
    p.add_argument('--source-path', default=f'{FEAT}/vessel_manoeuvres')
    p.add_argument('--validation-start', default='2026-12-05 00:00:00')
    p.add_argument('--test-start', default='2026-12-07 00:00:00')
    p.add_argument('--max-sog-kn', type=float, default=60.0)
    p.add_argument('--shuffle-partitions', type=int, default=16)
    p.add_argument('--run-id')
    a=p.parse_args()
    if not a.allow_retrospective: p.error('Use --allow-retrospective for the existing historical feature snapshot.')
    if len(set(a.algorithms)) != len(a.algorithms): p.error('Duplicate algorithm names')
    a.run_id=a.run_id or datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'_'+uuid4().hex[:8]
    if not re.fullmatch(r'[A-Za-z0-9_-]+',a.run_id): p.error('Invalid run-id')
    try:
        v,t=map(datetime.fromisoformat,[a.validation_start,a.test_start])
        if v.tzinfo or t.tzinfo or not v<t: raise ValueError()
    except ValueError: p.error('Use increasing timezone-free UTC cutoffs')
    if not MOVING_KN<a.max_sog_kn<=102.2 or a.shuffle_partitions<1: p.error('Invalid speed cap or shuffle partition count')
    return a


def ensure_new(spark,path):
    jpath=spark._jvm.org.apache.hadoop.fs.Path(path)
    if jpath.getFileSystem(spark._jsc.hadoopConfiguration()).exists(jpath):
        raise ValueError(f'Run path already exists: {path}. Choose a new run-id.')


def write_json(spark, rows, path):
    if rows: spark.createDataFrame(rows).coalesce(1).write.mode('errorifexists').json(path)


def quality_splits(source,a):
    label_ok=F.col(LABEL).isin(0,1)
    gps_ok=~(F.coalesce(F.col('gps_jump_flag'),F.lit(False)) | F.coalesce(F.col('future_gps_jump_flag'),F.lit(False)))
    speed_ok=F.coalesce((F.col('Sog')>MOVING_KN)&F.col('Sog').between(MOVING_KN,a.max_sog_kn)&
                       F.col('sog_max_15m').between(0.0,a.max_sog_kn)&F.col('future_sog').between(0.0,a.max_sog_kn),F.lit(False))
    v,t=[F.to_timestamp(F.lit(x)) for x in (a.validation_start,a.test_start)]
    p,end=F.col('prediction_time'),F.col('target_prediction_time')

    return (source.filter(label_ok).withColumn('_gps_ok',gps_ok).withColumn('_speed_ok',speed_ok)
        .withColumn('split', F.when((p<v)&(end<=v),'train')
                    .when((p>=v)&(p<t)&(end<=t),'validation')
                    .when((p>=t)&end.isNotNull(),'test').otherwise('unassigned')))


def fingerprint(data):

    cols=[F.col(c) for c in KEYS+[LABEL]+FULL_COLS]
    r=data.agg(F.count('*').alias('n'),
        F.sum(F.xxhash64(F.lit('a'),*cols).cast('decimal(38,0)')).alias('a'),
        F.sum(F.xxhash64(F.lit('b'),*cols).cast('decimal(38,0)')).alias('b')).first()
    return hashlib.sha256(f'{r.n}|{r.a}|{r.b}'.encode()).hexdigest()


def main():
    a=parse_args()
    print(f'[run] {a.run_id} | FULL only | {a.algorithms}',flush=True)
    spark=(SparkSession.builder.appName('full_manoeuvre_experiments')
           .config('spark.hadoop.fs.defaultFS',HDFS).config('spark.sql.session.timeZone','UTC')
           .config('spark.sql.shuffle.partitions',str(a.shuffle_partitions)).getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    train=val=train_vec=val_vec=None
    root=f'{METRICS}/{TASK}/{a.run_id}'; models=f'{MODELS}/{TASK}/{a.run_id}'
    try:
        ensure_new(spark,root); ensure_new(spark,models)
        print('[read]',a.source_path,flush=True)
        source=spark.read.parquet(a.source_path)
        needed=list(dict.fromkeys(KEYS+[LABEL]+FULL_COLS+QUALITY))
        missing=set(needed)-set(source.columns)
        if missing: raise ValueError(f'Missing columns: {sorted(missing)}')
        source=source.select(*needed)
        split=quality_splits(source,a)
        audit=[r.asDict() for r in split.groupBy('split','_gps_ok','_speed_ok').count().collect()]
        print('[quality]',audit,flush=True)
        clean=split.filter(F.col('_gps_ok')&F.col('_speed_ok'))
        cols=KEYS+[LABEL]+FULL_COLS
        train=clean.filter(F.col('split')=='train').select(*cols).persist(StorageLevel.DISK_ONLY)
        val=clean.filter(F.col('split')=='validation').select(*cols).persist(StorageLevel.DISK_ONLY)
        tc,vc=class_counts(train),class_counts(val)
        print('[train]',tc,'[validation]',vc,flush=True)
        test_n=sum(r['count'] for r in audit if r['split']=='test' and r['_gps_ok'] and r['_speed_ok'])
        print('[test] reserved rows:',test_n,flush=True)
        tr_hash,va_hash=fingerprint(train),fingerprint(val)
        spec,coverage=training_spec(train)
        used=sum(spec,[]); dropped=[r['feature'] for r in coverage if not r['used']]
        print('[features] used:',len(used),'excluded (all-missing train):',dropped,flush=True)
        manifest=dict(run_id=a.run_id,version=VERSION,task=TASK,feature_set=FEATURE_SET,label=LABEL,
            source_path=a.source_path,availability_scope=SCOPE,quality_policy=POLICY,
            validation_start_utc=a.validation_start,test_start_utc=a.test_start,max_sog_kn=a.max_sog_kn,
            seed=int(ML_SEED),bucket_seconds=int(BUCKET_S),horizon_min=int(ML_HORIZON_MIN),lookback_min=int(ML_LOOKBACK_MIN),
            moving_kn=float(MOVING_KN),sog_threshold_kn=float(SOG_CHANGE_THRESHOLD_KN),cog_threshold_deg=float(COG_CHANGE_THRESHOLD_DEG),
            train_0=tc[0],train_1=tc[1],validation_0=vc[0],validation_1=vc[1],test_reserved_n=test_n,
            train_fingerprint=tr_hash,validation_fingerprint=va_hash,features_json=json.dumps(used),
            dropped_features_json=json.dumps(dropped),algorithms_json=json.dumps(a.algorithms),
            selection_rule='highest validation PR-AUC; tie: selected F1; threshold maximizes validation F1, ties higher threshold',
            test_evaluated=False,active=False,spark_version=spark.version)
        write_json(spark,[manifest],root+'/manifest')
        write_json(spark,audit,root+'/quality_audit')
        write_json(spark,coverage,root+'/feature_coverage')
        print('[preprocess] fit shared preprocessor on train only',flush=True)
        prep=build_preprocessor(spec).fit(train)

        train_vec=prep.transform(train).select(LABEL,'features').persist(StorageLevel.DISK_ONLY)
        val_vec=prep.transform(val).select(*KEYS,*DIAGNOSTICS,LABEL,'features').persist(StorageLevel.DISK_ONLY)
        print('[preprocess] vectorized rows:',train_vec.count(),val_vec.count(),flush=True)
        train.unpersist(); train=None

        baseline=score_majority(val,tc).persist(StorageLevel.DISK_ONLY)
        try:
            bm=evaluate_default(baseline)
            pred_path=root+'/predictions/majority'
            baseline.withColumn('prediction',F.col('default_prediction')).write.mode('errorifexists').parquet(pred_path)
            write_json(spark,[dict(bm,run_id=a.run_id,model='majority',feature_set=FEATURE_SET,
                decision_rule='majority',threshold=0.5,default_f1=bm['f1'],default_accuracy=bm['accuracy'],
                default_precision=bm['precision'],default_recall=bm['recall'],model_path='',prediction_path=pred_path,
                params_json='{}')],root+'/validation/majority')
            print('[majority]',bm,flush=True)
        finally: baseline.unpersist()
        val.unpersist(); val=None
        results=[]
        for algorithm in a.algorithms:
            print('[fit]',algorithm,flush=True)
            classifier=build_classifier(algorithm,ML_SEED).fit(train_vec)
            pred=score_model(classifier,val_vec).persist(StorageLevel.DISK_ONLY)
            try:
                default=evaluate_default(pred)
                sweep=threshold_sweep(pred)
                best=max(sweep,key=lambda r:(r['f1'],r['threshold']))
                threshold=best['threshold']
                model_path=f'{models}/{algorithm}'; pred_path=f'{root}/predictions/{algorithm}'
                pipeline=assemble_pipeline(prep,classifier)
                pipeline.write().save(model_path)

                pred.withColumn('prediction',(F.col('score')>=F.lit(threshold)).cast('int')).write.mode('errorifexists').parquet(pred_path)
                write_json(spark,[dict(r,run_id=a.run_id,model=algorithm) for r in sweep],f'{root}/thresholds/{algorithm}')
                write_json(spark,[dict(r,run_id=a.run_id,model=algorithm) for r in feature_effects(classifier,val_vec)],f'{root}/feature_effects/{algorithm}')
                row=dict(best,run_id=a.run_id,model=algorithm,feature_set=FEATURE_SET,decision_rule='score_ge_threshold',
                         roc_auc=default['roc_auc'],pr_auc=default['pr_auc'],brier=default['brier'],
                         default_f1=default['f1'],default_accuracy=default['accuracy'],default_precision=default['precision'],
                         default_recall=default['recall'],model_path=model_path,prediction_path=pred_path,
                         params_json=json.dumps(parameters(algorithm),sort_keys=True))

                write_json(spark,[row],f'{root}/validation/{algorithm}')
                results.append(row)
                print('[validation]',algorithm,{k:row[k] for k in ('pr_auc','roc_auc','f1','recall','threshold')},flush=True)
                print('[saved]',model_path,flush=True)
            finally: pred.unpersist()
        ranking=sorted(results,key=lambda r:(r['pr_auc'],r['f1'],r['model']),reverse=True)
        spark.createDataFrame(ranking).select('model','n','accuracy','precision','recall','f1','default_f1','roc_auc','pr_auc','threshold').orderBy(F.desc('pr_auc'),F.desc('f1')).show(truncate=False)
        write_json(spark,[dict(run_id=a.run_id,completed_algorithms_json=json.dumps(a.algorithms),
                               best_in_run=ranking[0]['model'],test_evaluated=False,active=False)],root+'/completed')
        print('[done]',root,flush=True)
        print('[test] not scored; no active model; source availability unverified',flush=True)
    finally:
        for df in (train,val,train_vec,val_vec):
            if df is not None: df.unpersist()
        spark.stop()

if __name__=='__main__': main()
