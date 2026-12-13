from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.feature import Imputer, SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

LABEL = 'label_manoeuvre'
FEATURE_SET = 'full'
VERSION = 'full_binary_v3'
ALGORITHMS = ('logistic_regression', 'random_forest', 'gbt')
THRESHOLDS = tuple(i / 100.0 for i in range(5, 96, 5))
GROUPS = {
    'AIS': (['Sog','cog_sin','cog_cos','RateOfTurn','heading_sin','heading_cos','heading_cog_diff',
             'Latitude','Longitude','report_gap_s','reports_in_bucket','history_bucket_count',
             'sog_mean_15m','sog_std_15m','sog_min_15m','sog_max_15m','sog_range_15m','hour_sin','hour_cos'] +
            [f'{p}_{m}m' for p in ('sog_lag','delta_sog','delta_cog') for m in (5,10,15)],
            ['PositionAccuracy','has_history_15m'], ['NavigationalStatus']),
    'Static': (['Length','Width','MaximumStaticDraught','length_width_ratio'], ['has_static'], ['vessel_category']),
    'Weather': (['wave_height','wave_period','wave_direction_sin','wave_direction_cos','ocean_current_velocity',
                 'current_direction_sin','current_direction_cos','sea_surface_temperature','sea_level_height_msl',
                 'wave_steepness','dist_to_station_km'], ['has_weather'], []),
    'Hazard': (['n_active_alerts','n_upcoming_alerts','dist_to_active_alert_km','max_active_severity','hours_to_onset'], [], []),
    'Risk': (['risk_wave','risk_current','risk_alert','risk_level','risk_level_ahead','h30_risk_level','h60_risk_level','risk_trend'],
             ['risk_known','risk_ahead_known','h30_risk_known','h60_risk_known'], []),
}
FULL_SPEC = tuple([c for g in GROUPS.values() for c in g[i]] for i in range(3))
FULL_COLS = sum(FULL_SPEC, [])
GROUP_BY_COL = {c: g for g, spec in GROUPS.items() for c in sum(spec, [])}
DIAGNOSTICS = ['vessel_category','has_weather','wave_height','risk_level','risk_known','has_static','history_bucket_count']
KEYS = ['MMSI','prediction_time']
assert len(FULL_COLS) == len(set(FULL_COLS)) == 66


def clean_transformer(spec):
    nums, bools, cats = spec
    expr = ['*']
    for c in nums + bools:
        x = (f'CASE WHEN `{c}` THEN 1.0 WHEN NOT `{c}` THEN 0.0 ELSE NULL END'
             if c in bools else f'CAST(`{c}` AS DOUBLE)')
        missing = f'(({x}) IS NULL OR isnan(({x})) OR abs(({x})) > 1.7976931348623157E308)'
        expr += [f'CASE WHEN {missing} THEN CAST(NULL AS DOUBLE) ELSE CAST(({x}) AS DOUBLE) END AS `ml_clean_{c}`',
                 f'CASE WHEN {missing} THEN CAST(1 AS DOUBLE) ELSE CAST(0 AS DOUBLE) END AS `ml_missing_{c}`']
    for c in cats:
        expr.append(f"coalesce(CAST(`{c}` AS STRING), '__missing__') AS `ml_cat_{c}`")
    return SQLTransformer(statement='SELECT ' + ', '.join(expr) + ' FROM __THIS__')


def training_spec(train):

    nums, bools, cats = FULL_SPEC
    clean = clean_transformer(FULL_SPEC).transform(train)
    aggs = [F.count('*').alias('_n')] + [F.count('ml_clean_'+c).alias(c) for c in nums+bools] + [F.count(c).alias(c) for c in cats]
    row = clean.agg(*aggs).first().asDict()
    n = row.pop('_n')
    dropped = [c for c in nums+bools if row[c] == 0]
    spec = ([c for c in nums if c not in dropped], [c for c in bools if c not in dropped], list(cats))
    coverage = [dict(feature=c, group=GROUP_BY_COL[c], train_nonmissing=int(row[c]),
                     train_missing_pct=100.0*(n-row[c])/n, used=c not in dropped) for c in FULL_COLS]
    return spec, coverage


def build_preprocessor(spec):
    nums, bools, cats = spec
    inputs = nums+bools
    stages = [clean_transformer(spec)]
    if inputs:
        stages.append(Imputer(strategy='median', inputCols=['ml_clean_'+c for c in inputs], outputCols=['ml_imp_'+c for c in inputs]))
    for c in cats:
        stages.append(StringIndexer(inputCol='ml_cat_'+c, outputCol='ml_idx_'+c, handleInvalid='keep'))
    if cats:
        stages.append(OneHotEncoder(inputCols=['ml_idx_'+c for c in cats], outputCols=['ml_ohe_'+c for c in cats],
                                    handleInvalid='keep', dropLast=False))
    stages.append(VectorAssembler(inputCols=['ml_imp_'+c for c in inputs]+['ml_missing_'+c for c in inputs]+['ml_ohe_'+c for c in cats],
                                  outputCol='features', handleInvalid='error'))
    return Pipeline(stages=stages)


def parameters(algorithm):

    return {
        'logistic_regression': dict(maxIter=50, regParam=0.01, elasticNetParam=0.0, standardization=True, family='binomial'),
        'random_forest': dict(numTrees=30, maxDepth=8, maxBins=32, minInstancesPerNode=5, maxMemoryInMB=64, featureSubsetStrategy='sqrt'),
        'gbt': dict(maxIter=20, maxDepth=4, maxBins=32, minInstancesPerNode=10, stepSize=0.1, maxMemoryInMB=64),
    }[algorithm]


def build_classifier(algorithm, seed):
    kw = dict(labelCol=LABEL, featuresCol='features', **parameters(algorithm))
    if algorithm == 'logistic_regression': return LogisticRegression(**kw)
    if algorithm == 'random_forest': return RandomForestClassifier(seed=seed, **kw)
    if algorithm == 'gbt': return GBTClassifier(seed=seed, **kw)
    raise ValueError(algorithm)


def assemble_pipeline(preprocessor, classifier):
    return PipelineModel(stages=preprocessor.stages + [classifier])


def class_counts(data):
    counts = {int(r[LABEL]): int(r['count']) for r in data.groupBy(LABEL).count().collect()}
    if set(counts) != {0,1}: raise ValueError(f'Both classes required: {counts}')
    return counts


def score_model(classifier, prepared):
    return classifier.transform(prepared).select(*KEYS,*DIAGNOSTICS,
        F.col(LABEL).cast('int').alias('label'), F.col('prediction').cast('int').alias('default_prediction'),
        vector_to_array('probability')[1].alias('score'))


def score_majority(val, counts):
    majority = int(counts[1] > counts[0])
    return val.select(*KEYS,*DIAGNOSTICS,F.col(LABEL).cast('int').alias('label'),
                      F.lit(majority).alias('default_prediction'), F.lit(counts[1]/sum(counts.values())).alias('score'))


def confusion_metrics(tn, fp, fn, tp):
    n = tn+fp+fn+tp
    div = lambda a,b: float(a)/b if b else 0.0
    precision,recall = div(tp,tp+fp),div(tp,tp+fn)
    specificity=div(tn,tn+fp)
    return dict(n=int(n),tn=int(tn),fp=int(fp),fn=int(fn),tp=int(tp),accuracy=div(tn+tp,n),
                precision=precision,recall=recall,specificity=specificity,f1=div(2*precision*recall,precision+recall),
                balanced_accuracy=(recall+specificity)/2.0, predicted_positive_rate=div(tp+fp,n))


def evaluate_default(pred):
    counts={(int(r.label),int(r.default_prediction)):int(r['count']) for r in pred.groupBy('label','default_prediction').count().collect()}
    out=confusion_metrics(*[counts.get(pair,0) for pair in ((0,0),(0,1),(1,0),(1,1))])
    evaluator=BinaryClassificationEvaluator(labelCol='label',rawPredictionCol='score',numBins=0)
    out['roc_auc']=float(evaluator.setMetricName('areaUnderROC').evaluate(pred))
    out['pr_auc']=float(evaluator.setMetricName('areaUnderPR').evaluate(pred))
    out['brier']=float(pred.select(F.avg(F.pow(F.col('score')-F.col('label'),2))).first()[0])
    return out


def threshold_sweep(pred):
    """Compute all thresholds in one distributed aggregation; no model refits."""
    expr=[]
    for i,t in enumerate(THRESHOLDS):
        p=F.col('score')>=F.lit(t)
        for key,cond in [('tn',(F.col('label')==0)&~p),('fp',(F.col('label')==0)&p),
                         ('fn',(F.col('label')==1)&~p),('tp',(F.col('label')==1)&p)]:
            expr.append(F.sum(F.when(cond,1).otherwise(0)).alias(f'{key}_{i}'))
    row=pred.agg(*expr).first().asDict()
    return [dict(confusion_metrics(*[int(row[f'{key}_{i}']) for key in ('tn','fp','fn','tp')]), threshold=t)
            for i,t in enumerate(THRESHOLDS)]


def feature_effects(classifier, prepared):
    attrs=prepared.schema['features'].metadata.get('ml_attr',{}).get('attrs',{})
    names={a['idx']:a.get('name',str(a['idx'])) for group in attrs.values() for a in group}
    if hasattr(classifier,'featureImportances'):
        vals=classifier.featureImportances; kind='tree_importance'
    else:
        vals=classifier.coefficients; kind='lr_coefficient'
    result=[]
    for i,v in enumerate(vals):
        name=names.get(i,str(i)); original=name
        for prefix in ('ml_imp_','ml_missing_','ml_ohe_'):
            if name.startswith(prefix):
                original=name[len(prefix):]; break
        if name.startswith('ml_ohe_'):
            original=next((c for c in FULL_SPEC[2] if original==c or original.startswith(c+'_')),original)
        result.append(dict(vector_index=i,feature=name,source_feature=original,group=GROUP_BY_COL.get(original,'Other'),
                           kind=kind,value=float(v),abs_value=abs(float(v))))
    return result
