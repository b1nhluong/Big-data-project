"""[TV4] Dự đoán phiên đang diễn ra có mua hay không (Spark ML Pipeline — slide chương 10).

Pipeline = [StringIndexer(entry_cat) -> OneHotEncoder -> VectorAssembler -> GBTClassifier]
  * StringIndexer, OneHotEncoder, GBTClassifier là Estimator (fit -> Transformer)
  * VectorAssembler là Transformer
  * Pipeline.fit() -> PipelineModel, lưu lên HDFS, streaming/sessions.py nạp để chấm điểm
Chia train/test THEO THỜI GIAN (20% ngày cuối làm test) — đúng cách dùng thực tế,
tránh rò rỉ tương lai. So sánh với baseline Logistic Regression.
"""
from __future__ import annotations

import argparse
import logging

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.features import CATEGORICAL_FEATURES, LABEL, NUMERIC_FEATURES, session_features
from shoppulse.config import load_config
from shoppulse.io import save_report, timer, write_table
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.propensity")


def time_split(df: DataFrame, test_fraction: float = 0.2) -> tuple[DataFrame, DataFrame]:
    days = sorted(r[0] for r in df.select("session_date").distinct().collect())
    cut = days[max(1, int(len(days) * (1 - test_fraction))) - 1]
    return df.filter(F.col("session_date") <= cut), df.filter(F.col("session_date") > cut)


def build_pipeline(model: str = "gbt") -> Pipeline:
    stages = [
        StringIndexer(inputCol="entry_cat", outputCol="entry_cat_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["entry_cat_idx"], outputCols=["entry_cat_oh"]),
        VectorAssembler(inputCols=NUMERIC_FEATURES + ["entry_cat_oh"], outputCol="raw_features",
                        handleInvalid="keep"),
    ]
    if model == "logreg":
        stages += [StandardScaler(inputCol="raw_features", outputCol="features"),
                   LogisticRegression(featuresCol="features", labelCol=LABEL, maxIter=50,
                                      regParam=0.01, weightCol="weight")]
    else:
        stages += [GBTClassifier(featuresCol="raw_features", labelCol=LABEL, maxIter=40, maxDepth=5,
                                 stepSize=0.1, seed=42, weightCol="weight")]
    return Pipeline(stages=stages)


def add_class_weight(df: DataFrame) -> DataFrame:
    """Lớp 'mua' hiếm (~5%) -> trọng số nghịch tần suất để mô hình không bỏ qua lớp dương."""
    pos = df.filter(F.col(LABEL) == 1).count()
    ratio = (df.count() - pos) / max(pos, 1)
    return df.withColumn("weight", F.when(F.col(LABEL) == 1, F.lit(ratio)).otherwise(F.lit(1.0)))


def evaluate(pred: DataFrame) -> dict:
    roc = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC").evaluate(pred)
    pr = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR").evaluate(pred)
    counts = {(r[LABEL], r["prediction"]): r["count"] for r in
              pred.groupBy(LABEL, "prediction").count().collect()}
    tp, fp = counts.get((1, 1.0), 0), counts.get((0, 1.0), 0)
    fn = counts.get((1, 0.0), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return {"auc_roc": round(roc, 4), "auc_pr": round(pr, 4), "precision": round(precision, 4),
            "recall": round(recall, 4), "positives_in_test": tp + fn}


def run() -> dict:
    cfg = load_config()
    spark = get_spark("purchase-propensity", cfg, hive=False)
    events = spark.read.parquet(cfg.lake("silver", "events"))
    feats = session_features(events).filter(F.col("n_views") + F.col("n_carts") > 0)
    for c in NUMERIC_FEATURES:
        feats = feats.withColumn(c, F.col(c).cast("double"))
    feats = feats.cache()
    write_table(feats, cfg.lake("gold", "session_features"), partition_by=["session_date"])
    train, test = time_split(feats)
    train = add_class_weight(train)
    m: dict = {"train_sessions": train.count(), "test_sessions": test.count(),
               "positive_rate": round(feats.agg(F.avg(LABEL)).first()[0], 4),
               "features": NUMERIC_FEATURES + CATEGORICAL_FEATURES}
    models = {}
    for name in ("logreg", "gbt"):
        with timer(m, f"{name}_train_s"):
            models[name] = build_pipeline(name).fit(train)
        m[name] = evaluate(models[name].transform(test))
        log.info("%s: %s", name, m[name])
    gbt_stage = models["gbt"].stages[-1]
    names = NUMERIC_FEATURES + [f"entry_cat_{i}" for i in range(len(gbt_stage.featureImportances) - len(NUMERIC_FEATURES))]
    m["gbt_feature_importance"] = dict(sorted(
        {n: round(float(v), 4) for n, v in zip(names, gbt_stage.featureImportances.toArray())}.items(),
        key=lambda kv: -kv[1])[:10])
    best = max(("logreg", "gbt"), key=lambda k: m[k]["auc_pr"])
    m["selected_model"] = best
    models[best].write().overwrite().save(cfg.model("propensity"))
    feats.unpersist()
    save_report(spark, cfg, "ml_propensity", m)
    return m


if __name__ == "__main__":
    setup_logging()
    argparse.ArgumentParser().parse_args()
    run()
