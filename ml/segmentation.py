"""[TV4] Phân khúc khách hàng bằng KMeans trên RFM (bổ sung cho phân khúc theo luật ở gold_customers).

Đặc trưng: log1p(recency_days), log1p(frequency), log1p(monetary) -> StandardScaler.
Chọn k bằng silhouette trên k = 3..7; mô tả từng cụm bằng tâm cụm quy về đơn vị gốc.
"""
from __future__ import annotations

import argparse
import logging

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report, write_table
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.segmentation")
COLS = ["log_recency", "log_frequency", "log_monetary"]


def run(k_min: int, k_max: int) -> dict:
    cfg = load_config()
    spark = get_spark("segmentation", cfg, hive=False)
    rfm = spark.read.parquet(cfg.lake("gold", "customer_rfm"))
    data = (rfm.withColumn("log_recency", F.log1p("recency_days"))
               .withColumn("log_frequency", F.log1p("frequency"))
               .withColumn("log_monetary", F.log1p("monetary")).cache())
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette")
    scores, models = {}, {}
    for k in range(k_min, k_max + 1):
        pipe = Pipeline(stages=[VectorAssembler(inputCols=COLS, outputCol="raw"),
                                StandardScaler(inputCol="raw", outputCol="features", withMean=True),
                                KMeans(k=k, seed=42, featuresCol="features", predictionCol="cluster")])
        models[k] = pipe.fit(data)
        scores[k] = round(evaluator.evaluate(models[k].transform(data)), 4)
        log.info("k=%d silhouette=%.4f", k, scores[k])
    best_k = max(scores, key=scores.get)
    out = models[best_k].transform(data).select("user_key", "recency_days", "frequency", "monetary",
                                                "segment", "cluster")
    write_table(out, cfg.lake("gold", "customer_clusters"))
    profile = (out.groupBy("cluster").agg(
                   F.count("*").alias("customers"), F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
                   F.round(F.avg("frequency"), 2).alias("avg_frequency"),
                   F.round(F.avg("monetary"), 2).alias("avg_monetary"),
                   F.expr("mode(segment)").alias("dominant_rule_segment"))
               .orderBy("cluster"))
    m = {"silhouette_by_k": scores, "best_k": best_k,
         "clusters": [r.asDict() for r in profile.collect()]}
    models[best_k].write().overwrite().save(cfg.model("kmeans_rfm"))
    save_report(spark, cfg, "ml_segmentation", m)
    return m


if __name__ == "__main__":
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--k-min", type=int, default=3)
    ap.add_argument("--k-max", type=int, default=7)
    a = ap.parse_args()
    run(a.k_min, a.k_max)
