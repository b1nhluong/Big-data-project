"""[TV4] Thống kê trên dữ liệu lớn: tương quan, phân vị xấp xỉ, kiểm định chi-square.

  * Correlation.corr (Pearson & Spearman) giữa các đặc trưng phiên
  * approxQuantile (thuật toán Greenwald-Khanna, sai số tương đối 1%) cho giá và thời lượng phiên
  * ChiSquareTest: tỉ lệ chuyển đổi có phụ thuộc khung giờ không? (H0: độc lập)
  * describe()/summary() cho báo cáo EDA
"""
from __future__ import annotations

import argparse
import logging

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import ChiSquareTest, Correlation
from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.stats")
CORR_COLS = ["n_views", "n_carts", "n_products", "duration_s", "avg_view_price", "label"]


def run() -> dict:
    cfg = load_config()
    spark = get_spark("stats", cfg, hive=False)
    events = spark.read.parquet(cfg.lake("silver", "events"))
    sessions = spark.read.parquet(cfg.lake("gold", "session_features"))
    m: dict = {}
    vec = VectorAssembler(inputCols=CORR_COLS, outputCol="v", handleInvalid="skip") \
        .transform(sessions.select(*[F.col(c).cast("double") for c in CORR_COLS]))
    for method in ("pearson", "spearman"):
        mat = Correlation.corr(vec, "v", method).first()[0].toArray()
        m[f"corr_{method}_with_label"] = {c: round(float(mat[i][-1]), 4) for i, c in enumerate(CORR_COLS[:-1])}
    m["price_quantiles"] = dict(zip(["p50", "p90", "p99"], events.filter("event_type = 'purchase'")
                                    .approxQuantile("price", [0.5, 0.9, 0.99], 0.01)))
    m["session_duration_quantiles_s"] = dict(zip(["p50", "p90", "p99"],
                                                 sessions.approxQuantile("duration_s", [0.5, 0.9, 0.99], 0.01)))
    band = (sessions.withColumn("hour_band", F.when(F.col("hour") < 6, 0.0).when(F.col("hour") < 12, 1.0)
                                .when(F.col("hour") < 18, 2.0).otherwise(3.0))
            .withColumn("label_d", F.col("label").cast("double")))
    chi_in = VectorAssembler(inputCols=["hour_band"], outputCol="features").transform(band)
    chi = ChiSquareTest.test(chi_in, "features", "label_d").first()
    m["chi_square_hour_band_vs_purchase"] = {
        "statistic": round(float(chi.statistics[0]), 3), "p_value": float(chi.pValues[0]),
        "dof": int(chi.degreesOfFreedom[0]),
        "conclusion": "phụ thuộc (bác bỏ H0, α=0.05)" if chi.pValues[0] < 0.05 else "không đủ bằng chứng bác bỏ H0"}
    m["conversion_by_hour_band"] = {str(int(r["hour_band"])): round(r["cr"], 4) for r in
                                    band.groupBy("hour_band").agg(F.avg("label_d").alias("cr")).collect()}
    m["summary_price"] = {r["summary"]: r["price"] for r in events.select("price").summary().collect()}
    save_report(spark, cfg, "ml_stats", m)
    return m


if __name__ == "__main__":
    setup_logging()
    argparse.ArgumentParser().parse_args()
    run()
