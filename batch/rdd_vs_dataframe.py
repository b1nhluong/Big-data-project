"""[TV2] Cùng một bài toán viết bằng RDD và DataFrame (slide chương 7).

Bài toán: doanh thu và số đơn theo brand.
  - RDD: map -> filter -> reduceByKey (không có Catalyst, dữ liệu Python được pickle)
  - DataFrame: groupBy().agg() (Catalyst tối ưu, Tungsten, chạy trong JVM)
In ra lineage (toDebugString) của RDD để minh hoạ khả năng phục hồi theo lineage.
"""
from __future__ import annotations

import logging
import time

from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.rdd_vs_df")


def run() -> dict:
    cfg = load_config()
    spark = get_spark("rdd-vs-dataframe", cfg, hive=False)
    events = spark.read.parquet(cfg.lake("silver", "events")).select("event_type", "brand", "price")

    t0 = time.perf_counter()
    rdd = (events.rdd
           .filter(lambda r: r.event_type == "purchase")
           .map(lambda r: (r.brand or "unknown", (r.price, 1)))
           .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))
    rdd_result = dict(rdd.collect())
    rdd_s = time.perf_counter() - t0
    lineage = rdd.toDebugString().decode("utf-8")

    t0 = time.perf_counter()
    df_result = {r["brand"]: (r["revenue"], r["orders"]) for r in
                 events.filter(F.col("event_type") == "purchase")
                 .groupBy(F.coalesce("brand", F.lit("unknown")).alias("brand"))
                 .agg(F.sum("price").alias("revenue"), F.count("*").alias("orders")).collect()}
    df_s = time.perf_counter() - t0

    same = all(abs(rdd_result[k][0] - df_result[k][0]) < 1e-6 and rdd_result[k][1] == df_result[k][1]
               for k in df_result)
    out = {"rdd_seconds": round(rdd_s, 3), "dataframe_seconds": round(df_s, 3),
           "speedup": round(rdd_s / df_s, 2) if df_s else None, "results_match": same,
           "brands": len(df_result), "rdd_lineage": lineage.splitlines()}
    save_report(spark, cfg, "rdd_vs_dataframe", out)
    return out


if __name__ == "__main__":
    setup_logging()
    run()
