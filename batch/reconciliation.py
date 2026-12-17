"""[TV3] Đối soát Lambda: speed layer (KPI từng phút) so với batch layer (sự thật từ silver).

Speed layer nhanh nhưng có thể lệch: sự kiện đến trễ hơn watermark bị loại, job
restart... Batch tính lại toàn bộ nên là "sự thật". Job này đo độ lệch trên CÙNG
khoảng thời gian mà speed layer đã phủ, theo (ngày, danh mục):

  abs_diff_revenue, rel_diff_revenue, diff_views, diff_purchases

Kết quả: gold/reconciliation + báo cáo JSON (số liệu cho lessons learned #3 và #11).
Chạy mỗi đêm sau silver (Airflow) — dashboard hiển thị % sai lệch theo ngày.
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shoppulse.config import Config, load_config
from shoppulse.io import save_report, write_table
from shoppulse.spark import get_spark, setup_logging
from streaming.sinks import read_latest

log = logging.getLogger("shoppulse.reconciliation")


def read_speed(spark: SparkSession, cfg: Config) -> DataFrame:
    if cfg.get("sink_mode") == "k8s":
        return (spark.read.format("org.apache.spark.sql.cassandra")
                .options(keyspace=cfg.cassandra_keyspace, table="kpi_minute").load())
    return read_latest(spark, cfg.lake("serving", "kpi_minute"), ["day", "cat_l1", "window_start"])


def reconcile(speed: DataFrame, silver: DataFrame) -> tuple[DataFrame, dict]:
    # Bỏ cửa sổ cuối cùng: nó có thể chưa đủ dữ liệu (luồng dừng giữa phút)
    bounds = speed.agg(F.min("window_start").alias("lo"), F.max("window_start").alias("hi")).first()
    speed = speed.filter(F.col("window_start") < bounds["hi"])
    batch = (silver.filter((F.col("event_ts") >= bounds["lo"]) & (F.col("event_ts") < bounds["hi"]))
             .groupBy(F.col("event_date").alias("day"), "cat_l1").agg(
                 F.count(F.when(F.col("event_type") == "view", 1)).alias("b_views"),
                 F.count(F.when(F.col("event_type") == "purchase", 1)).alias("b_purchases"),
                 F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("b_revenue")))
    fast = speed.groupBy("day", "cat_l1").agg(
        F.sum("views").alias("s_views"), F.sum("purchases").alias("s_purchases"),
        F.round(F.sum("revenue"), 2).alias("s_revenue"))
    joined = (batch.join(fast, ["day", "cat_l1"], "full_outer").na.fill(0)
              .withColumn("diff_views", F.col("s_views") - F.col("b_views"))
              .withColumn("diff_purchases", F.col("s_purchases") - F.col("b_purchases"))
              .withColumn("abs_diff_revenue", F.round(F.abs(F.col("s_revenue") - F.col("b_revenue")), 2))
              .withColumn("rel_diff_revenue", F.round(F.col("abs_diff_revenue") / F.greatest(F.col("b_revenue"), F.lit(1e-9)), 6))
              .withColumn("checked_at", F.current_timestamp()))
    tot = joined.agg(*[F.sum(c).alias(c) for c in
                       ["b_views", "s_views", "b_purchases", "s_purchases", "b_revenue", "s_revenue"]]).first()
    summary = {k: (round(v, 2) if isinstance(v, float) else v) for k, v in tot.asDict().items()}
    summary.update({
        "range_start": str(bounds["lo"]), "range_end": str(bounds["hi"]),
        "views_match_pct": round(100 * min(tot["s_views"], tot["b_views"]) / max(tot["b_views"], 1), 4),
        "purchases_match_pct": round(100 * min(tot["s_purchases"], tot["b_purchases"]) / max(tot["b_purchases"], 1), 4),
        "revenue_rel_error_pct": round(100 * abs(tot["s_revenue"] - tot["b_revenue"]) / max(tot["b_revenue"], 1e-9), 4),
    })
    return joined, summary


def run() -> dict:
    cfg = load_config()
    spark = get_spark("reconciliation", cfg, hive=False)
    speed = read_speed(spark, cfg)
    if speed.isEmpty():
        log.warning("Speed layer chưa có dữ liệu")
        return {}
    silver = spark.read.parquet(cfg.lake("silver", "events"))
    detail, summary = reconcile(speed, silver)
    write_table(detail, cfg.lake("gold", "reconciliation"))
    save_report(spark, cfg, "reconciliation", summary)
    log.info("Đối soát: %s", summary)
    return summary


if __name__ == "__main__":
    setup_logging()
    argparse.ArgumentParser().parse_args()
    run()
