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


def read_speed(spark: SparkSession, cfg: Config, sink_mode: str | None = None) -> DataFrame:
    mode = sink_mode or cfg.get("sink_mode")
    if mode == "k8s":
        return (spark.read.format("org.apache.spark.sql.cassandra")
                .options(keyspace=cfg.cassandra_keyspace, table="kpi_minute").load())
    return read_latest(spark, cfg.lake("serving", "kpi_minute"), ["day", "cat_l1", "window_start"])


def reconcile(speed: DataFrame, silver: DataFrame, *, drop_last_window: bool = True) -> tuple[DataFrame, dict]:
    """Đối soát theo từng khóa (day, cat_l1, window_start) ở mức cửa sổ 1 phút UTC.

    Không gom tổng theo ngày trước khi so để tránh lỗi hai phút lệch ngược dấu
    (ví dụ batch [1, 1] vs stream [0, 2]) tự triệt tiêu thành 100%.
    """
    bounds = speed.agg(F.min("window_start").alias("lo"), F.max("window_start").alias("hi")).first()
    if drop_last_window:
        # Bỏ cửa sổ cuối cùng: nó có thể chưa đủ dữ liệu (luồng dừng giữa phút)
        speed_win = speed.filter(F.col("window_start") < bounds["hi"])
        silver_win = silver.filter((F.col("event_ts") >= bounds["lo"]) & (F.col("event_ts") < bounds["hi"]))
    else:
        hi_end = bounds["hi"]
        speed_win = speed
        silver_win = silver.filter(
            (F.col("event_ts") >= bounds["lo"])
            & (F.col("event_ts") < F.expr(f"timestamp('{hi_end}') + INTERVAL 1 MINUTE"))
        )

    batch = (silver_win
             .groupBy(F.window("event_ts", "1 minute").alias("w"), "cat_l1")
             .agg(
                 F.count(F.when(F.col("event_type") == "view", 1)).alias("b_views"),
                 F.count(F.when(F.col("event_type") == "cart", 1)).alias("b_carts"),
                 F.count(F.when(F.col("event_type") == "purchase", 1)).alias("b_purchases"),
                 F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)), 2).alias("b_revenue"),
             )
             .select(F.to_date(F.col("w.start")).alias("day"), "cat_l1",
                     F.col("w.start").alias("window_start"),
                     "b_views", "b_carts", "b_purchases", "b_revenue",
                     F.lit(1).alias("_in_batch")))

    has_carts = "carts" in speed_win.columns
    fast_aggs = [
        F.sum("views").alias("s_views"),
        (F.sum("carts") if has_carts else F.lit(0)).alias("s_carts"),
        F.sum("purchases").alias("s_purchases"),
        F.round(F.sum("revenue"), 2).alias("s_revenue"),
    ]
    fast = (speed_win.groupBy("day", "cat_l1", "window_start")
            .agg(*fast_aggs)
            .withColumn("_in_speed", F.lit(1)))

    joined = (batch.join(fast, ["day", "cat_l1", "window_start"], "full_outer")
              .na.fill(0, ["b_views", "b_carts", "b_purchases", "b_revenue",
                           "s_views", "s_carts", "s_purchases", "s_revenue",
                           "_in_batch", "_in_speed"])
              .withColumn("diff_views", F.col("s_views") - F.col("b_views"))
              .withColumn("diff_carts", F.col("s_carts") - F.col("b_carts"))
              .withColumn("diff_purchases", F.col("s_purchases") - F.col("b_purchases"))
              .withColumn("abs_diff_views", F.abs(F.col("diff_views")))
              .withColumn("abs_diff_carts", F.abs(F.col("diff_carts")))
              .withColumn("abs_diff_purchases", F.abs(F.col("diff_purchases")))
              .withColumn("abs_diff_revenue", F.round(F.abs(F.col("s_revenue") - F.col("b_revenue")), 2))
              .withColumn("rel_diff_revenue", F.round(F.col("abs_diff_revenue") / F.greatest(F.col("b_revenue"), F.lit(1e-9)), 6))
              .withColumn(
                  "key_matched",
                  (F.col("diff_views") == 0)
                  & (F.col("diff_carts") == 0)
                  & (F.col("diff_purchases") == 0)
                  & (F.col("abs_diff_revenue") == 0.0),
              )
              .withColumn("checked_at", F.current_timestamp()))

    tot = joined.agg(
        *[F.sum(c).alias(c) for c in [
            "b_views", "s_views", "b_carts", "s_carts", "b_purchases", "s_purchases",
            "b_revenue", "s_revenue", "abs_diff_views", "abs_diff_carts",
            "abs_diff_purchases", "abs_diff_revenue",
        ]],
        F.count("*").alias("total_keys"),
        F.sum(F.when(F.col("key_matched"), 1).otherwise(0)).alias("exact_match_keys"),
        F.sum(F.when((F.col("_in_batch") == 1) & (F.col("_in_speed") == 0), 1).otherwise(0)).alias("missing_in_speed_keys"),
        F.sum(F.when((F.col("_in_batch") == 0) & (F.col("_in_speed") == 1), 1).otherwise(0)).alias("extra_in_speed_keys"),
    ).first()
    d = {k: (round(v, 2) if isinstance(v, float) else (v or 0)) for k, v in tot.asDict().items()}
    mismatched = int(d["total_keys"]) - int(d["exact_match_keys"])
    summary = {
        "b_views": d["b_views"],
        "s_views": d["s_views"],
        "b_carts": d["b_carts"],
        "s_carts": d["s_carts"],
        "b_purchases": d["b_purchases"],
        "s_purchases": d["s_purchases"],
        "b_revenue": d["b_revenue"],
        "s_revenue": d["s_revenue"],
        "abs_diff_views_sum": d["abs_diff_views"],
        "abs_diff_carts_sum": d["abs_diff_carts"],
        "abs_diff_purchases_sum": d["abs_diff_purchases"],
        "abs_diff_revenue_sum": d["abs_diff_revenue"],
        "total_keys": int(d["total_keys"]),
        "exact_match_keys": int(d["exact_match_keys"]),
        "mismatched_keys": mismatched,
        "missing_in_speed_keys": int(d["missing_in_speed_keys"]),
        "extra_in_speed_keys": int(d["extra_in_speed_keys"]),
        "key_exact_match_pct": round(100 * d["exact_match_keys"] / max(d["total_keys"], 1), 4),
        "all_keys_matched": mismatched == 0 and int(d["total_keys"]) > 0,
        "drop_last_window": drop_last_window,
        "range_start": str(bounds["lo"]),
        "range_end": str(bounds["hi"]),
        "views_match_pct": round(100 * max(d["b_views"] - d["abs_diff_views"], 0) / max(d["b_views"], 1), 4),
        "purchases_match_pct": round(100 * max(d["b_purchases"] - d["abs_diff_purchases"], 0) / max(d["b_purchases"], 1), 4),
        "revenue_rel_error_pct": round(100 * d["abs_diff_revenue"] / max(d["b_revenue"], 1e-9), 4),
    }
    return joined.drop("_in_batch", "_in_speed"), summary


def run(sink_mode: str | None = None, include_last_window: bool = False) -> dict:
    cfg = load_config()
    spark = get_spark("reconciliation", cfg, hive=False)
    speed = read_speed(spark, cfg, sink_mode=sink_mode)
    if speed.isEmpty():
        log.warning("Speed layer chưa có dữ liệu")
        return {}
    silver = spark.read.parquet(cfg.lake("silver", "events"))
    detail, summary = reconcile(speed, silver, drop_last_window=not include_last_window)
    write_table(detail, cfg.lake("gold", "reconciliation"))
    save_report(spark, cfg, "reconciliation", summary)
    log.info("Đối soát theo phút: %s", summary)
    return summary


if __name__ == "__main__":
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink-mode", choices=["local", "k8s"], default=None)
    ap.add_argument("--include-last-window", action="store_true",
                    help="đối soát cả cửa sổ cuối (dùng cho smoke/replay đã kết thúc hẳn)")
    args = ap.parse_args()
    run(sink_mode=args.sink_mode, include_last_window=args.include_last_window)
