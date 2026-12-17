"""[TV3] Sản phẩm "đang hot": cửa sổ trượt 10 phút, trượt mỗi 1 phút.

Điểm = tổng trọng số sự kiện (view 1, cart 3, purchase 5, remove -1).
Mỗi micro-batch lấy cửa sổ mới nhất, chọn top-K và ghi:
  * Redis ZSET  trending:latest   (API/trang chủ đọc, O(log n))
  * Cassandra   trending_by_window (lịch sử, dashboard)

    spark-submit streaming/trending.py --source kafka --trigger "30 seconds"
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from shoppulse.config import Config, load_config
from shoppulse.quality import is_valid
from shoppulse.spark import get_spark, setup_logging
from streaming.common import add_common_args, apply_trigger, read_events, run_query
from streaming.metrics import install
from streaming.sinks import make_sink, redis_client, write_topk_redis

log = logging.getLogger("shoppulse.trending")


def weight_expr(cfg: Config):
    w = cfg.event_weights
    expr = F.lit(0.0)
    for etype, weight in w.items():
        expr = F.when(F.col("event_type") == etype, F.lit(float(weight))).otherwise(expr)
    return expr


def transform(events: DataFrame, cfg: Config) -> DataFrame:
    return (events.withWatermark("event_ts", cfg.watermark_delay)
            .dropDuplicatesWithinWatermark(["event_id"])
            .filter(is_valid())
            .withColumn("weight", weight_expr(cfg))
            .groupBy(F.window("event_ts", cfg.trending_window, cfg.trending_slide).alias("w"), "product_id")
            .agg(F.sum("weight").alias("score"), F.count(F.when(F.col("event_type") == "view", 1)).alias("views"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "product_id", "score", "views"))


def top_k_latest(batch: DataFrame, k: int) -> DataFrame:
    latest = batch.agg(F.max("window_end")).first()[0]
    rank_w = Window.orderBy(F.desc("score"), "product_id")
    return (batch.filter(F.col("window_end") == F.lit(latest))
                 .withColumn("rank", F.row_number().over(rank_w)).filter(F.col("rank") <= k)
                 .withColumn("day", F.to_date("window_end")))


def make_writer(cfg: Config):
    sink = make_sink(cfg, "trending")
    k = int(cfg.trending_top_k)
    use_redis = cfg.get("sink_mode") == "k8s"

    def write(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        top = top_k_latest(batch, k).cache()
        sink.write(top, batch_id)
        if use_redis:
            rows = [(str(r["product_id"]), float(r["score"])) for r in top.collect()]
            write_topk_redis(redis_client(cfg), "trending:latest", rows)
        top.unpersist()
    return write


def build(spark, cfg, args):
    events = read_events(spark, cfg, args.source, args.format, args.max_per_trigger,
                         max_files_per_trigger=args.max_files_per_trigger,
                         group_id="shoppulse-trending")
    writer = (transform(events, cfg).writeStream.queryName("trending").outputMode("update")
              .option("checkpointLocation", cfg.checkpoint("trending"))
              .foreachBatch(make_writer(cfg)))
    return apply_trigger(writer, args)


def main() -> None:
    setup_logging()
    args = add_common_args(argparse.ArgumentParser()).parse_args()
    cfg = load_config()
    spark = get_spark("trending", cfg, hive=False)
    install(spark, cfg.get("metrics_port"))
    run_query(spark, build(spark, cfg, args))


if __name__ == "__main__":
    main()
