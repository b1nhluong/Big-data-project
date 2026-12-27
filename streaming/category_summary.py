"""[TV3] Bảng tổng hợp lũy kế theo danh mục — minh hoạ outputMode("complete").

Structured Streaming hỗ trợ 3 output mode:
  * append   -> streaming/bronze_sink.py   (chỉ ghi dòng mới, không tổng hợp),
                streaming/trending.py      (phát mỗi cửa sổ một lần, khi đã đóng)
  * update   -> streaming/kpi_minute.py, sessions.py (chỉ phát nhóm đổi)
  * complete -> file này: phát TOÀN BỘ bảng kết quả mỗi micro-batch.

Complete mode chỉ phù hợp khi số nhóm bị chặn và nhỏ (~14 danh mục cấp 1),
vì toàn bộ bảng kết quả được giữ trong state và ghi lại ở mỗi trigger.

    spark-submit streaming/category_summary.py --source kafka --trigger "30 seconds"
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shoppulse.config import Config, load_config
from shoppulse.quality import is_valid
from shoppulse.spark import get_spark, setup_logging
from streaming.common import add_common_args, apply_trigger, read_events, run_query
from streaming.kpi_minute import category_lookup
from streaming.metrics import install
from streaming.sinks import make_sink

log = logging.getLogger("shoppulse.category_summary")


def transform(events: DataFrame, dim: DataFrame | None) -> DataFrame:
    valid = events.filter(is_valid())
    fallback = F.coalesce(F.split(F.lower(F.col("category_code")), r"\.").getItem(0), F.lit("unknown"))
    if dim is not None:
        enriched = valid.join(F.broadcast(dim), "product_id", "left") \
                        .withColumn("cat_l1", F.coalesce("dim_cat_l1", fallback))
    else:
        enriched = valid.withColumn("cat_l1", fallback)
    is_ = lambda t: F.col("event_type") == t
    return (enriched.groupBy("cat_l1").agg(
                F.count(F.when(is_("view"), 1)).alias("views"),
                F.count(F.when(is_("cart"), 1)).alias("carts"),
                F.count(F.when(is_("purchase"), 1)).alias("purchases"),
                F.round(F.sum(F.when(is_("purchase"), F.col("price")).otherwise(0.0)), 2).alias("revenue"))
            .withColumn("conversion_rate",
                        F.round(F.col("purchases") / F.greatest(F.col("views"), F.lit(1)), 4))
            .withColumn("updated_at", F.current_timestamp()))


def build(spark, cfg: Config, args):
    events = read_events(spark, cfg, args.source, args.format, args.max_per_trigger,
                         max_files_per_trigger=args.max_files_per_trigger,
                         group_id="shoppulse-category-summary")
    result = transform(events, category_lookup(spark, cfg))
    sink = make_sink(cfg, "category_summary")
    writer = (result.writeStream.queryName("category_summary").outputMode("complete")
              .option("checkpointLocation", cfg.checkpoint("category_summary"))
              .foreachBatch(sink.write))
    return apply_trigger(writer, args)


def main() -> None:
    setup_logging()
    args = add_common_args(argparse.ArgumentParser()).parse_args()
    cfg = load_config()
    spark = get_spark("category-summary", cfg, hive=False)
    install(spark, cfg.get("metrics_port"))
    run_query(spark, build(spark, cfg, args))


if __name__ == "__main__":
    main()
