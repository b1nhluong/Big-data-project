"""[TV3] Đẩy kết quả batch layer (gold) sang serving layer Cassandra.

  gold/recommendations     -> recs_by_user
  gold/also_viewed         -> also_viewed_by_product
  gold/customer_clusters   -> customer_profile

Ghi Cassandra là upsert theo khoá chính nên chạy lại an toàn (idempotent).
Profile local: chỉ in số dòng sẽ ghi (không có Cassandra).
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.export")

EXPORTS = {
    "recs_by_user": ("recommendations", ["user_key", "rank", "product_id", "score"]),
    "also_viewed_by_product": ("also_viewed", ["product_id", "rank", "other_product_id", "weight"]),
    "customer_profile": ("customer_clusters", ["user_key", "segment", "cluster", "recency_days",
                                               "frequency", "monetary"]),
}


def run() -> dict:
    cfg = load_config()
    spark = get_spark("export-serving", cfg, hive=False)
    m = {}
    for table, (gold, cols) in EXPORTS.items():
        df = spark.read.parquet(cfg.lake("gold", gold)).select(*cols)
        if "recency_days" in cols:
            df = df.withColumn("recency_days", F.col("recency_days").cast("int"))
        m[table] = df.count()
        if cfg.get("sink_mode") == "k8s":
            (df.write.format("org.apache.spark.sql.cassandra")
               .options(keyspace=cfg.cassandra_keyspace, table=table)
               .option("spark.cassandra.output.consistency.level", "LOCAL_QUORUM")
               .mode("append").save())
        log.info("%s: %s dòng", table, m[table])
    save_report(spark, cfg, "export_serving", m)
    return m


if __name__ == "__main__":
    setup_logging()
    argparse.ArgumentParser().parse_args()
    run()
