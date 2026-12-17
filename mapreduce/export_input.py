"""[TV1] Xuất silver/events thành TSV (session, product_id, event_type) làm đầu vào MapReduce."""
from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.spark import get_spark, setup_logging

if __name__ == "__main__":
    setup_logging()
    cfg = load_config()
    spark = get_spark("mr-export", cfg, hive=False)
    (spark.read.parquet(cfg.lake("silver", "events"))
     .select("user_session", F.col("product_id").cast("string"), "event_type")
     .write.mode("overwrite").option("sep", "\t").csv(cfg.lake("mapreduce", "input")))
