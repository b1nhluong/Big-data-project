"""[TV1] Đối chiếu kết quả MapReduce với Spark (gold/coview_pairs) và ghi báo cáo thời gian.

    python -m mapreduce.compare --mr-output data/lake/mapreduce/output_local/pairs.tsv --mr-seconds 12.3
"""
import argparse
import glob
import os

from pyspark.sql import functions as F

from batch.gold_products import coview_pairs
from shoppulse.config import load_config
from shoppulse.io import save_report, timer
from shoppulse.spark import get_spark, setup_logging

if __name__ == "__main__":
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--mr-output", required=True)
    ap.add_argument("--mr-seconds", type=float, required=True)
    ap.add_argument("--min-support", type=int, default=2)
    a = ap.parse_args()
    cfg = load_config()
    spark = get_spark("mr-compare", cfg, hive=False)
    m = {"mapreduce_seconds": a.mr_seconds}
    with timer(m, "spark_seconds"):
        sp = coview_pairs(spark.read.parquet(cfg.lake("silver", "events")), min_support=a.min_support)
        sp = sp.cache()
        m["spark_pairs"] = sp.count()
    paths = a.mr_output if "://" in a.mr_output or not os.path.isdir(a.mr_output) else ",".join(glob.glob(a.mr_output + "/part-*"))
    mr = (spark.read.option("sep", "\t").csv(paths.split(",")).toDF("pair", "sessions")
          .withColumn("product_a", F.split("pair", ",")[0].cast("long"))
          .withColumn("product_b", F.split("pair", ",")[1].cast("long"))
          .withColumn("sessions", F.col("sessions").cast("long")).drop("pair"))
    m["mapreduce_pairs"] = mr.count()
    diff = mr.join(sp, ["product_a", "product_b"], "full_outer").filter(
        F.coalesce(mr.sessions, F.lit(-1)) != F.coalesce(sp.sessions, F.lit(-1))).count()
    m["mismatched_pairs"] = diff
    m["speedup_spark_vs_mr"] = round(a.mr_seconds / m["spark_seconds"], 2)
    save_report(spark, cfg, "mapreduce_vs_spark", m)
    print(m)
