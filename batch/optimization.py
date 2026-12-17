"""[TV2] Bộ thí nghiệm tối ưu hiệu năng Spark — sinh số liệu cho báo cáo & lessons learned.

Mỗi thí nghiệm chạy các biến thể trên cùng dữ liệu, đo thời gian bằng sink "noop"
(ép thực thi toàn bộ mà không tốn I/O ghi) và lưu execution plan vào docs/plans/.

  udf         Python UDF vs pandas UDF vs biểu thức native
  join        sort-merge join vs broadcast join vs bucketed join (không shuffle)
  multi_join  tối ưu nhiều join (3 bảng: events × user_features × dim_product) + CBO
  pruning     đọc 1 ngày trên bảng có partition vs không partition
  cache       không cache vs MEMORY_ONLY vs MEMORY_AND_DISK vs DISK_ONLY
  skew        join lệch khoá: AQE tắt vs AQE skew join vs salting thủ công
  aqe         truy vấn tổng hợp với AQE tắt/bật

    spark-submit batch/optimization.py --experiments join,pruning --repeat 3
"""
from __future__ import annotations

import argparse
import logging
import re
import statistics
import time
from collections.abc import Callable

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shoppulse.config import REPO_ROOT, Config, load_config
from shoppulse.io import save_report, save_text_report
from shoppulse.spark import get_spark, setup_logging
from shoppulse.udfs import price_bucket, price_bucket_rowwise

log = logging.getLogger("shoppulse.optimization")
PLAN_DIR = REPO_ROOT / "docs" / "plans"


def run_noop(df: DataFrame) -> None:
    df.write.format("noop").mode("overwrite").save()


def measure(fn: Callable[[], None], repeat: int) -> dict:
    times = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return {"median_s": round(statistics.median(times), 3), "runs": [round(t, 3) for t in times]}


def plan_text(df: DataFrame) -> str:
    return df._jdf.queryExecution().executedPlan().toString()  # type: ignore[attr-defined]


def save_plan(name: str, df: DataFrame) -> dict:
    text = df._sc._jvm.PythonSQLUtils.explainString(  # type: ignore[attr-defined]
        df._jdf.queryExecution(), "formatted")
    save_text_report(df.sparkSession, load_config(), f"{name}.txt", text, PLAN_DIR)
    plan = plan_text(df)
    return {"exchanges": len(re.findall(r"Exchange", plan)),
            "join": (re.findall(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin)", plan) or ["none"])[0]}


# ---------------------------------------------------------------- experiments
def exp_udf(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    native = F.when(F.col("price") <= 0, "invalid")
    for edge, label in [(10, "<10"), (50, "10-50"), (100, "50-100"), (300, "100-300"), (1000, "300-1000")]:
        native = native.when(F.col("price") < edge, label)
    native = native.otherwise(">=1000")
    variants = {
        "python_udf": events.select(price_bucket_rowwise("price").alias("b")),
        "pandas_udf": events.select(price_bucket("price").alias("b")),
        "native_expr": events.select(native.alias("b")),
    }
    return {k: measure(lambda d=v: run_noop(d.groupBy("b").count()), repeat) for k, v in variants.items()}


def exp_join(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    users = spark.read.parquet(cfg.lake("gold", "user_features"))
    out: dict = {}

    def agg(df: DataFrame) -> DataFrame:
        return df.groupBy("u_fav_cat").agg(F.count("*").alias("n"), F.avg("u_conversion"))

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    smj = agg(events.join(users, "user_key"))
    out["sort_merge"] = {**measure(lambda: run_noop(smj), repeat), **save_plan("join_sort_merge", smj)}

    bhj = agg(events.join(F.broadcast(users), "user_key"))
    out["broadcast"] = {**measure(lambda: run_noop(bhj), repeat), **save_plan("join_broadcast", bhj)}

    # Bucketing: ghi 2 bảng cùng số bucket theo khoá join -> join không cần shuffle
    buckets = int(cfg.get("shuffle_partitions", 8))
    spark.sql("DROP TABLE IF EXISTS bench_events_bucketed")
    spark.sql("DROP TABLE IF EXISTS bench_users_bucketed")
    (events.write.mode("overwrite").bucketBy(buckets, "user_key").sortBy("user_key")
           .saveAsTable("bench_events_bucketed"))
    (users.write.mode("overwrite").bucketBy(buckets, "user_key").sortBy("user_key")
          .saveAsTable("bench_users_bucketed"))
    bkt = agg(spark.table("bench_events_bucketed").join(spark.table("bench_users_bucketed"), "user_key"))
    out["bucketed"] = {**measure(lambda: run_noop(bkt), repeat), **save_plan("join_bucketed", bkt)}
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    return out


def exp_pruning(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    flat_path = cfg.lake("bench", "events_unpartitioned")
    events.drop("event_date").withColumn("event_date", F.to_date("event_ts")) \
          .write.mode("overwrite").parquet(flat_path)
    day = events.select(F.min("event_date")).first()[0]
    part = spark.read.parquet(cfg.lake("silver", "events")).filter(F.col("event_date") == day)
    flat = spark.read.parquet(flat_path).filter(F.col("event_date") == day)
    return {
        "day": str(day),
        "partitioned": {**measure(lambda: run_noop(part.groupBy("event_type").count()), repeat),
                        "partition_filters": "PartitionFilters: [" in plan_text(part)
                        or "PartitionFilters" in plan_text(part)},
        "unpartitioned": measure(lambda: run_noop(flat.groupBy("event_type").count()), repeat),
    }


def exp_cache(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    out = {}
    levels = {"none": None, "MEMORY_ONLY": StorageLevel.MEMORY_ONLY,
              "MEMORY_AND_DISK": StorageLevel.MEMORY_AND_DISK, "DISK_ONLY": StorageLevel.DISK_ONLY}
    for name, level in levels.items():
        base = spark.read.parquet(cfg.lake("silver", "events")).filter(F.col("event_type") != "view") \
                    .withColumn("rev", F.col("price") * 1.0)
        if level is not None:
            base = base.persist(level)
            base.count()

        def workload(b: DataFrame = base) -> None:     # 3 truy vấn tái sử dụng cùng DataFrame
            run_noop(b.groupBy("cat_l1").sum("rev"))
            run_noop(b.groupBy("brand").count())
            run_noop(b.groupBy("event_date", "event_type").count())
        out[name] = measure(workload, repeat)
        if level is not None:
            base.unpersist(blocking=True)
    return out


def exp_skew(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    products = spark.read.parquet(cfg.lake("silver", "dim_product")).select("product_id", "median_price")
    hot = events.groupBy("product_id").count().orderBy(F.desc("count")).first()["product_id"]
    # khuếch đại skew: nhân bản sự kiện của sản phẩm nóng nhất lên 20 lần
    skewed = events.unionByName(events.filter(F.col("product_id") == hot)
                                .crossJoin(spark.range(20).withColumnRenamed("id", "rep")).drop("rep"))
    out: dict = {"hot_product": hot}
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    for name, aqe in [("aqe_off", "false"), ("aqe_skew_join", "true")]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        q = skewed.join(products, "product_id").groupBy("cat_l1").agg(F.sum("median_price"))
        out[name] = measure(lambda q=q: run_noop(q), repeat)
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    salt_n = 8
    salted_left = skewed.withColumn("salt", (F.rand(1) * salt_n).cast("int"))
    salted_right = products.crossJoin(spark.range(salt_n).select(F.col("id").cast("int").alias("salt")))
    q = salted_left.join(salted_right, ["product_id", "salt"]).groupBy("cat_l1").agg(F.sum("median_price"))
    out["manual_salting"] = {**measure(lambda: run_noop(q), repeat), **save_plan("skew_salting", q)}
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    return out


def exp_multi_join(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    """Tối ưu nhiều join (3 bảng: events × user_features × dim_product) + CBO.

    So sánh 3 chiến lược trên cùng truy vấn phân tích hành vi mua theo danh mục & nhóm user:
      1. naive_smj       : tắt broadcast, tắt AQE, tắt CBO -> 2 SortMergeJoin nối tiếp, shuffle lớn
      2. pruned_broadcast: lọc & cắt cột sớm + broadcast bảng chiều -> giảm shuffle mạnh
      3. cbo_reorder     : ANALYZE TABLE COMPUTE STATISTICS + bật CBO join reordering + AQE
    """
    users = spark.read.parquet(cfg.lake("gold", "user_features"))
    products = spark.read.parquet(cfg.lake("silver", "dim_product"))
    out: dict = {}

    def summarize(df: DataFrame) -> DataFrame:
        return (df.groupBy("u_fav_cat", "p_cat_l1")
                  .agg(F.count("*").alias("n"), F.round(F.sum("price"), 2).alias("rev"),
                       F.avg("u_conversion").alias("avg_conv")))

    p_ren = products.select("product_id", F.col("cat_l1").alias("p_cat_l1"), "median_price")

    # 1. Naive: không broadcast, không AQE, không CBO, lọc sau khi join
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.cbo.enabled", "false")
    spark.conf.set("spark.sql.cbo.joinReorder.enabled", "false")
    naive = summarize(
        events.join(users, "user_key").join(p_ren, "product_id")
              .filter(F.col("event_type") == "purchase")
    )
    out["naive_smj"] = {**measure(lambda: run_noop(naive), repeat),
                        **save_plan("multi_join_naive", naive)}

    # 2. Tối ưu thủ công: pushdown filter & cắt cột sớm + broadcast dim_product và user_features nhỏ
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    ev_slim = events.filter(F.col("event_type") == "purchase").select("user_key", "product_id", "price")
    u_slim = users.select("user_key", "u_fav_cat", "u_conversion")
    p_slim = p_ren.select("product_id", "p_cat_l1")
    opt = summarize(ev_slim.join(F.broadcast(p_slim), "product_id").join(F.broadcast(u_slim), "user_key"))
    out["pruned_broadcast"] = {**measure(lambda: run_noop(opt), repeat),
                               **save_plan("multi_join_optimized", opt)}

    # 3. Cost-Based Optimization (CBO): đăng ký bảng + thống kê bảng/cột + bật joinReorder & AQE
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.cbo.enabled", "true")
    spark.conf.set("spark.sql.cbo.joinReorder.enabled", "true")
    spark.conf.set("spark.sql.statistics.histogram.enabled", "true")
    for tbl in ("cbo_events", "cbo_users", "cbo_products"):
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
    events.select("user_key", "product_id", "event_type", "price").write.mode("overwrite").saveAsTable("cbo_events")
    u_slim.write.mode("overwrite").saveAsTable("cbo_users")
    p_slim.write.mode("overwrite").saveAsTable("cbo_products")
    spark.sql("ANALYZE TABLE cbo_events COMPUTE STATISTICS FOR COLUMNS user_key, product_id, event_type")
    spark.sql("ANALYZE TABLE cbo_users COMPUTE STATISTICS FOR COLUMNS user_key")
    spark.sql("ANALYZE TABLE cbo_products COMPUTE STATISTICS FOR COLUMNS product_id")
    cbo_q = spark.sql("""
        SELECT u.u_fav_cat, p.p_cat_l1, COUNT(*) AS n,
               ROUND(SUM(e.price), 2) AS rev, AVG(u.u_conversion) AS avg_conv
        FROM cbo_events e
        JOIN cbo_users u ON e.user_key = u.user_key
        JOIN cbo_products p ON e.product_id = p.product_id
        WHERE e.event_type = 'purchase'
        GROUP BY u.u_fav_cat, p.p_cat_l1
    """)
    out["cbo_reorder"] = {**measure(lambda: run_noop(cbo_q), repeat),
                          **save_plan("multi_join_cbo", cbo_q)}
    return out


def exp_aqe(spark: SparkSession, cfg: Config, events: DataFrame, repeat: int) -> dict:
    out = {}
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    for name, aqe in [("aqe_off", "false"), ("aqe_on", "true")]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        q = events.groupBy("brand", "cat_l1").agg(F.count("*"), F.sum("price"))
        out[name] = measure(lambda q=q: run_noop(q), repeat)
    spark.conf.set("spark.sql.shuffle.partitions", str(cfg.get("shuffle_partitions", 64)))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    return out


EXPERIMENTS = {"udf": exp_udf, "join": exp_join, "multi_join": exp_multi_join,
               "pruning": exp_pruning, "cache": exp_cache, "skew": exp_skew, "aqe": exp_aqe}


def run(names: list[str], repeat: int) -> dict:
    cfg = load_config()
    spark = get_spark("optimization", cfg, hive=False)
    events = spark.read.parquet(cfg.lake("silver", "events"))
    results = {"rows": events.count(), "repeat": repeat,
               "executors": spark.sparkContext.defaultParallelism}
    for name in names:
        log.info("== Thí nghiệm %s", name)
        results[name] = EXPERIMENTS[name](spark, cfg, events, repeat)
    save_report(spark, cfg, "optimization", results)
    return results


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--experiments", default=",".join(EXPERIMENTS))
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()
    run([e.strip() for e in args.experiments.split(",") if e.strip()], args.repeat)


if __name__ == "__main__":
    main()
