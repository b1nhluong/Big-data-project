"""[TV4] Đồ thị sản phẩm "xem cùng phiên" với GraphFrames.

Đỉnh = sản phẩm, cạnh = cặp sản phẩm cùng xuất hiện trong ≥ min_support phiên
(gold/coview_pairs). Thuật toán:
  * PageRank           -> sản phẩm "trung tâm", hay dẫn khách sang sản phẩm khác
  * Label Propagation  -> cộng đồng sản phẩm (gợi ý chéo danh mục, bố trí gian hàng)
  * Connected Components
  * Top-10 hàng xóm theo trọng số -> "Khách xem sản phẩm này cũng xem" (Cassandra)

Nếu không có GraphFrames (chạy local không có JAR), dùng PageRank tự cài bằng
DataFrame lặp (--engine native) — cũng là minh hoạ thuật toán lặp trên Spark so với
MapReduce (slide chương 6: mỗi vòng MapReduce phải ghi/đọc đĩa).

    spark-submit --packages io.graphframes:graphframes-spark3_2.12:0.12.2 ml/product_graph.py
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report, timer, write_table
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.graph")


def build_graph(pairs: DataFrame, products: DataFrame, min_weight: int) -> tuple[DataFrame, DataFrame]:
    e = pairs.filter(F.col("sessions") >= min_weight)
    # đồ thị vô hướng: thêm cạnh hai chiều
    edges = (e.select(F.col("product_a").alias("src"), F.col("product_b").alias("dst"), F.col("sessions").alias("weight"))
             .unionByName(e.select(F.col("product_b").alias("src"), F.col("product_a").alias("dst"),
                                   F.col("sessions").alias("weight"))))
    ids = edges.select(F.col("src").alias("id")).distinct()
    vertices = ids.join(products.select(F.col("product_id").alias("id"), "cat_l1", "brand"), "id", "left")
    return vertices, edges


def native_pagerank(vertices: DataFrame, edges: DataFrame, iters: int = 10, d: float = 0.85) -> DataFrame:
    """PageRank lặp bằng DataFrame (không trọng số, giống GraphFrames pageRank)."""
    n = vertices.count()
    out_deg = edges.groupBy("src").agg(F.count("*").alias("deg"))
    links = edges.join(out_deg, "src").select("src", "dst", "deg").cache()
    ranks = vertices.select("id").withColumn("pagerank", F.lit(1.0))
    for i in range(iters):
        contrib = (links.join(ranks.withColumnRenamed("id", "src"), "src")
                   .select(F.col("dst").alias("id"), (F.col("pagerank") / F.col("deg")).alias("c")))
        ranks = (vertices.select("id").join(contrib.groupBy("id").agg(F.sum("c").alias("s")), "id", "left")
                 .select("id", ((1 - d) + d * F.coalesce("s", F.lit(0.0))).alias("pagerank")))
        if i % 3 == 2:
            ranks = ranks.localCheckpoint()        # cắt lineage dài của vòng lặp
    return ranks.withColumn("pagerank", F.col("pagerank") * n / F.sum("pagerank").over(Window.partitionBy()))


def run(min_weight: int, engine: str) -> dict:
    cfg = load_config()
    spark = get_spark("product-graph", cfg, hive=False)
    spark.sparkContext.setCheckpointDir(cfg.checkpoint("graph-tmp"))
    pairs = spark.read.parquet(cfg.lake("gold", "coview_pairs"))
    products = spark.read.parquet(cfg.lake("silver", "dim_product"))
    vertices, edges = build_graph(pairs, products, min_weight)
    vertices, edges = vertices.cache(), edges.cache()
    m: dict = {"vertices": vertices.count(), "edges": edges.count() // 2, "min_weight": min_weight}

    if engine == "auto":
        try:
            from graphframes import GraphFrame
            GraphFrame(vertices.limit(1), edges.limit(1)).inDegrees.limit(1).collect()  # kiểm tra JAR
            engine = "graphframes"
        except Exception:  # noqa: BLE001
            engine = "native"
    m["engine"] = engine

    with timer(m, "pagerank_s"):
        if engine == "graphframes":
            from graphframes import GraphFrame
            g = GraphFrame(vertices, edges)
            pr = g.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", "pagerank")
        else:
            pr = native_pagerank(vertices, edges)
        pr = pr.join(vertices, "id").orderBy(F.desc("pagerank"))
        write_table(pr, cfg.lake("gold", "product_pagerank"))
    if engine == "graphframes":
        with timer(m, "communities_s"):
            comm = g.labelPropagation(maxIter=5)
            write_table(comm, cfg.lake("gold", "product_communities"))
            cc = g.connectedComponents()
            m["connected_components"] = cc.select("component").distinct().count()
            m["communities"] = comm.select("label").distinct().count()
            m["largest_community"] = comm.groupBy("label").count().orderBy(F.desc("count")).first()["count"]

    w = Window.partitionBy("src").orderBy(F.desc("weight"), "dst")
    neighbors = (edges.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= 10)
                 .select(F.col("src").alias("product_id"), "rank", F.col("dst").alias("other_product_id"), "weight"))
    write_table(neighbors, cfg.lake("gold", "also_viewed"))
    m["top_pagerank"] = [r.asDict() for r in spark.read.parquet(cfg.lake("gold", "product_pagerank"))
                         .orderBy(F.desc("pagerank")).limit(5).collect()]
    save_report(spark, cfg, "ml_product_graph", m)
    return m


if __name__ == "__main__":
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-weight", type=int, default=3)
    ap.add_argument("--engine", choices=["auto", "graphframes", "native"], default="auto")
    a = ap.parse_args()
    run(a.min_weight, a.engine)
