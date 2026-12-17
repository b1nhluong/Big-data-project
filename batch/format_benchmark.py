"""[TV1] So sánh định dạng lưu trữ trên HDFS (slide 3.3): CSV, JSON, Avro, Parquet, ORC.

Đo cho mỗi định dạng: dung lượng, thời gian ghi, thời gian quét toàn bộ, thời gian
truy vấn chỉ 2 cột (lợi thế của định dạng cột) và số file.
Avro cần gói spark-avro (có sẵn trong image Spark của dự án); thiếu thì bỏ qua.

    spark-submit batch/format_benchmark.py --sample-fraction 1.0
"""
from __future__ import annotations

import argparse
import logging
import time

from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import dir_size_bytes, hadoop_size_bytes, save_report
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.format_benchmark")

FORMATS = {
    "csv": {"format": "csv", "options": {"header": "true"}},
    "json": {"format": "json", "options": {}},
    "avro": {"format": "avro", "options": {"compression": "snappy"}},
    "parquet_snappy": {"format": "parquet", "options": {"compression": "snappy"}},
    "parquet_gzip": {"format": "parquet", "options": {"compression": "gzip"}},
    "orc_zlib": {"format": "orc", "options": {"compression": "zlib"}},
}


def run(fraction: float) -> dict:
    cfg = load_config()
    spark = get_spark("format-benchmark", cfg, hive=False)
    df = (spark.read.parquet(cfg.lake("silver", "events")).sample(fraction=fraction, seed=1)
          .drop("event_date").cache())
    rows = df.count()
    results: dict = {"rows": rows}
    for name, spec in FORMATS.items():
        path = cfg.lake("bench", f"format_{name}")
        try:
            t0 = time.perf_counter()
            writer = df.write.mode("overwrite").format(spec["format"])
            for k, v in spec["options"].items():
                writer = writer.option(k, v)
            writer.save(path)
            write_s = time.perf_counter() - t0
        except Exception as exc:  # noqa: BLE001 — định dạng không khả dụng
            log.warning("Bỏ qua %s: %s", name, str(exc).splitlines()[0])
            results[name] = {"skipped": str(exc).splitlines()[0][:200]}
            continue
        reader = spark.read.format(spec["format"])
        if spec["format"] in {"csv", "json"}:
            reader = reader.schema(df.schema)
        if spec["format"] == "csv":
            reader = reader.option("header", "true")
        t0 = time.perf_counter()
        reader.load(path).write.format("noop").mode("overwrite").save()
        scan_s = time.perf_counter() - t0
        t0 = time.perf_counter()
        reader.load(path).groupBy("cat_l1").agg(F.sum("price")).write.format("noop").mode("overwrite").save()
        proj_s = time.perf_counter() - t0
        size = hadoop_size_bytes(spark, path) if "://" in path else dir_size_bytes(path)
        results[name] = {"size_mb": round(size / 1e6, 2), "write_s": round(write_s, 2),
                         "full_scan_s": round(scan_s, 2), "two_column_query_s": round(proj_s, 2)}
    base = results.get("csv", {}).get("size_mb")
    if base:
        for v in results.values():
            if isinstance(v, dict) and "size_mb" in v:
                v["size_vs_csv"] = round(v["size_mb"] / base, 3)
    df.unpersist()
    save_report(spark, cfg, "format_benchmark", results)
    return results


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample-fraction", type=float, default=1.0)
    run(ap.parse_args().sample_fraction)


if __name__ == "__main__":
    main()
