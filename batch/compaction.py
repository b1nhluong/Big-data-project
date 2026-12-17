"""[TV2] Gom file nhỏ (small files problem) trên HDFS.

Streaming ghi mỗi micro-batch vài file nhỏ -> NameNode phải giữ metadata cho hàng
chục nghìn file (slide 3.3: metadata nằm trong RAM của NameNode) và job batch mở
quá nhiều file. Job này gộp mỗi partition ngày có > --max-files file về
--target-files file, ghi ra thư mục tạm rồi đổi tên (an toàn nếu job chết giữa chừng).

Áp dụng cho bảng Parquet thường (silver/gold). KHÔNG dùng cho thư mục sink của
streaming (bronze/events_stream) vì nó có log _spark_metadata riêng — tầng silver
đã đọc và ghi lại dữ liệu đó thành ít file.

    spark-submit batch/compaction.py --table silver/events --max-files 8 --target-files 2
"""
from __future__ import annotations

import argparse
import logging

from shoppulse.config import load_config
from shoppulse.io import save_report
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.compaction")


def run(table: str, max_files: int, target_files: int) -> dict:
    cfg = load_config()
    spark = get_spark("compaction", cfg, hive=False)
    layer, name = table.split("/", 1)
    root = cfg.lake(layer, name)
    jvm = spark._jvm  # type: ignore[attr-defined]
    conf = spark._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
    root_path = jvm.org.apache.hadoop.fs.Path(root)
    fs = root_path.getFileSystem(conf)
    report: dict = {"table": table, "partitions": []}
    for status in fs.listStatus(root_path):
        part = status.getPath()
        if not status.isDirectory() or "=" not in part.getName():
            continue
        files = [f for f in fs.listStatus(part) if f.getPath().getName().endswith(".parquet")]
        if len(files) <= max_files:
            continue
        tmp = f"{part.toString()}__compacting"
        spark.read.parquet(part.toString()).repartition(target_files).write.mode("overwrite").parquet(tmp)
        backup = jvm.org.apache.hadoop.fs.Path(f"{part.toString()}__old")
        fs.rename(part, backup)
        fs.rename(jvm.org.apache.hadoop.fs.Path(tmp), part)
        fs.delete(backup, True)
        report["partitions"].append({"partition": part.getName(), "files_before": len(files),
                                     "files_after": target_files})
        log.info("%s: %d -> %d file", part.getName(), len(files), target_files)
    save_report(spark, cfg, f"compaction_{layer}_{name}", report)
    return report


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", default="silver/events")
    ap.add_argument("--max-files", type=int, default=8)
    ap.add_argument("--target-files", type=int, default=2)
    a = ap.parse_args()
    run(a.table, a.max_files, a.target_files)


if __name__ == "__main__":
    main()
