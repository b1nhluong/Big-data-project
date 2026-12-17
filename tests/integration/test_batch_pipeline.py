"""Chạy thu nhỏ đường batch: CSV -> bronze -> silver -> gold, kiểm tra tính nhất quán giữa các tầng."""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from batch import gold_kpis, silver
from ingestion import csv_to_parquet
from ingestion.generate_sample import generate, write_monthly_csv


def test_csv_to_gold(spark, cfg):
    df = generate(6000, 3, datetime(2019, 11, 1, tzinfo=timezone.utc), seed=5)
    write_monthly_csv(df, cfg.raw())
    m1 = csv_to_parquet.run(cfg.raw("*.csv"))
    assert m1["rows"] == len(df)
    m2 = silver.run()
    assert m2["rows_out"] <= m2["rows_in"] and m2["duplicates_removed"] > 0
    ev = spark.read.parquet(cfg.lake("silver", "events"))
    assert ev.select("event_id").distinct().count() == ev.count(), "silver không được còn trùng"
    gold_kpis.run()
    d = spark.read.parquet(cfg.lake("gold", "daily_kpis"))
    all_views = d.filter("cat_l1 = 'all'").agg(F.sum("views")).first()[0]
    assert all_views == ev.filter("event_type = 'view'").count()
