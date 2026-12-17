"""[TV4] Chuỗi thời gian doanh thu theo danh mục: trung bình trượt, phát hiện bất thường, dự báo.

  * rolling 7 ngày (window rowsBetween) cho mỗi danh mục
  * bất thường: |z-score| > 3 so với 14 ngày trước đó (không dùng tương lai)
  * dự báo 7 ngày tới cho TỪNG danh mục song song bằng groupBy().applyInPandas():
    Holt (xu hướng) + hệ số mùa vụ theo thứ trong tuần, cài bằng numpy
    -> đánh giá bằng backtest: giữ 7 ngày cuối, đo WAPE so với dự báo naive mùa vụ
"""
from __future__ import annotations

import argparse
import logging

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from shoppulse.config import load_config
from shoppulse.io import save_report, write_table
from shoppulse.spark import get_spark, setup_logging

log = logging.getLogger("shoppulse.timeseries")
HORIZON = 7

FORECAST_SCHEMA = "cat_l1 string, ds date, yhat double, kind string"


def holt_weekly(y: np.ndarray, dows: np.ndarray, horizon: int, alpha: float = 0.4,
                beta: float = 0.1) -> np.ndarray:
    """Holt tuyến tính + hệ số mùa vụ nhân theo thứ trong tuần."""
    y = np.asarray(y, dtype=float)
    season = np.ones(7)
    if len(y) >= 14:
        overall = y.mean() or 1.0
        for d in range(7):
            vals = y[dows == d]
            season[d] = (vals.mean() / overall) if len(vals) and overall else 1.0
        season[season == 0] = 1.0
    deseason = y / season[dows]
    level, trend = deseason[0], (deseason[min(len(y) - 1, 7)] - deseason[0]) / max(min(len(y) - 1, 7), 1)
    for v in deseason[1:]:
        prev = level
        level = alpha * v + (1 - alpha) * (level + trend)
        trend = beta * (level - prev) + (1 - beta) * trend
    future_dows = (dows[-1] + np.arange(1, horizon + 1)) % 7
    return np.maximum((level + trend * np.arange(1, horizon + 1)) * season[future_dows], 0.0)


def forecast_group(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values("ds")
    cat = pdf["cat_l1"].iloc[0]
    ds = pd.to_datetime(pdf["ds"])
    y, dows = pdf["revenue"].to_numpy(), ds.dt.dayofweek.to_numpy()
    rows = []
    if len(y) > HORIZON + 7:                         # backtest: che 7 ngày cuối
        pred = holt_weekly(y[:-HORIZON], dows[:-HORIZON], HORIZON)
        for d, v in zip(ds.iloc[-HORIZON:], pred):
            rows.append((cat, d.date(), float(v), "backtest"))
    pred = holt_weekly(y, dows, HORIZON)
    for i, v in enumerate(pred, start=1):
        rows.append((cat, (ds.iloc[-1] + pd.Timedelta(days=i)).date(), float(v), "forecast"))
    return pd.DataFrame(rows, columns=["cat_l1", "ds", "yhat", "kind"])


def _wape(df: DataFrame) -> float:
    r = df.agg(F.sum("abs_err").alias("e"), F.sum("revenue").alias("a")).first()
    return round((r["e"] or 0.0) / max(r["a"] or 0.0, 1e-9), 4)


def daily_series(kpis: DataFrame) -> DataFrame:
    return (kpis.select("cat_l1", F.col("event_date").alias("ds"), "revenue", "purchases")
                .filter(F.col("cat_l1") != "unknown"))


def run() -> dict:
    cfg = load_config()
    spark = get_spark("timeseries", cfg, hive=False)
    series = daily_series(spark.read.parquet(cfg.lake("gold", "daily_kpis"))).cache()
    w7 = Window.partitionBy("cat_l1").orderBy("ds").rowsBetween(-6, 0)
    w14 = Window.partitionBy("cat_l1").orderBy("ds").rowsBetween(-14, -1)
    enriched = (series.withColumn("revenue_ma7", F.round(F.avg("revenue").over(w7), 2))
                .withColumn("mu14", F.avg("revenue").over(w14))
                .withColumn("sd14", F.stddev("revenue").over(w14))
                .withColumn("zscore", F.round((F.col("revenue") - F.col("mu14")) / F.col("sd14"), 3))
                .withColumn("is_anomaly", F.abs(F.col("zscore")) > 3))
    write_table(enriched, cfg.lake("gold", "revenue_timeseries"))

    fc = series.groupBy("cat_l1").applyInPandas(forecast_group, FORECAST_SCHEMA)
    write_table(fc, cfg.lake("gold", "revenue_forecast"))
    fc = spark.read.parquet(cfg.lake("gold", "revenue_forecast"))
    bt = (fc.filter("kind = 'backtest'").join(series, ["cat_l1", "ds"])
          .withColumn("abs_err", F.abs(F.col("yhat") - F.col("revenue"))))
    # baseline naive mùa vụ: giá trị cùng thứ tuần trước
    naive = (series.withColumn("naive", F.lag("revenue", 7).over(Window.partitionBy("cat_l1").orderBy("ds")))
             .join(fc.filter("kind = 'backtest'").select("cat_l1", "ds"), ["cat_l1", "ds"])
             .withColumn("abs_err", F.abs(F.col("naive") - F.col("revenue"))))
    m = {"categories": series.select("cat_l1").distinct().count(),
         "days": series.select("ds").distinct().count(),
         "anomalies": spark.read.parquet(cfg.lake("gold", "revenue_timeseries")).filter("is_anomaly").count(),
         # WAPE = Σ|sai số| / Σ thực tế — ổn định hơn MAPE khi có ngày doanh thu ≈ 0
         "backtest_wape_holt": _wape(bt),
         "backtest_wape_seasonal_naive": _wape(naive)}
    series.unpersist()
    save_report(spark, cfg, "ml_timeseries", m)
    return m


if __name__ == "__main__":
    setup_logging()
    argparse.ArgumentParser().parse_args()
    run()
