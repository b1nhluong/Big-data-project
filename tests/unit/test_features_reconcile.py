from pyspark.sql import functions as F

from batch.reconciliation import reconcile
from ml.features import session_features
from tests.unit.test_batch import silver_df


def test_features_exclude_events_after_first_purchase(spark):
    f = {r.user_session: r for r in session_features(silver_df(spark)).collect()}
    s1 = f["s1"]
    assert s1.label == 1 and s1.n_views == 2 and s1.n_carts == 1
    assert f["s2"].label == 0


def test_reconcile_detects_difference(spark):
    silver = silver_df(spark)
    speed = spark.createDataFrame(
        [("2019-10-01", "electronics", "2019-10-01 10:00:00", "2019-10-01 10:01:00", 1, 0, 0, 0, 0.0),
         ("2019-10-01", "electronics", "2019-10-01 10:05:00", "2019-10-01 10:06:00", 0, 0, 0, 1, 20.0),
         ("2019-10-01", "kids", "2019-10-01 12:00:00", "2019-10-01 12:01:00", 1, 0, 0, 0, 0.0)],
        "day string, cat_l1 string, window_start string, window_end string, views long, carts long, "
        "removes long, purchases long, revenue double") \
        .withColumn("day", F.to_date("day")) \
        .withColumn("window_start", F.to_timestamp("window_start")).withColumn("window_end", F.to_timestamp("window_end"))
    _, summary = reconcile(speed, silver)
    # cửa sổ cuối (12:00) bị loại; batch trong [10:00, 12:00) có 3 view, speed chỉ thấy 1
    assert summary["b_views"] == 3 and summary["s_views"] == 1
    assert summary["revenue_rel_error_pct"] == 0.0
    assert summary["mismatched_keys"] == 3
    assert summary["all_keys_matched"] is False


def test_reconcile_catches_canceling_minute_errors(spark):
    """Phản ví dụ: batch [1, 1] vs stream [0, 2] ở 2 phút khác nhau không được báo 100%."""
    silver = silver_df(spark).filter(
        (F.col("event_ts") >= "2019-10-01 10:00:00") & (F.col("event_ts") < "2019-10-01 10:02:00")
    )
    # Batch có 1 view ở 10:00 và 1 view ở 10:01 (electronics); speed bị lệch thành [0, 2]
    speed = spark.createDataFrame(
        [("2019-10-01", "electronics", "2019-10-01 10:00:00", "2019-10-01 10:01:00", 0, 0, 0, 0, 0.0),
         ("2019-10-01", "electronics", "2019-10-01 10:01:00", "2019-10-01 10:02:00", 2, 0, 0, 0, 0.0)],
        "day string, cat_l1 string, window_start string, window_end string, views long, carts long, "
        "removes long, purchases long, revenue double") \
        .withColumn("day", F.to_date("day")) \
        .withColumn("window_start", F.to_timestamp("window_start")).withColumn("window_end", F.to_timestamp("window_end"))
    _, summary = reconcile(speed, silver, drop_last_window=False)
    assert summary["b_views"] == 2 and summary["s_views"] == 2
    assert summary["abs_diff_views_sum"] == 2
    assert summary["views_match_pct"] == 0.0
    assert summary["mismatched_keys"] == 2
    assert summary["all_keys_matched"] is False
