"""[TV4] Đặc trưng phiên dùng chung cho HUẤN LUYỆN (batch) và CHẤM ĐIỂM (streaming).

Chống rò rỉ nhãn (label leakage): đặc trưng chỉ tính từ các sự kiện TRƯỚC lần mua
đầu tiên của phiên — đúng với những gì speed layer thấy được khi phiên đang diễn ra.
streaming/sessions.py tính cùng các cột này từ state -> mô hình dùng được ở cả hai nơi.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

NUMERIC_FEATURES = ["n_views", "n_carts", "n_removes", "n_products", "duration_s",
                    "avg_view_price", "max_price", "hour", "dow"]
CATEGORICAL_FEATURES = ["entry_cat"]
LABEL = "label"


def session_features(events: DataFrame) -> DataFrame:
    first_buy = (events.filter(F.col("event_type") == "purchase")
                 .groupBy("user_session").agg(F.min("event_ts").alias("first_purchase_ts")))
    pre = (events.join(first_buy, "user_session", "left")
           .filter(F.col("first_purchase_ts").isNull() | (F.col("event_ts") < F.col("first_purchase_ts")))
           .filter(F.col("event_type") != "purchase"))
    is_ = lambda t: F.col("event_type") == t
    feats = pre.groupBy("user_session").agg(
        F.first("user_key").alias("user_key"),
        F.count(F.when(is_("view"), 1)).alias("n_views"),
        F.count(F.when(is_("cart"), 1)).alias("n_carts"),
        F.count(F.when(is_("remove_from_cart"), 1)).alias("n_removes"),
        F.countDistinct("product_id").alias("n_products"),
        F.min("event_ts").alias("start_ts"), F.max("event_ts").alias("last_ts"),
        F.avg(F.when(is_("view"), F.col("price"))).alias("avg_view_price"),
        F.max("price").alias("max_price"),
        F.min_by("cat_l1", "event_ts").alias("entry_cat"),
        F.max(F.col("first_purchase_ts").isNotNull().cast("int")).alias(LABEL))
    return (feats
            .withColumn("duration_s", (F.col("last_ts").cast("long") - F.col("start_ts").cast("long")).cast("double"))
            .withColumn("hour", F.hour("start_ts"))
            .withColumn("dow", F.dayofweek("start_ts"))
            .withColumn("session_date", F.to_date("start_ts"))
            .na.fill({"avg_view_price": 0.0, "max_price": 0.0, "entry_cat": "unknown"}))
