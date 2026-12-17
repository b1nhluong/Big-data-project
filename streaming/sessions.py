"""[TV3 + TV4] Sessionization có trạng thái: cảnh báo bỏ giỏ, phát hiện bot, chấm điểm mua realtime.

applyInPandasWithState giữ state cho mỗi user_session:
  * mỗi micro-batch: cập nhật bộ đếm, phát 'snapshot' (đặc trưng hiện tại) và
    'alert_bot' nếu tốc độ xem vượt ngưỡng
  * timeout theo event-time (không có sự kiện mới trong 30 phút sau watermark):
    phát 'closed'; nếu có thêm giỏ mà không mua -> 'alert_cart_abandoned'
foreachBatch: snapshot chưa mua -> chấm điểm bằng PipelineModel (ml/purchase_propensity.py)
-> live_sessions; cảnh báo -> alerts (Cassandra + Kafka topic shoppulse.alerts).

    spark-submit streaming/sessions.py --source kafka --trigger "30 seconds"
"""
from __future__ import annotations

import argparse
import hashlib
import logging
from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from ml.features import NUMERIC_FEATURES
from shoppulse.config import Config, load_config
from shoppulse.io import path_exists
from shoppulse.quality import is_valid
from shoppulse.spark import get_spark, setup_logging
from streaming.common import add_common_args, apply_trigger, read_events, run_query
from streaming.kpi_minute import category_lookup
from streaming.metrics import install
from streaming.sinks import make_sink

log = logging.getLogger("shoppulse.sessions")
MAX_TRACKED_PRODUCTS = 300

STATE_SCHEMA = StructType([
    StructField("user_key", StringType()), StructField("first_ts", LongType()),
    StructField("last_ts", LongType()), StructField("n_events", IntegerType()),
    StructField("n_views", IntegerType()), StructField("n_carts", IntegerType()),
    StructField("n_removes", IntegerType()), StructField("n_purchases", IntegerType()),
    StructField("revenue", DoubleType()), StructField("sum_view_price", DoubleType()),
    StructField("max_price", DoubleType()), StructField("products", StringType()),
    StructField("entry_cat", StringType()), StructField("bot_flag", BooleanType()),
])

OUTPUT_SCHEMA = StructType([
    StructField("session_id", StringType()), StructField("user_key", StringType()),
    StructField("kind", StringType()), StructField("event_ts", TimestampType()),
    StructField("n_events", IntegerType()), StructField("n_views", IntegerType()),
    StructField("n_carts", IntegerType()), StructField("n_removes", IntegerType()),
    StructField("n_purchases", IntegerType()), StructField("n_products", IntegerType()),
    StructField("duration_s", DoubleType()), StructField("avg_view_price", DoubleType()),
    StructField("max_price", DoubleType()), StructField("revenue", DoubleType()),
    StructField("hour", IntegerType()), StructField("dow", IntegerType()),
    StructField("entry_cat", StringType()), StructField("detail", StringType()),
])


def _new_state() -> dict:
    return {"user_key": None, "first_ts": None, "last_ts": None, "n_events": 0, "n_views": 0,
            "n_carts": 0, "n_removes": 0, "n_purchases": 0, "revenue": 0.0, "sum_view_price": 0.0,
            "max_price": 0.0, "products": "", "entry_cat": None, "bot_flag": False}


def _row(session_id: str, s: dict, kind: str, detail: str = "") -> dict:
    products = [p for p in s["products"].split(",") if p]
    start = pd.Timestamp(s["first_ts"], unit="ms")
    return {"session_id": session_id, "user_key": s["user_key"], "kind": kind,
            "event_ts": pd.Timestamp(s["last_ts"], unit="ms"), "n_events": s["n_events"],
            "n_views": s["n_views"], "n_carts": s["n_carts"], "n_removes": s["n_removes"],
            "n_purchases": s["n_purchases"], "n_products": len(products),
            "duration_s": float((s["last_ts"] - s["first_ts"]) / 1000.0),
            "avg_view_price": float(s["sum_view_price"] / s["n_views"]) if s["n_views"] else 0.0,
            "max_price": float(s["max_price"]), "revenue": float(s["revenue"]),
            "hour": int(start.hour), "dow": int((start.dayofweek + 1) % 7 + 1),  # Spark: CN=1..T7=7
            "entry_cat": s["entry_cat"] or "unknown", "detail": detail}


def make_state_func(gap_ms: int, bot_max_views: int, bot_max_vps: float, bot_min_events: int):
    """Hàm state thuần Python — kiểm thử được độc lập (tests/unit/test_sessions_state.py)."""

    def update(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        session_id = key[0]
        if state.hasTimedOut:
            s = dict(zip(STATE_SCHEMA.names, state.get))
            out = [_row(session_id, s, "closed")]
            if s["n_carts"] > 0 and s["n_purchases"] == 0:
                out.append(_row(session_id, s, "alert_cart_abandoned",
                                f"{s['n_carts']} sản phẩm trong giỏ, không mua sau {gap_ms // 60000} phút"))
            state.remove()
            yield pd.DataFrame(out)
            return

        s = dict(zip(STATE_SCHEMA.names, state.get)) if state.exists else _new_state()
        products = [p for p in s["products"].split(",") if p]
        seen = set(products)
        # Chỉ tính đặc trưng từ sự kiện trước lần mua đầu (khớp ml/features.py)
        for pdf in pdfs:
            for r in pdf.sort_values("ts_ms").itertuples(index=False):
                ts = int(r.ts_ms)
                s["user_key"] = s["user_key"] or r.user_key
                s["first_ts"] = ts if s["first_ts"] is None else min(s["first_ts"], ts)
                s["last_ts"] = ts if s["last_ts"] is None else max(s["last_ts"], ts)
                s["n_events"] += 1
                price = float(r.price) if r.price is not None and not pd.isna(r.price) else 0.0
                if r.event_type == "purchase":
                    s["n_purchases"] += 1
                    s["revenue"] += price
                    continue
                if s["n_purchases"] > 0:
                    continue
                if s["entry_cat"] is None:
                    s["entry_cat"] = r.cat_l1
                s["max_price"] = max(s["max_price"], price)
                if r.event_type == "view":
                    s["n_views"] += 1
                    s["sum_view_price"] += price
                elif r.event_type == "cart":
                    s["n_carts"] += 1
                elif r.event_type == "remove_from_cart":
                    s["n_removes"] += 1
                pid = str(int(r.product_id))
                if pid not in seen and len(products) < MAX_TRACKED_PRODUCTS:
                    seen.add(pid)
                    products.append(pid)
        s["products"] = ",".join(products)

        out = [_row(session_id, s, "snapshot")]
        duration = max((s["last_ts"] - s["first_ts"]) / 1000.0, 1.0)
        vps = s["n_views"] / duration
        if not s["bot_flag"] and (s["n_views"] >= bot_max_views or
                                  (s["n_events"] >= bot_min_events and vps > bot_max_vps)):
            s["bot_flag"] = True
            out.append(_row(session_id, s, "alert_bot", f"{s['n_views']} lượt xem, {vps:.2f} lượt/giây"))
        state.update(tuple(s[n] for n in STATE_SCHEMA.names))
        wm = state.getCurrentWatermarkMs()
        state.setTimeoutTimestamp(max(s["last_ts"] + gap_ms, wm + 1))
        yield pd.DataFrame(out)

    return update


def transform(events: DataFrame, cfg: Config, dim: DataFrame | None) -> DataFrame:
    fallback = F.coalesce(F.split(F.lower(F.col("category_code")), r"\.").getItem(0), F.lit("unknown"))
    df = (events.withWatermark("event_ts", cfg.watermark_delay)
          .dropDuplicatesWithinWatermark(["event_id"])
            .filter(is_valid()))
    if dim is not None:
        df = df.join(F.broadcast(dim), "product_id", "left").withColumn("cat_l1", F.coalesce("dim_cat_l1", fallback))
    else:
        df = df.withColumn("cat_l1", fallback)
    df = (df.withColumn("user_key", F.sha2(F.concat(F.lit(cfg.pii_salt), F.col("user_id").cast("string")), 256))
            .withColumn("ts_ms", (F.col("event_ts").cast("double") * 1000).cast("long"))
            .select("user_session", "event_ts", "ts_ms", "event_type", "product_id", "price", "cat_l1", "user_key"))
    func = make_state_func(int(cfg.session_gap_minutes) * 60_000, int(cfg.bot_max_views_per_session),
                           float(cfg.bot_max_views_per_second), int(cfg.bot_min_events))
    return df.groupBy("user_session").applyInPandasWithState(
        func, OUTPUT_SCHEMA, STATE_SCHEMA, "update", GroupStateTimeout.EventTimeTimeout)


def alert_id(session_id: str, kind: str) -> str:
    return hashlib.sha1(f"{session_id}|{kind}".encode()).hexdigest()


_MODEL: dict = {}


def load_model(spark, cfg: Config):
    if "model" not in _MODEL:
        path = cfg.model("propensity")
        _MODEL["model"] = None
        if path_exists(spark, path):
            from pyspark.ml import PipelineModel
            _MODEL["model"] = PipelineModel.load(path)
            log.info("Đã nạp mô hình dự đoán mua: %s", path)
        else:
            log.warning("Chưa có mô hình %s — live_sessions không có xác suất", path)
    return _MODEL["model"]


def score(snapshots: DataFrame, model) -> DataFrame:
    if model is None:
        return snapshots.withColumn("purchase_prob", F.lit(None).cast("double"))
    from pyspark.ml.functions import vector_to_array
    feats = snapshots.select(*snapshots.columns)
    for c in NUMERIC_FEATURES:
        feats = feats.withColumn(c, F.col(c).cast("double"))
    scored = model.transform(feats)
    return scored.withColumn("purchase_prob", F.round(vector_to_array("probability")[1], 4)) \
                 .select(*snapshots.columns, "purchase_prob")


def make_writer(spark, cfg: Config):
    alerts_sink = make_sink(cfg, "alerts")
    live_sink = make_sink(cfg, "live_sessions")
    closed_sink = make_sink(cfg, "sessions_closed")
    aid = F.udf(alert_id, StringType())

    def write(batch: DataFrame, batch_id: int) -> None:
        batch = batch.cache()
        alerts = batch.filter(F.col("kind").startswith("alert_"))
        if not alerts.isEmpty():
            alerts_sink.write(alerts.select(
                F.to_date("event_ts").alias("day"), F.col("kind").alias("alert_type"), "event_ts",
                "session_id", aid("session_id", "kind").alias("alert_id"), "user_key", "detail",
                "n_views", "n_carts"), batch_id)
        snaps = batch.filter((F.col("kind") == "snapshot") & (F.col("n_purchases") == 0))
        if not snaps.isEmpty():
            scored = score(snaps, load_model(spark, cfg))
            live_sink.write(scored.select("session_id", "user_key", "purchase_prob", "n_views", "n_carts",
                                          "n_products", "duration_s", "entry_cat",
                                          F.col("event_ts").alias("last_event_ts"),
                                          F.current_timestamp().alias("updated_at")), batch_id)
        closed = batch.filter(F.col("kind") == "closed")
        if not closed.isEmpty():
            closed_sink.write(closed.select(F.to_date("event_ts").alias("day"), "session_id", "user_key",
                                            "n_events", "n_views", "n_carts", "n_purchases", "revenue",
                                            "duration_s", "entry_cat", F.col("event_ts").alias("ended_at")),
                              batch_id)
        batch.unpersist()
    return write


def build(spark, cfg, args):
    events = read_events(spark, cfg, args.source, args.format, args.max_per_trigger,
                         max_files_per_trigger=args.max_files_per_trigger,
                         group_id="shoppulse-sessions")
    result = transform(events, cfg, category_lookup(spark, cfg))
    writer = (result.writeStream.queryName("sessions").outputMode("update")
              .option("checkpointLocation", cfg.checkpoint("sessions"))
              .foreachBatch(make_writer(spark, cfg)))
    return apply_trigger(writer, args)


def main() -> None:
    setup_logging()
    args = add_common_args(argparse.ArgumentParser()).parse_args()
    cfg = load_config()
    spark = get_spark("sessions", cfg, hive=False)
    install(spark, cfg.get("metrics_port"))
    run_query(spark, build(spark, cfg, args))


if __name__ == "__main__":
    main()
