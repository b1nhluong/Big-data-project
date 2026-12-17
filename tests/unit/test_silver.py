"""Contracts for Silver promotion coverage and single-writer incremental replacement."""
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from batch import silver
from shoppulse.config import load_config
from tests.conftest import make_events


def _event(ts, item, code="medicine"):
    return (ts + " UTC", "view", item, 30, "s1", 19.0, code, "demo")


def test_all_promotion_covers_new_categories_and_breaks_ties(spark, monkeypatch, tmp_path):
    monkeypatch.setenv("SHOPPULSE_LAKE_ROOT", str(tmp_path))
    cfg = load_config()
    campaigns = [(8, "all", 40), (9, "all", 40), (7, "shoes", 40),
                 (2, "toys", 20), (11, "books", 60), (10, "tools", 40)]
    (spark.createDataFrame(campaigns, "campaign_id int, cat_l1 string, discount_pct int")
     .withColumn("start_ts", F.to_timestamp(F.lit("2019-10-10 00:00:00")))
     .withColumn("end_ts", F.to_timestamp(F.lit("2019-10-11 00:00:00")))
     .write.parquet(cfg.lake("silver", "dim_promotion")))
    cats = ["country_yard", "medicine", "stationery", None, "shoes", "toys", "books", "tools"]
    events = make_events(spark, [
        *[_event("2019-10-10 23:59:59", i, cat) for i, cat in enumerate(cats)],
        _event("2019-10-11 00:00:00", 8),
    ])
    result = silver.enrich(events, "test", silver.promotions_by_hour(spark, cfg))
    assert [(r.promo_campaign_id, r.discount_pct) for r in result.orderBy("product_id").collect()] == [
        (8, 40), (8, 40), (8, 40), (8, 40), (7, 40), (8, 40), (11, 60), (8, 40), (None, None)
    ]


def test_dates_batch_and_stream_repeat_cannot_duplicate_published_day(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("SHOPPULSE_LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("SHOPPULSE_REPORT_DIR", str(tmp_path / "reports"))
    cfg = load_config()
    before, after = "2019-10-10", "2019-10-11"
    original = _event(before + " 23:59:59", 1)
    normal = _event(after + " 00:00:01", 2)
    batch = make_events(spark, [original, normal])
    batch.write.partitionBy("event_date").parquet(cfg.lake("bronze", "events_batch"))
    # Legacy replay shifted the timestamp across midnight without changing the ID.
    earlier_id = batch.where("product_id = 1").select("event_id").first()[0]
    stream = (make_events(spark, [_event(after + " 00:00:00", 1), normal])
              .withColumn("source", F.lit("stream"))
              .withColumn("event_id", F.when(F.col("product_id") == 1, earlier_id).otherwise(F.col("event_id"))))
    stream.write.partitionBy("event_date").parquet(cfg.lake("bronze", "events_stream"))
    output = Path(cfg.lake("silver", "events"))
    with pytest.raises(ValueError, match="Missing Bronze partition"):
        silver.run([before, "2019-10-12"])
    assert not output.exists()
    assert silver.run([before])["rows_written"] == 1
    old_files = list((output / f"event_date={before}").glob("*.parquet"))
    assert old_files
    for _ in range(2):
        stats = silver.run([after])
        assert stats["rows_out"] == 2 and stats["rows_written"] == 1 and stats["duplicates_removed"] == 2
        assert all(p.exists() for p in old_files)
    events = spark.read.parquet(str(output))
    assert events.select("event_id").distinct().count() == 2
    assert [(r.product_id, str(r.event_date)) for r in events.orderBy("product_id").collect()] == [
        (1, before), (2, after)
    ]


@pytest.mark.parametrize("other_date", ["2019-10-09", None])
def test_dates_refuses_corrupt_unselected_days(spark, other_date):
    good = make_events(spark, [_event("2019-10-10 14:00:00", 1)])
    old = spark.createDataFrame([("a", "2019-10-01"), ("a" if other_date else "b", other_date)], ["event_id", "event_date"])
    with pytest.raises(ValueError, match="outside --dates"):
        silver.deduplicate(good, old, ["2019-10-10"])


def test_multi_day_legacy_id_uses_earliest_utc_day(spark):
    good = make_events(spark, [_event("2019-10-11 02:00:00", 1), _event("2019-10-10 18:00:00", 1)])
    good = good.withColumn("event_id", F.lit("a"))
    rows = silver.deduplicate(good, None, ["2019-10-10", "2019-10-11"]).collect()
    assert [str(r.event_date) for r in rows] == ["2019-10-10"]
