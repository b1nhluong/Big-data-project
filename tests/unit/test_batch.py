from pyspark.sql import functions as F

from batch.gold_customers import rebuild_sessions, rfm_base, score_rfm
from batch.gold_kpis import daily_kpis, funnel
from batch.gold_products import coview_pairs
from batch.silver import enrich, validate
from tests.conftest import make_events

ROWS = [
    ("2019-10-01 10:00:00 UTC", "view", 1, 100, "s1", 10.0, "electronics.smartphone", "apple"),
    ("2019-10-01 10:01:00 UTC", "view", 2, 100, "s1", 20.0, "electronics.smartphone", "samsung"),
    ("2019-10-01 10:02:00 UTC", "cart", 2, 100, "s1", 20.0, "electronics.smartphone", "samsung"),
    ("2019-10-01 10:05:00 UTC", "purchase", 2, 100, "s1", 20.0, "electronics.smartphone", "samsung"),
    ("2019-10-01 11:00:00 UTC", "view", 3, 100, "s2", 5.0, "kids.toys", None),       # cách 55' -> phiên mới
    ("2019-10-01 12:00:00 UTC", "view", 1, 200, "s3", 10.0, "electronics.smartphone", "apple"),
    ("2019-10-01 12:00:30 UTC", "view", 3, 200, "s3", 5.0, "kids.toys", None),
    ("2019-10-01 12:01:00 UTC", "purchase", 3, 200, "s3", 0.0, "kids.toys", None),   # giá 0 -> lỗi DQ
    ("2019-10-02 09:00:00 UTC", "view", 1, 300, "s4", 10.0, None, "apple"),
    ("2019-10-02 09:00:10 UTC", "view", 2, 300, "s4", 20.0, "electronics.smartphone", "samsung"),
]


def silver_df(spark):
    ev = validate(make_events(spark, ROWS))
    good = ev.filter(F.col("dq_reason").isNull()).drop("dq_reason")
    return enrich(good.withColumn("user_id", F.col("user_id")), "salt", None)


def test_validate_flags_zero_price_purchase(spark):
    reasons = {r.dq_reason for r in validate(make_events(spark, ROWS)).collect()}
    assert "zero_price_purchase" in reasons


def test_enrich_hashes_user_and_splits_category(spark):
    s = silver_df(spark)
    assert "user_id" not in s.columns, "silver không được chứa user_id gốc (PII)"
    keys = {r.user_key for r in s.collect()}
    assert len(keys) == 3 and all(len(k) == 64 for k in keys)
    assert s.filter(F.col("category_code").isNull()).first().cat_l1 == "unknown"


def test_daily_kpis_rollup_all_equals_sum(spark):
    d = daily_kpis(silver_df(spark)).filter(F.col("event_date") == "2019-10-01")
    total = d.filter("cat_l1 = 'all'").first()
    parts = d.filter("cat_l1 != 'all'").agg(F.sum("views"), F.sum("purchases"), F.sum("revenue")).first()
    assert (total.views, total.purchases, total.revenue) == tuple(parts)
    assert total.purchases == 1 and total.revenue == 20.0


def test_funnel_pivot_and_unpivot(spark):
    matrix, long = funnel(silver_df(spark))
    e = matrix.filter("cat_l1 = 'electronics'").first()
    assert (e["view"], e["cart"], e["purchase"]) == (4, 1, 1)
    assert long.filter("cat_l1 = 'electronics' AND stage = 'view'").first().events == 4


def test_rebuild_sessions_gap(spark):
    sess = rebuild_sessions(silver_df(spark), gap_minutes=30)
    counts = {r.user_key: r["count"] for r in sess.groupBy("user_key").count().collect()}
    assert sorted(counts.values()) == [1, 1, 2], "user 100 phải có 2 phiên (khoảng lặng 55 phút)"
    assert sess.filter("converted").count() == 1


def test_rfm_scores_in_range(spark):
    for method in ("quantile", "ntile"):
        r = score_rfm(rfm_base(silver_df(spark)), method).collect()
        assert all(1 <= x.r_score <= 5 and 1 <= x.m_score <= 5 for x in r)


def test_coview_pairs(spark):
    pairs = {(r.product_a, r.product_b): r.sessions for r in coview_pairs(silver_df(spark), min_support=1).collect()}
    assert pairs == {(1, 2): 2, (1, 3): 1}
