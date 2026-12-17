from ingestion.chaos import ChaosConfig, ChaosStats, inject


def events(n):
    return [{"id": i, "_ts": float(i * 10)} for i in range(n)]


def test_no_event_lost_and_duplicates_counted():
    stats = ChaosStats()
    out = list(inject(events(5000), ChaosConfig(duplicate_rate=0.05, late_rate=0.1, max_late_s=600), stats))
    ids = [e["id"] for e in out]
    assert set(ids) == set(range(5000)), "bơm lỗi không được làm mất sự kiện"
    assert len(ids) == 5000 + stats.duplicates
    assert stats.delayed > 0 and stats.max_delay_s <= 600


def test_late_events_arrive_out_of_order():
    out = list(inject(events(2000), ChaosConfig(late_rate=0.2, max_late_s=300, seed=1)))
    ts = [e["_ts"] for e in out]
    assert ts != sorted(ts)
    late = [e for e in out if "_delay_s" in e]
    assert all(0 < e["_delay_s"] <= 300 for e in late)


def test_deterministic_with_seed():
    cfg = ChaosConfig(duplicate_rate=0.1, late_rate=0.1, seed=7)
    assert [e["id"] for e in inject(events(500), cfg)] == [e["id"] for e in inject(events(500), cfg)]


def test_no_chaos_is_identity():
    assert list(inject(events(100), ChaosConfig())) == events(100)
