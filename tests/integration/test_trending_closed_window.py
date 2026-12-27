"""Trending chỉ được xếp hạng trên cửa sổ đã đóng, đủ 10 phút và đủ mọi sản phẩm."""
import argparse
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta

from shoppulse.schemas import event_id_py

T0 = datetime(2019, 11, 1, 0, 0, 0)
WEIGHTS = {"view": 1.0, "cart": 3.0, "remove_from_cart": -1.0, "purchase": 5.0}


def _event(minute, etype, product, user):
    ts = (T0 + timedelta(minutes=minute, seconds=user % 60)).strftime("%Y-%m-%d %H:%M:%S")
    session = f"s{user}"
    return {"event_id": event_id_py(ts, etype, product, user, session), "event_time": ts,
            "event_type": etype, "product_id": product, "category_id": 1, "category_code": None,
            "brand": None, "price": 10.0, "user_id": user, "user_session": session, "ingest_ts": 0}


def test_rank_uses_full_closed_window(spark, tmp_path, monkeypatch):
    import pandas as pd

    from serving.api.store import ParquetStore
    from shoppulse.config import load_config
    from streaming import trending

    src = tmp_path / "in"
    src.mkdir()
    monkeypatch.setenv("SHOPPULSE_LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("SHOPPULSE_CHECKPOINT_ROOT", str(tmp_path / "ck"))
    monkeypatch.setenv("SHOPPULSE_STREAM_INPUT_DIR", str(src))
    cfg = load_config()

    # Sản phẩm 1 bán chạy ở phút 10-11 rồi im hẳn; sản phẩm 2 được xem đều mỗi phút.
    events = [_event(m, "purchase", 1, u) for m, u in ((10, 1), (10, 2), (11, 3))]
    events += [_event(m, "view", 2, 100 + m) for m in range(40)]
    events.append(dict(events[0]))                      # gửi lặp: không được cộng hai lần
    by_minute = defaultdict(list)
    for e in events:
        by_minute[e["event_time"][:16]].append(json.dumps(e))
    for i, key in enumerate(sorted(by_minute)):         # một file = một micro-batch = một phút
        f = src / f"{i:03d}.json"
        f.write_text("\n".join(by_minute[key]) + "\n", encoding="utf-8")
        os.utime(f, (1_600_000_000 + i * 10,) * 2)

    args = argparse.Namespace(source="files", format="json", max_per_trigger=1000,
                              max_files_per_trigger=1, available_now=True, trigger="")
    trending.build(spark, cfg, args).start().awaitTermination()

    out = pd.read_parquet(cfg.lake("serving", "trending"))
    expected = defaultdict(float)
    for e in {e["event_id"]: e for e in events}.values():
        minute = datetime.strptime(e["event_time"], "%Y-%m-%d %H:%M:%S").replace(second=0)
        for back in range(10):
            expected[(minute - timedelta(minutes=back), e["product_id"])] += WEIGHTS[e["event_type"]]
    got = {(r.window_start.to_pydatetime(), r.product_id): r.score for r in out.itertuples()}

    assert len(got) == len(out)                          # mỗi cửa sổ chỉ phát một lần
    assert got == {k: v for k, v in expected.items() if k[0] <= max(w for w, _ in got)}
    watermark = T0 + timedelta(minutes=39 - 10, seconds=59)
    assert out.window_end.max() <= watermark             # không có cửa sổ còn mở

    at_1019 = out[out.window_start == T0 + timedelta(minutes=10)].sort_values("rank")
    assert list(zip(at_1019.product_id, at_1019.score)) == [(1, 15.0), (2, 10.0)]

    items = ParquetStore(cfg).trending(5)
    assert [i["score"] for i in items] == sorted((i["score"] for i in items), reverse=True)
