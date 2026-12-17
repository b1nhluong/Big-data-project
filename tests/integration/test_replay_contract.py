"""Verify the file replay contract and event-time KPI behavior without a cluster."""
from __future__ import annotations

import csv
import json
import signal
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

from ingestion import replayer
from shoppulse.schemas import RAW_SCHEMA, event_id_py
from streaming import kpi_minute
from streaming.sinks import read_latest
from tests.integration.test_streaming_exactly_once import run_job, write_files


def isolated_cfg(cfg, root):
    return replace(cfg, values={**cfg.values,
                               "lake_root": str(root / "lake"),
                               "checkpoint_root": str(root / "checkpoints"),
                               "stream_input_dir": str(root / "stream")})


def record(ts, kind, product_id, session, price, category):
    return {"event_time": f"2019-10-01 {ts} UTC", "event_type": kind, "product_id": product_id,
            "category_id": 1, "category_code": category, "brand": None, "price": price, "user_id": 42,
            "user_session": session}


def message(row):
    event_time = datetime.strptime(row["event_time"], "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
    return replayer.to_message({**row, "_ts": event_time.timestamp()}, 0.0, 0.0, 0.0)


def expected_kpis(spark, cfg):
    out = read_latest(spark, cfg.lake("serving", "kpi_minute"), ["day", "cat_l1", "window_start"])
    # Render via Spark SQL UTC; collect() returns a naive datetime in the Python host timezone.
    out = out.withColumn("minute_utc", F.date_format("window_start", "yyyy-MM-dd HH:mm"))
    return {(r.minute_utc, r.cat_l1):
            (r.views, r.carts, r.removes, r.purchases, r.revenue)
            for r in out.collect()}


def test_accelerated_csv_replay_preserves_id_and_minute_category_kpis(spark, cfg, tmp_path, monkeypatch):
    local = isolated_cfg(cfg, tmp_path)
    monkeypatch.setattr(replayer, "load_config", lambda: local)
    monkeypatch.setattr(replayer, "REPO_ROOT", tmp_path)
    # Keep all writes in a temporary lake; the consumer still exercises the actual Spark file source.
    advanced = [0.0]

    def sleep(seconds):
        advanced[0] += seconds

    monkeypatch.setattr(replayer, "time", SimpleNamespace(
        time=lambda: 1_800_000_000 + advanced[0], monotonic=lambda: advanced[0], sleep=sleep))

    duplicate = record("00:01:10", "purchase", 2, "s2", 12.34, "kids.toys")
    rows = [record("00:00:10", "view", 1, "s1", 9.0, "electronics.phone"),
            duplicate, duplicate,
            record("00:12:10", "cart", 1, "s3", 10.0, "electronics.phone")]
    src = tmp_path / "2019-Oct.csv"
    with src.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=RAW_SCHEMA.fieldNames())
        writer.writeheader()
        writer.writerows(rows)
    args = replayer.build_parser().parse_args(["--input", str(src), "--sink", "files", "--speed", "60"])
    report = replayer.replay(args)
    assert report["sent"] == 4 and report["event_time_mode"] == "original"
    assert advanced[0] == pytest.approx(12.0)
    [raw_file] = list(Path(local.stream_input()).glob("*.json"))
    messages = [json.loads(line) for line in raw_file.read_text(encoding="utf-8").splitlines()]
    assert [m["event_time"] for m in messages] == [r["event_time"].removesuffix(" UTC") for r in rows]
    assert [m["event_id"] for m in messages] == [
        event_id_py(r["event_time"], r["event_type"], r["product_id"], r["user_id"], r["user_session"]) for r in rows
    ]
    assert messages[1]["event_id"] == messages[2]["event_id"]
    assert messages[-1]["ingest_ts"] - messages[0]["ingest_ts"] == pytest.approx(12_000, abs=1)

    run_job(kpi_minute, spark, local)
    assert expected_kpis(spark, local) == {
        ("2019-10-01 00:00", "electronics"): (1, 0, 0, 0, 0.0),
        ("2019-10-01 00:01", "kids"): (0, 0, 0, 1, 12.34),
        ("2019-10-01 00:12", "electronics"): (0, 1, 0, 0, 0.0),
    }


def test_late_event_after_watermark_and_admissible_out_of_order_event(spark, cfg, tmp_path):
    local = isolated_cfg(cfg, tmp_path)
    initial = message(record("00:00:05", "view", 1, "s1", 9.0, "electronics.phone"))
    advanced = message(record("00:20:05", "view", 2, "s2", 2.0, "kids.toys"))
    # The two completed queries separate watermark advancement from arrival of the next file.
    for index, msg in enumerate((initial, advanced)):
        write_files(local.stream_input(), [msg], index)
        run_job(kpi_minute, spark, local)
    too_late = message(record("00:01:05", "purchase", 2, "s3", 99.0, "kids.toys"))
    admissible = message(record("00:15:05", "purchase", 2, "s4", 5.0, "kids.toys"))
    write_files(local.stream_input(), [too_late, admissible, advanced], 2)
    run_job(kpi_minute, spark, local)
    assert expected_kpis(spark, local) == {
        ("2019-10-01 00:00", "electronics"): (1, 0, 0, 0, 0.0),
        ("2019-10-01 00:15", "kids"): (0, 0, 0, 1, 5.0),
        ("2019-10-01 00:20", "kids"): (1, 0, 0, 0, 0.0),
    }


def test_kafka_rewrite_is_rejected_before_creating_producer(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("KafkaSink should never be constructed for rewritten event time")

    monkeypatch.setattr(replayer, "KafkaSink", forbidden)
    with pytest.raises(ValueError, match="rewrite-time"):
        replayer.replay(replayer.build_parser().parse_args(["--sink", "kafka", "--rewrite-time"]))


@pytest.mark.parametrize(("pending", "delivery_errors"), [(1, 0), (0, 1), (0, 0)])
def test_kafka_close_detects_unconfirmed_records(pending, delivery_errors):
    # Real KafkaSink.close with a fake producer: no broker or external traffic.
    sink = replayer.KafkaSink.__new__(replayer.KafkaSink)
    sink.producer = SimpleNamespace(flush=lambda _timeout: pending)
    sink.errors = delivery_errors
    if pending or delivery_errors:
        with pytest.raises(RuntimeError, match="pending|delivery"):
            sink.close()
    else:
        sink.close()


def replay_records():
    for row in (
        record("00:00:10", "view", 1, "s1", 9.0, "electronics.phone"),
        record("00:12:10", "cart", 1, "s1", 10.0, "electronics.phone"),
    ):
        ts = datetime.strptime(row["event_time"], "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
        yield {**row, "_ts": ts.timestamp()}


def test_interrupted_replay_closes_once_and_does_not_report_success(cfg, tmp_path, monkeypatch):
    local = isolated_cfg(cfg, tmp_path)
    monkeypatch.setattr(replayer, "load_config", lambda: local)
    monkeypatch.setattr(replayer, "read_events", lambda *_args, **_kwargs: replay_records())
    monkeypatch.setenv("SHOPPULSE_REPORT_DIR", str(tmp_path / "reports"))
    before = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    calls = []

    def interrupt(msg):
        calls.append(("send", msg["event_time"]))
        # Invoke the process-local handler directly; no signal is sent to another process.
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

    sink = SimpleNamespace(send=interrupt, close=lambda: calls.append(("close", None)))
    monkeypatch.setattr(replayer, "FileSink", lambda *_args, **_kwargs: sink)
    args = replayer.build_parser().parse_args(["--sink", "files", "--speed", "60"])
    with pytest.raises(RuntimeError, match="không xác nhận chạy đủ"):
        replayer.replay(args)
    assert calls == [("send", "2019-10-01 00:00:10"), ("close", None)]
    assert all(signal.getsignal(sig) is handler for sig, handler in before.items())
    assert not (tmp_path / "reports").exists()


def test_kafka_replay_flush_failure_never_returns_success(cfg, tmp_path, monkeypatch):
    local = isolated_cfg(cfg, tmp_path)
    monkeypatch.setattr(replayer, "load_config", lambda: local)
    monkeypatch.setattr(replayer, "read_events", lambda *_args, **_kwargs: replay_records())
    monkeypatch.setenv("SHOPPULSE_REPORT_DIR", str(tmp_path / "reports"))
    calls = []
    sink = replayer.KafkaSink.__new__(replayer.KafkaSink)
    sink.errors = 0
    sink.send = lambda msg: calls.append(("send", msg["event_time"]))

    def flush(timeout):
        calls.append(("flush", timeout))
        return 1

    sink.producer = SimpleNamespace(flush=flush)
    monkeypatch.setattr(replayer, "KafkaSink", lambda *_args, **_kwargs: sink)
    args = replayer.build_parser().parse_args(["--sink", "kafka", "--speed", "0"])
    with pytest.raises(RuntimeError, match=r"pending=1"):
        replayer.replay(args)
    assert calls == [("send", "2019-10-01 00:00:10"), ("send", "2019-10-01 00:12:10"), ("flush", 30)]
    assert not (tmp_path / "reports").exists()
