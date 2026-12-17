import json
import logging
import os
import threading

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from serving.api.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError


def test_api_with_parquet_store(lake, cfg, caplog):
    from serving.api.store import user_key_of
    key = user_key_of(42, cfg.pii_salt)
    recs = pd.DataFrame({"user_key": [key] * 3, "rank": [1, 2, 3], "product_id": [7, 8, 9],
                         "score": [0.9, 0.5, 0.1], "user_idx": [0, 0, 0]})
    os.makedirs(cfg.lake("gold", "recommendations"), exist_ok=True)
    recs.to_parquet(cfg.lake("gold", "recommendations") + "/part-0.parquet")
    from serving.api.app import app
    c = TestClient(app)
    with caplog.at_level(logging.INFO, logger="shoppulse.api.audit"):
        resp = c.get("/v1/recommendations/42?k=2")
    assert resp.headers.get("X-Request-ID")
    r = resp.json()
    assert r["source"] == "als" and [i["product_id"] for i in r["items"]] == [7, 8]

    # Parse JSON trực tiếp và kiểm tra trường có cấu trúc — không phụ thuộc request_id/latency ngẫu nhiên
    audit_records = [json.loads(rec.message) for rec in caplog.records if rec.name == "shoppulse.api.audit"]
    assert len(audit_records) == 1
    entry = audit_records[0]
    assert entry["event"] == "api_access"
    assert entry["route"] == "/v1/recommendations/{user_id}"
    assert entry["status"] == 200
    assert entry["request_id"] == resp.headers["X-Request-ID"]
    assert "user_id" not in entry

    assert c.get("/v1/recommendations/43").json()["source"] == "trending_fallback"
    assert c.get("/v1/sessions/none/score").status_code == 404
    health = c.get("/health").json()
    assert health["status"] == "ok" and "circuits" in health


def test_circuit_breaker_lifecycle():
    now = [0.0]
    cb = CircuitBreaker("test_backend", failure_threshold=2, recovery_timeout_s=10.0, clock=lambda: now[0])
    assert cb.state == "closed"
    for _ in range(2):
        with pytest.raises(RuntimeError):
            cb.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    assert cb.state == "open"
    with pytest.raises(CircuitBreakerOpenError):
        cb.call(lambda: "should_not_run")
    now[0] = 11.0
    assert cb.state == "half_open"
    assert cb.call(lambda: "recovered") == "recovered"
    assert cb.state == "closed"


def test_circuit_breaker_half_open_allows_only_one_probe():
    now = [0.0]
    cb = CircuitBreaker("test_probe", failure_threshold=1, recovery_timeout_s=5.0, clock=lambda: now[0])
    with pytest.raises(RuntimeError):
        cb.call(lambda: (_ for _ in ()).throw(RuntimeError("down")))
    now[0] = 6.0
    assert cb.state == "half_open"

    entered = threading.Event()
    release = threading.Event()
    probe_result: list[str] = []

    def slow_probe():
        entered.set()
        release.wait(timeout=5.0)
        return "ok"

    t = threading.Thread(target=lambda: probe_result.append(cb.call(slow_probe)))
    t.start()
    assert entered.wait(timeout=2.0)

    # Trong lúc probe thứ nhất đang chạy, request đồng thời thứ hai phải bị fail-fast ngay lập tức
    with pytest.raises(CircuitBreakerOpenError):
        cb.call(lambda: "second_request_must_be_rejected")

    release.set()
    t.join(timeout=2.0)
    assert probe_result == ["ok"]
    assert cb.state == "closed"


def test_api_graceful_degradation_when_cassandra_circuit_open(monkeypatch):
    import serving.api.app as api_app

    class BrokenCassandraStore:
        def recommendations(self, user_key, k):
            raise CircuitBreakerOpenError("cassandra", 15.0)

        def trending(self, k):
            return [{"rank": 1, "product_id": 999, "score": 50.0}]

        def also_viewed(self, product_id, k):
            raise CircuitBreakerOpenError("cassandra", 15.0)

        def ping(self):
            return True

        def circuit_status(self):
            return {"cassandra": "open", "redis": "closed"}

    monkeypatch.setattr(api_app, "_store", BrokenCassandraStore())
    c = TestClient(api_app.app)
    r = c.get("/v1/recommendations/42?k=1")
    assert r.status_code == 200
    assert r.json()["source"] == "trending_degraded"
    assert r.json()["items"][0]["product_id"] == 999
    r2 = c.get("/v1/products/1/also-viewed")
    assert r2.status_code == 503
    assert "Retry-After" in r2.headers
