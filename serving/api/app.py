"""[TV4] API gợi ý & tra cứu realtime của ShopPulse (FastAPI).

    uvicorn serving.api.app:app --host 0.0.0.0 --port 8000
    GET /v1/recommendations/{user_id}      gợi ý cá nhân (ALS); user mới -> sản phẩm hot
    GET /v1/trending                       top sản phẩm 10 phút gần nhất (Redis)
    GET /v1/products/{id}/also-viewed      khách xem sản phẩm này cũng xem (đồ thị)
    GET /v1/sessions/{session_id}/score    xác suất mua của phiên đang mở
    GET /v1/customers/{user_id}/profile    phân khúc RFM + cụm KMeans
    GET /metrics                           Prometheus
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app

from serving.api.circuit_breaker import CircuitBreakerOpenError
from serving.api.store import make_store, user_key_of
from shoppulse.config import load_config

audit_log = logging.getLogger("shoppulse.api.audit")

cfg = load_config()
app = FastAPI(title="ShopPulse API", version="1.0.0")
app.mount("/metrics", make_asgi_app())
REQUESTS = Counter("shoppulse_api_requests_total", "Số request", ["route", "status"])
LATENCY = Histogram("shoppulse_api_latency_seconds", "Độ trễ", ["route"],
                    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2))
_store = None


def store():
    global _store
    if _store is None:
        _store = make_store(cfg)
    return _store


@app.exception_handler(CircuitBreakerOpenError)
async def handle_circuit_open(_request: Request, exc: CircuitBreakerOpenError):
    return JSONResponse(
        status_code=503,
        headers={"Retry-After": str(max(1, int(exc.retry_after_s)))},
        content={"detail": str(exc), "backend": exc.backend},
    )


@app.middleware("http")
async def observe(request: Request, call_next):
    t0 = time.perf_counter()
    req_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex[:12]
    response = await call_next(request)
    elapsed = time.perf_counter() - t0
    route = request.scope.get("route")
    name = getattr(route, "path", request.url.path)
    response.headers["X-Request-ID"] = req_id
    if not name.startswith("/metrics"):
        LATENCY.labels(name).observe(elapsed)
        REQUESTS.labels(name, response.status_code).inc()
        # Audit log dạng JSON (không ghi raw user_id PII, chỉ ghi route & user_key đã băm nếu có)
        if name.startswith("/v1/"):
            audit_record = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "event": "api_access",
                "request_id": req_id,
                "method": request.method,
                "route": name,
                "status": response.status_code,
                "latency_ms": round(elapsed * 1000, 2),
                "client": request.client.host if request.client else None,
            }
            audit_log.info(json.dumps(audit_record, ensure_ascii=False))
    return response


@app.get("/health")
def health():
    try:
        st = store()
        ok = st.ping()
        return {"status": "ok" if ok else "degraded", "profile": cfg.profile,
                "circuits": st.circuit_status()}
    except Exception as exc:
        raise HTTPException(503, f"backend không sẵn sàng: {exc}") from exc


@app.get("/v1/recommendations/{user_id}")
def recommendations(user_id: int, k: int = Query(10, ge=1, le=50)):
    key = user_key_of(user_id, cfg.pii_salt)
    try:
        recs = store().recommendations(key, k)
    except CircuitBreakerOpenError:
        # Suy giảm duyên dáng (graceful degradation): Cassandra ngắt mạch -> chuyển sang trending Redis
        return {"user_key": key, "source": "trending_degraded", "items": store().trending(k)}
    if recs:
        return {"user_key": key, "source": "als", "items": recs}
    return {"user_key": key, "source": "trending_fallback", "items": store().trending(k)}


@app.get("/v1/trending")
def trending(k: int = Query(20, ge=1, le=100)):
    return {"items": store().trending(k)}


@app.get("/v1/products/{product_id}/also-viewed")
def also_viewed(product_id: int, k: int = Query(10, ge=1, le=10)):
    return {"product_id": product_id, "items": store().also_viewed(product_id, k)}


@app.get("/v1/sessions/{session_id}/score")
def session_score(session_id: str):
    row = store().session_score(session_id)
    if row is None:
        raise HTTPException(404, "phiên không tồn tại hoặc đã đóng")
    return row


@app.get("/v1/customers/{user_id}/profile")
def customer_profile(user_id: int):
    row = store().customer_profile(user_key_of(user_id, cfg.pii_salt))
    if row is None:
        raise HTTPException(404, "khách hàng chưa có giao dịch")
    return row
