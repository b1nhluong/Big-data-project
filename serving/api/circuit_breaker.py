"""[TV5] Circuit Breaker bảo vệ API khỏi lỗi dây chuyền (cascading failure) từ Cassandra/Redis.

Trạng thái:
  * CLOSED    (0): bình thường; đếm số lỗi liên tiếp.
  * OPEN      (1): ngắt mạch ngay lập tức (fail-fast) sau `failure_threshold` lỗi liên tiếp.
  * HALF_OPEN (2): sau `recovery_timeout_s`, chỉ cho thử ĐÚNG 1 request đồng thời (probe);
                   các request đến cùng lúc sẽ bị fail-fast cho tới khi probe xong.
                   Probe thành công -> CLOSED, probe lỗi -> OPEN.
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import TypeVar

from prometheus_client import Counter, Gauge

T = TypeVar("T")

CB_STATE = Gauge("shoppulse_circuit_breaker_state",
                 "Trạng thái circuit breaker (0=closed, 1=open, 2=half_open)", ["backend"])
CB_TRIPS = Counter("shoppulse_circuit_breaker_trips_total",
                   "Số lần circuit breaker chuyển sang trạng thái OPEN", ["backend"])

STATE_CODE = {"closed": 0, "open": 1, "half_open": 2}


class CircuitBreakerOpenError(RuntimeError):
    """Ném ra khi circuit breaker đang mở (hoặc đang có probe half-open đang chạy)."""

    def __init__(self, backend: str, retry_after_s: float):
        self.backend = backend
        self.retry_after_s = max(0.0, retry_after_s)
        super().__init__(f"Circuit breaker '{backend}' đang OPEN (thử lại sau {self.retry_after_s:.1f}s)")


class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 5, recovery_timeout_s: float = 30.0,
                 clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_s = recovery_timeout_s
        self._clock = clock
        self._lock = threading.Lock()
        self._state = "closed"
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_in_flight = False
        CB_STATE.labels(name).set(0)

    @property
    def state(self) -> str:
        with self._lock:
            return self._effective_state_locked()

    def _effective_state_locked(self) -> str:
        if self._state == "open" and (self._clock() - self._opened_at) >= self.recovery_timeout_s:
            self._state = "half_open"
            self._half_open_in_flight = False
            CB_STATE.labels(self.name).set(STATE_CODE["half_open"])
        return self._state

    def call(self, fn: Callable[[], T]) -> T:
        is_probe = False
        with self._lock:
            st = self._effective_state_locked()
            if st == "open":
                remaining = self.recovery_timeout_s - (self._clock() - self._opened_at)
                raise CircuitBreakerOpenError(self.name, remaining)
            if st == "half_open":
                if self._half_open_in_flight:
                    raise CircuitBreakerOpenError(self.name, 1.0)
                self._half_open_in_flight = True
                is_probe = True
        try:
            result = fn()
        except Exception:
            with self._lock:
                self._failures += 1
                if is_probe:
                    self._half_open_in_flight = False
                if is_probe or self._failures >= self.failure_threshold:
                    if self._state != "open":
                        CB_TRIPS.labels(self.name).inc()
                    self._state = "open"
                    self._opened_at = self._clock()
                    CB_STATE.labels(self.name).set(STATE_CODE["open"])
            raise
        except BaseException:
            if is_probe:
                with self._lock:
                    self._half_open_in_flight = False
            raise
        with self._lock:
            self._failures = 0
            self._state = "closed"
            self._half_open_in_flight = False
            CB_STATE.labels(self.name).set(STATE_CODE["closed"])
        return result

    def reset(self) -> None:
        with self._lock:
            self._failures = 0
            self._state = "closed"
            self._opened_at = 0.0
            self._half_open_in_flight = False
            CB_STATE.labels(self.name).set(0)
