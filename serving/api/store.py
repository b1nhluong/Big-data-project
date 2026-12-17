"""[TV4] Tầng truy cập dữ liệu cho API: Cassandra + Redis (cụm) hoặc Parquet (local/test)."""
from __future__ import annotations

import hashlib
import os
from functools import lru_cache
from typing import Protocol

from serving.api.circuit_breaker import CircuitBreaker
from shoppulse.config import Config


def user_key_of(user_id: int, salt: str) -> str:
    """Phải khớp F.sha2(concat(salt, user_id), 256) trong batch/silver.py."""
    return hashlib.sha256(f"{salt}{user_id}".encode()).hexdigest()


class Store(Protocol):
    def recommendations(self, user_key: str, k: int) -> list[dict]: ...
    def trending(self, k: int) -> list[dict]: ...
    def also_viewed(self, product_id: int, k: int) -> list[dict]: ...
    def session_score(self, session_id: str) -> dict | None: ...
    def customer_profile(self, user_key: str) -> dict | None: ...
    def ping(self) -> bool: ...
    def circuit_status(self) -> dict[str, str]: ...


class CassandraStore:
    def __init__(self, cfg: Config):
        import redis
        from cassandra import ConsistencyLevel
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

        auth = PlainTextAuthProvider(os.environ.get("CASSANDRA_USERNAME", "dashboard_reader"),
                                     os.environ.get("CASSANDRA_PASSWORD", ""))
        # LOCAL_ONE: API ưu tiên độ trễ; dữ liệu gợi ý thay đổi theo ngày nên đọc bản cũ không sao
        profile = ExecutionProfile(load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1")),
                                   consistency_level=ConsistencyLevel.LOCAL_ONE, request_timeout=2.0)
        self.cluster = Cluster([cfg.cassandra_host], auth_provider=auth,
                               execution_profiles={EXEC_PROFILE_DEFAULT: profile})
        self.session = self.cluster.connect(cfg.cassandra_keyspace)
        self.redis = redis.Redis(host=cfg.redis_host, port=int(cfg.get("redis_port", 6379)),
                                 password=os.environ.get("REDIS_PASSWORD"), decode_responses=True,
                                 socket_timeout=1)
        p = self.session.prepare
        self.q_recs = p("SELECT rank, product_id, score FROM recs_by_user WHERE user_key = ? LIMIT ?")
        self.q_also = p("SELECT rank, other_product_id, weight FROM also_viewed_by_product WHERE product_id = ? LIMIT ?")
        self.q_sess = p("SELECT * FROM live_sessions WHERE session_id = ?")
        self.q_prof = p("SELECT * FROM customer_profile WHERE user_key = ?")
        self.cb_cassandra = CircuitBreaker("cassandra", failure_threshold=5, recovery_timeout_s=30.0)
        self.cb_redis = CircuitBreaker("redis", failure_threshold=5, recovery_timeout_s=15.0)

    def recommendations(self, user_key, k):
        rows = self.cb_cassandra.call(lambda: list(self.session.execute(self.q_recs, (user_key, k))))
        return [{"rank": r.rank, "product_id": r.product_id, "score": r.score} for r in rows]

    def trending(self, k):
        pairs = self.cb_redis.call(lambda: self.redis.zrevrange("trending:latest", 0, k - 1, withscores=True))
        return [{"rank": i + 1, "product_id": int(m), "score": s} for i, (m, s) in enumerate(pairs)]

    def also_viewed(self, product_id, k):
        rows = self.cb_cassandra.call(lambda: list(self.session.execute(self.q_also, (product_id, k))))
        return [{"rank": r.rank, "product_id": r.other_product_id, "weight": r.weight} for r in rows]

    def session_score(self, session_id):
        row = self.cb_cassandra.call(lambda: self.session.execute(self.q_sess, (session_id,)).one())
        return dict(row._asdict()) if row else None

    def customer_profile(self, user_key):
        row = self.cb_cassandra.call(lambda: self.session.execute(self.q_prof, (user_key,)).one())
        return dict(row._asdict()) if row else None

    def ping(self):
        self.cb_cassandra.call(lambda: self.session.execute("SELECT now() FROM system.local"))
        return bool(self.cb_redis.call(self.redis.ping))

    def circuit_status(self) -> dict[str, str]:
        return {"cassandra": self.cb_cassandra.state, "redis": self.cb_redis.state}


class ParquetStore:
    """Dùng khi chạy local: đọc thẳng các bảng gold/serving bằng pandas."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._df = lru_cache(maxsize=16)(self._read_df)

    def _read_df(self, layer: str, name: str):
        import pandas as pd
        path = self.cfg.lake(layer, name)
        return pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame()

    def recommendations(self, user_key, k):
        df = self._df("gold", "recommendations")
        if df.empty:
            return []
        rows = df[df.user_key == user_key].sort_values("rank").head(k)
        return [{"rank": int(r["rank"]), "product_id": int(r.product_id), "score": float(r.score)}
                for _, r in rows.iterrows()]

    def trending(self, k):
        df = self._df("serving", "trending")
        if df.empty:
            return []
        latest = df[df.window_end == df.window_end.max()].sort_values(["batch_id", "rank"], ascending=[False, True])
        latest = latest.drop_duplicates("product_id").head(k)
        return [{"rank": i + 1, "product_id": int(r.product_id), "score": float(r.score)}
                for i, (_, r) in enumerate(latest.iterrows())]

    def also_viewed(self, product_id, k):
        df = self._df("gold", "also_viewed")
        if df.empty:
            return []
        rows = df[df.product_id == product_id].sort_values("rank").head(k)
        return [{"rank": int(r["rank"]), "product_id": int(r.other_product_id), "weight": int(r.weight)}
                for _, r in rows.iterrows()]

    def session_score(self, session_id):
        df = self._df("serving", "live_sessions")
        if df.empty:
            return None
        rows = df[df.session_id == session_id].sort_values("batch_id")
        return None if rows.empty else {k: (v.item() if hasattr(v, "item") else v)
                                        for k, v in rows.iloc[-1].to_dict().items()}

    def customer_profile(self, user_key):
        df = self._df("gold", "customer_clusters")
        if df.empty:
            return None
        rows = df[df.user_key == user_key]
        return None if rows.empty else {k: (v.item() if hasattr(v, "item") else v)
                                        for k, v in rows.iloc[0].to_dict().items()}

    def ping(self):
        return True

    def circuit_status(self) -> dict[str, str]:
        return {"parquet": "closed"}


def make_store(cfg: Config) -> Store:
    return CassandraStore(cfg) if cfg.get("sink_mode") == "k8s" else ParquetStore(cfg)
