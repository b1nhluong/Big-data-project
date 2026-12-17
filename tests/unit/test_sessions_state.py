import pandas as pd

from streaming.sessions import STATE_SCHEMA, make_state_func


class FakeState:
    """Giả lập GroupState của Spark để test logic state thuần Python."""

    def __init__(self):
        self.value, self.timeout, self.hasTimedOut, self.removed = None, None, False, False

    @property
    def exists(self):
        return self.value is not None

    @property
    def get(self):
        return self.value

    def update(self, v):
        assert len(v) == len(STATE_SCHEMA.names)
        self.value = v

    def remove(self):
        self.value, self.removed = None, True

    def getCurrentWatermarkMs(self):
        return 0

    def setTimeoutTimestamp(self, ts):
        self.timeout = ts


def batch(rows):
    return iter([pd.DataFrame(rows, columns=["ts_ms", "event_type", "product_id", "price", "cat_l1", "user_key"])])


def run(func, state, rows):
    return pd.concat(list(func(("sess",), batch(rows), state)))


def test_cart_abandonment_on_timeout():
    f = make_state_func(gap_ms=30 * 60_000, bot_max_views=300, bot_max_vps=2.0, bot_min_events=30)
    st = FakeState()
    out = run(f, st, [(0, "view", 1, 10.0, "kids", "u"), (60_000, "cart", 1, 10.0, "kids", "u")])
    assert list(out.kind) == ["snapshot"]
    assert out.iloc[0].n_carts == 1 and st.timeout == 60_000 + 30 * 60_000
    st.hasTimedOut = True
    out = pd.concat(list(f(("sess",), iter([]), st)))
    assert set(out.kind) == {"closed", "alert_cart_abandoned"} and st.removed


def test_no_abandon_alert_when_purchased():
    f = make_state_func(30 * 60_000, 300, 2.0, 30)
    st = FakeState()
    run(f, st, [(0, "cart", 1, 10.0, "kids", "u"), (1000, "purchase", 1, 10.0, "kids", "u")])
    st.hasTimedOut = True
    out = pd.concat(list(f(("sess",), iter([]), st)))
    assert list(out.kind) == ["closed"]


def test_bot_alert_once():
    f = make_state_func(30 * 60_000, 300, 2.0, 30)
    st = FakeState()
    rows = [(i * 200, "view", i, 1.0, "x", "u") for i in range(40)]     # 5 lượt/giây
    out = run(f, st, rows)
    assert "alert_bot" in set(out.kind)
    out2 = run(f, st, [(9000, "view", 99, 1.0, "x", "u")])
    assert "alert_bot" not in set(out2.kind), "chỉ cảnh báo bot một lần mỗi phiên"


def test_features_frozen_after_purchase():
    f = make_state_func(30 * 60_000, 300, 2.0, 30)
    st = FakeState()
    out = run(f, st, [(0, "view", 1, 10.0, "k", "u"), (1, "purchase", 1, 10.0, "k", "u"),
                      (2, "view", 2, 50.0, "k", "u")])
    snap = out[out.kind == "snapshot"].iloc[0]
    assert snap.n_views == 1 and snap.n_purchases == 1 and snap.max_price == 10.0
