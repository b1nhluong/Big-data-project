"""[TV3] Sinh dashboard Grafana dạng JSON (dễ review trong PR hơn sửa JSON tay).

    python dashboards/grafana/build.py   -> streaming-ops.json, realtime-business.json
Nạp vào Grafana: make grafana-dashboards (tạo ConfigMap có label grafana_dashboard=1).
"""
import json
from pathlib import Path

HERE = Path(__file__).parent

# UID datasource phải khớp Grafana trên cụm. "prometheus" là mặc định của kube-prometheus-stack.
# Của Cassandra là "P" + 16 ký tự đầu sha256("Cassandra"): Grafana tự sinh từ tên, nên cố định,
# và được ghi rõ lại trong infra/k8s/monitoring/kube-prometheus-stack-values.yaml.
PROM_UID = "prometheus"
CASS_UID = "PE3297E400DFF12FE"


def ts_panel(pid, title, exprs, x, y, w=12, h=8, unit="short", ds="Prometheus"):
    return {"id": pid, "type": "timeseries", "title": title,
            "datasource": {"type": "prometheus", "uid": PROM_UID} if ds == "Prometheus" else ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": leg} for i, (e, leg) in enumerate(exprs)]}


def stat_panel(pid, title, expr, x, y, unit="short"):
    return {"id": pid, "type": "stat", "title": title, "datasource": {"type": "prometheus", "uid": PROM_UID},
            "gridPos": {"x": x, "y": y, "w": 6, "h": 4}, "fieldConfig": {"defaults": {"unit": unit}},
            "targets": [{"refId": "A", "expr": expr}]}


def dashboard(uid, title, panels, refresh="10s", time=("now-1h", "now"), timezone="browser", variables=()):
    return {"uid": uid, "title": title, "tags": ["shoppulse"], "timezone": timezone, "refresh": refresh,
            "schemaVersion": 39, "time": {"from": time[0], "to": time[1]},
            "templating": {"list": list(variables)}, "panels": panels}


ops = dashboard("shoppulse-ops", "ShopPulse — Streaming & hạ tầng", [
    stat_panel(1, "Sự kiện vào/giây (tổng)", "sum(shoppulse_stream_input_rows_per_second{query='kpi_minute'})", 0, 0),
    stat_panel(2, "Consumer lag (events)", "sum(kafka_consumergroup_lag{topic='shoppulse.events'})", 6, 0),
    stat_panel(3, "Watermark trễ (s)", "max(shoppulse_stream_watermark_lag_seconds)", 12, 0, "s"),
    stat_panel(4, "Partition thiếu bản sao", "sum(kafka_server_replicamanager_underreplicatedpartitions)", 18, 0),
    ts_panel(5, "Tốc độ vào vs xử lý theo query", [
        ("shoppulse_stream_input_rows_per_second", "vào {{query}}"),
        ("shoppulse_stream_processed_rows_per_second", "xử lý {{query}}")], 0, 4),
    ts_panel(6, "Thời gian micro-batch", [("shoppulse_stream_batch_duration_ms", "{{query}}")], 12, 4, unit="ms"),
    ts_panel(7, "Consumer lag theo group", [
        ("sum by (consumergroup) (kafka_consumergroup_lag{topic='shoppulse.events'})", "{{consumergroup}}")], 0, 12),
    ts_panel(8, "Số dòng state & bộ nhớ state", [
        ("shoppulse_stream_state_rows", "rows {{query}}"),
        ("shoppulse_stream_state_memory_bytes / 1e6", "MB {{query}}")], 12, 12),
    ts_panel(9, "Sự kiện trễ bị watermark loại (/s)", [
        ("rate(shoppulse_stream_rows_dropped_by_watermark_total[5m])", "{{query}}")], 0, 20),
    ts_panel(10, "Kafka: bytes vào/giây theo topic", [
        ("sum by (topic) (kafka_server_brokertopicmetrics_bytesinpersec_rate)", "{{topic}}")], 12, 20, unit="Bps"),
    ts_panel(11, "API p50 / p95", [
        ("histogram_quantile(0.5, sum by (le) (rate(shoppulse_api_latency_seconds_bucket[5m])))", "p50"),
        ("histogram_quantile(0.95, sum by (le) (rate(shoppulse_api_latency_seconds_bucket[5m])))", "p95")],
        0, 28, unit="s"),
    ts_panel(12, "Bộ nhớ pod theo namespace", [
        ("sum by (namespace) (container_memory_working_set_bytes{namespace=~'kafka|storage|compute|serving'})",
         "{{namespace}}")], 12, 28, unit="bytes"),
])

CASS = {"type": "hadesarchitect-cassandra-datasource", "uid": CASS_UID}

# Fixture REES46 5.000 sự kiện: 00:00-00:31 UTC ngày 2019-11-01. Khi chạy dữ liệu khác,
# đổi ô "Ngày" trên dashboard và khung thời gian ở góc phải, không cần sửa file này.
FIXTURE_DAY = "2019-11-01"
FIXTURE_RANGE = (f"{FIXTURE_DAY}T00:00:00.000Z", f"{FIXTURE_DAY}T00:32:00.000Z")
DAY_VAR = {"name": "day", "label": "Ngày (UTC)", "type": "textbox", "query": FIXTURE_DAY,
           "current": {"text": FIXTURE_DAY, "value": FIXTURE_DAY},
           "options": [{"text": FIXTURE_DAY, "value": FIXTURE_DAY, "selected": True}]}

# Mọi danh mục cấp 1 của REES46 ("unknown" = sự kiện không có category_code).
CATEGORIES = ("accessories", "apparel", "appliances", "auto", "computers", "construction", "country_yard",
              "electronics", "furniture", "kids", "medicine", "sport", "stationery", "unknown")
ALL_DAY = ("FROM shoppulse.kpi_minute WHERE day = '${day}' AND cat_l1 IN ("
           + ", ".join(f"'{c}'" for c in CATEGORIES) + ")")


def per_minute(metric, cat, alias="{{cat_l1}}"):
    """Một truy vấn = một partition (day, cat_l1). Plugin đòi thứ tự cột: tên chuỗi, giá trị, thời gian."""
    cql = (f"SELECT cat_l1, CAST({metric} AS double) AS {metric}, window_start FROM shoppulse.kpi_minute "
           f"WHERE day = '${{day}}' AND cat_l1 = '{cat}' ORDER BY window_start ASC")
    return cql, alias


def cql_panel(pid, title, queries, x, y, w=12, h=9, kind="timeseries", unit="short", **extra):
    return {"id": pid, "type": kind, "title": title, "datasource": CASS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": unit, **extra.pop("defaults", {})}, "overrides": extra.pop("overrides", [])},
            "targets": [{"refId": chr(65 + i), "datasource": CASS, "queryType": "query", "rawQuery": True,
                         "target": q, "alias": alias} for i, (q, alias) in enumerate(queries)], **extra}


def total_panel(pid, title, metric, x, unit="locale", decimals=0):
    return cql_panel(pid, title, [(f"SELECT cat_l1, sum({metric}) AS total {ALL_DAY}", "")], x, 0, w=6, h=4,
                     kind="stat", unit=unit, defaults={"decimals": decimals, "color": {"mode": "fixed", "fixedColor": "green"}},
                     options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^total$/", "values": False},
                              "colorMode": "value", "graphMode": "none", "textMode": "value"})


BARS = {"custom": {"drawStyle": "bars", "fillOpacity": 70, "lineWidth": 1,
                   "stacking": {"mode": "normal", "group": "A"}}}
LINES = {"custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 8, "showPoints": "never"}}

biz = dashboard("shoppulse-realtime", "ShopPulse — Kinh doanh realtime (speed layer)", [
    total_panel(1, "Tổng lượt xem", "views", 0),
    total_panel(2, "Tổng lượt thêm giỏ", "carts", 6),
    total_panel(3, "Tổng lượt mua", "purchases", 12),
    total_panel(4, "Tổng doanh thu", "revenue", 18, unit="prefix:$", decimals=2),
    cql_panel(5, "Lượt xem/phút theo nhóm hàng",
              [per_minute("views", c) for c in ("electronics", "appliances", "furniture", "computers", "apparel")],
              0, 4, defaults=LINES),
    cql_panel(6, "Doanh thu/phút theo nhóm hàng",
              [per_minute("revenue", c) for c in ("electronics", "computers", "furniture")],
              12, 4, unit="currencyUSD", defaults=BARS),
    cql_panel(7, "Thêm giỏ và mua/phút — điện tử (cột chồng)",
              [per_minute("carts", "electronics", "thêm giỏ"), per_minute("purchases", "electronics", "mua")],
              0, 13, defaults={**BARS, "decimals": 0}),
    cql_panel(8, "Tổng hợp theo nhóm hàng",
              [(("SELECT cat_l1, sum(views) AS views, sum(carts) AS carts, sum(purchases) AS purchases, "
                 f"sum(revenue) AS revenue {ALL_DAY} GROUP BY day, cat_l1"), "")],
              12, 13, kind="table", unit="locale", defaults={"custom": {"minWidth": 80}},
              overrides=[{"matcher": {"id": "byName", "options": "Doanh thu"},
                          "properties": [{"id": "unit", "value": "prefix:$"}, {"id": "decimals", "value": 2}]}],
              # plugin trả mỗi danh mục một frame -> gộp thành một bảng
              transformations=[
                  {"id": "merge", "options": {}},
                  {"id": "organize", "options": {"renameByName": {
                      "cat_l1": "Nhóm hàng", "views": "Lượt xem", "carts": "Thêm giỏ",
                      "purchases": "Lượt mua", "revenue": "Doanh thu"}}},
                  {"id": "sortBy", "options": {"sort": [{"field": "Lượt xem", "desc": True}]}}]),
], refresh="", time=FIXTURE_RANGE, timezone="utc", variables=[DAY_VAR])

for name, d in {"streaming-ops.json": ops, "realtime-business.json": biz}.items():
    (HERE / name).write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    print("->", HERE / name)
