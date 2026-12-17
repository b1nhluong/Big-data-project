"""[TV3] Sinh dashboard Grafana dạng JSON (dễ review trong PR hơn sửa JSON tay).

    python dashboards/grafana/build.py   -> streaming-ops.json, realtime-business.json
Nạp vào Grafana: make grafana-dashboards (tạo ConfigMap có label grafana_dashboard=1).
"""
import json
from pathlib import Path

HERE = Path(__file__).parent


def ts_panel(pid, title, exprs, x, y, w=12, h=8, unit="short", ds="Prometheus"):
    return {"id": pid, "type": "timeseries", "title": title,
            "datasource": {"type": "prometheus", "uid": ds} if ds == "Prometheus" else ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": leg} for i, (e, leg) in enumerate(exprs)]}


def stat_panel(pid, title, expr, x, y, unit="short"):
    return {"id": pid, "type": "stat", "title": title, "datasource": {"type": "prometheus", "uid": "Prometheus"},
            "gridPos": {"x": x, "y": y, "w": 6, "h": 4}, "fieldConfig": {"defaults": {"unit": unit}},
            "targets": [{"refId": "A", "expr": expr}]}


def dashboard(uid, title, panels, refresh="10s"):
    return {"uid": uid, "title": title, "tags": ["shoppulse"], "timezone": "browser", "refresh": refresh,
            "schemaVersion": 39, "time": {"from": "now-1h", "to": "now"}, "panels": panels}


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

CASS = {"type": "hadesarchitect-cassandra-datasource", "uid": "Cassandra"}


def cql_panel(pid, title, query, x, y, w=12, h=9, kind="timeseries"):
    return {"id": pid, "type": kind, "title": title, "datasource": CASS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [{"refId": "A", "datasource": CASS, "queryType": "query", "rawQuery": True, "target": query}]}


biz = dashboard("shoppulse-realtime", "ShopPulse — Kinh doanh realtime (speed layer)", [
    cql_panel(1, "Doanh thu/phút — điện tử (hôm nay)",
              "SELECT cat_l1, revenue, window_start FROM shoppulse.kpi_minute "
              "WHERE day = todate(now()) AND cat_l1 = 'electronics'", 0, 0),
    cql_panel(2, "Lượt xem/phút — điện tử", "SELECT cat_l1, views, window_start FROM shoppulse.kpi_minute "
              "WHERE day = todate(now()) AND cat_l1 = 'electronics'", 12, 0),
    cql_panel(3, "Cảnh báo bỏ giỏ mới nhất", "SELECT event_ts, session_id, detail FROM shoppulse.alerts_by_day "
              "WHERE day = todate(now()) AND alert_type = 'alert_cart_abandoned' LIMIT 50", 0, 9, kind="table"),
    cql_panel(4, "Nghi vấn bot", "SELECT event_ts, session_id, detail FROM shoppulse.alerts_by_day "
              "WHERE day = todate(now()) AND alert_type = 'alert_bot' LIMIT 50", 12, 9, kind="table"),
], refresh="30s")

for name, d in {"streaming-ops.json": ops, "realtime-business.json": biz}.items():
    (HERE / name).write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    print("->", HERE / name)
