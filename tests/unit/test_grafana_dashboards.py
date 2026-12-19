"""Dashboard Grafana: UID datasource khớp file values của Helm, truy vấn dùng đúng bảng và cột."""
import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
BIZ = json.loads((ROOT / "dashboards/grafana/realtime-business.json").read_text(encoding="utf-8"))
OPS = json.loads((ROOT / "dashboards/grafana/streaming-ops.json").read_text(encoding="utf-8"))


def test_datasource_uids_match_cluster():
    values = yaml.safe_load((ROOT / "infra/k8s/monitoring/kube-prometheus-stack-values.yaml").read_text(encoding="utf-8"))
    uid = next(d["uid"] for d in values["grafana"]["additionalDataSources"] if d["name"] == "Cassandra")
    assert {p["datasource"]["uid"] for p in BIZ["panels"]} == {uid}
    assert {t["datasource"]["uid"] for p in BIZ["panels"] for t in p["targets"]} == {uid}
    assert {p["datasource"]["uid"] for p in OPS["panels"]} == {"prometheus"}


def test_business_queries_hit_partitions_of_kpi_minute():
    schema = (ROOT / "serving/cassandra/schema.cql").read_text(encoding="utf-8")
    table = re.search(r"TABLE IF NOT EXISTS kpi_minute \((.*?)PRIMARY KEY", schema, re.DOTALL).group(1)
    columns = set(re.findall(r"(\w+) (?:date|text|timestamp|bigint|double)", table))
    for panel in BIZ["panels"]:
        for target in panel["targets"]:
            cql = target["target"]
            assert cql.startswith("SELECT cat_l1, ")
            assert "shoppulse.kpi_minute WHERE day = '${day}' AND cat_l1 " in cql
            assert "ALLOW FILTERING" not in cql
            assert set(re.findall(r"(?:sum\(|CAST\()(\w+)", cql)) <= columns
