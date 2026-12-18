"""Render a reviewed Spark batch manifest entirely offline."""
from __future__ import annotations

import argparse
import re
import shlex
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
DNS_LABEL = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,38}[a-z0-9])?")
SMOKE = {"ingestion/csv_to_parquet.py", "batch/silver.py", "batch/gold_kpis.py", "batch/reconciliation.py"}
BATCH = SMOKE | {
    "ingestion/promotions.py", "batch/compaction.py", "batch/eda.py",
    "batch/gold_customers.py", "batch/gold_products.py", "batch/optimization.py",
    "batch/format_benchmark.py", "batch/rdd_vs_dataframe.py",
    "batch/bronze_layout_benchmark.py", "batch/reconciliation.py",
    "ml/purchase_propensity.py", "ml/als_recommender.py", "ml/segmentation.py",
    "ml/product_graph.py", "ml/timeseries.py", "ml/stats.py",
    "serving/export_serving.py", "mapreduce/export_input.py",
}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--job", required=True)
    ap.add_argument("--script", required=True, choices=sorted(x for x in BATCH if (ROOT / x).is_file()))
    ap.add_argument("--args", default="")
    ap.add_argument("--executors", type=int, choices=(1, 2), default=1)
    ap.add_argument("--profile", choices=("smoke", "full"), default="full")
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()
    smoke = args.smoke or args.profile == "smoke"
    if not DNS_LABEL.fullmatch(args.job):
        ap.error("--job phải là nhãn DNS 1–40 ký tự (a-z, 0-9, dấu gạch ở giữa)")
    if smoke and (args.script not in SMOKE or args.executors != 1):
        ap.error("Smoke chỉ cho phép bốn entrypoint nền (bronze/silver/gold_kpis/reconciliation) và một executor")
    try:
        arguments = shlex.split(args.args)
    except ValueError as exc:
        ap.error(f"--args không hợp lệ: {exc}")
    cfg = yaml.safe_load((ROOT / "infra/k8s/spark/batch-template.yaml").read_text(encoding="utf-8"))
    cfg["metadata"]["name"] = args.job
    cfg["metadata"]["labels"]["scope"] = "smoke-a" if smoke else "full"
    spec = cfg["spec"]
    spec["mainApplicationFile"] = f"local:///opt/shoppulse/{args.script}"
    spec["arguments"] = arguments
    spec["executor"]["instances"] = args.executors
    if smoke:
        smoke_envs = [
            {"name": "SHOPPULSE_LAKE_ROOT", "value": "hdfs://hdfs-namenode.storage.svc.cluster.local:8020/shoppulse/lake-smoke"},
            {"name": "SHOPPULSE_CHECKPOINT_ROOT", "value": "hdfs://hdfs-namenode.storage.svc.cluster.local:8020/shoppulse/checkpoints-smoke"},
            {"name": "SHOPPULSE_SINK_MODE", "value": "local"},
        ]
        for role in ("driver", "executor"):
            spec[role]["env"].extend(smoke_envs)
    else:
        spec["executor"]["memory"] = "1536m"
        for role in ("driver", "executor"):
            spec[role]["env"] = [x for x in spec[role]["env"]
                                 if x["name"] not in {"SHOPPULSE_HIVE_METASTORE_URI", "PII_SALT"}]
            spec[role]["envFrom"] = [{"secretRef": {"name": "shoppulse-secrets"}}]
    print(yaml.safe_dump(cfg, sort_keys=False), end="")


if __name__ == "__main__":
    main()
