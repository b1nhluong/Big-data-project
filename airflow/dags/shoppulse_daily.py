"""[TV2] DAG hằng đêm của batch layer ShopPulse (Airflow thay cho Oozie — slide 2).

Luồng theo ngày sự kiện do người vận hành khai báo (không tự lấy ngày chạy):
  load_promotions ─┐
                   ├─> silver ─> [gold_kpis, gold_customers, gold_products]
  compaction ──────┘                    │
         ┌──────────────────────────────┘
         ├─> ml_propensity, ml_als, ml_segmentation, ml_product_graph, ml_timeseries, ml_stats
         ├─> reconciliation (đối soát speed vs batch)
         └─> export_serving (gold -> Cassandra)

Mỗi task là một SparkApplication (airflow/dags/templates/spark_batch.yaml) chạy trên K8s;
retry 2 lần, SLA 2 giờ, thông báo khi lỗi qua log/Prometheus (Airflow StatsD exporter).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.models.param import Param
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import (
    SparkKubernetesOperator,
)

from airflow import DAG

DEFAULT_ARGS = {
    "owner": "shoppulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(hours=2),
}


def spark_task(dag: DAG, job: str, script: str, args: list[str] | None = None, executors: int = 1, *, filter_event_date: bool = False):
    return SparkKubernetesOperator(
        task_id=job,
        namespace="compute",
        application_file="templates/spark_batch.yaml",
        params={"job": job.replace("_", "-"), "script": script, "args": args or [], "executors": executors,
                "filter_event_date": filter_event_date},
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
        dag=dag,
    )


with DAG(
    dag_id="shoppulse_daily",
    description="Batch layer: silver -> gold -> ML -> đối soát -> serving",
    schedule=None,                     # nạp đúng kỳ lịch sử bằng event_date thủ công
    start_date=datetime(2026, 9, 28, tzinfo=timezone.utc),
    params={"event_date": Param(type="string", format="date")},
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    tags=["shoppulse", "batch"],
    template_searchpath=[str(Path(__file__).resolve().parent)],
) as dag:
    promotions = spark_task(dag, "load_promotions", "ingestion/promotions.py", ["load"], 1)
    compaction = spark_task(dag, "compaction", "batch/compaction.py", ["--table", "silver/events"], 2)
    silver = spark_task(dag, "silver", "batch/silver.py", filter_event_date=True)
    gold = [spark_task(dag, "gold_kpis", "batch/gold_kpis.py"),
            spark_task(dag, "gold_customers", "batch/gold_customers.py"),
            spark_task(dag, "gold_products", "batch/gold_products.py")]
    ml = [spark_task(dag, "ml_propensity", "ml/purchase_propensity.py"),
          spark_task(dag, "ml_als", "ml/als_recommender.py"),
          spark_task(dag, "ml_segmentation", "ml/segmentation.py", executors=2),
          spark_task(dag, "ml_product_graph", "ml/product_graph.py", ["--engine", "graphframes"]),
          spark_task(dag, "ml_timeseries", "ml/timeseries.py", executors=2),
          spark_task(dag, "ml_stats", "ml/stats.py", executors=2)]
    reconciliation = spark_task(dag, "reconciliation", "batch/reconciliation.py", executors=2)
    export = spark_task(dag, "export_serving", "serving/export_serving.py", executors=2)

    promotions >> silver >> compaction >> gold
    gold[1] >> ml[2]                  # KMeans cần customer_rfm
    gold[2] >> ml[3]                  # đồ thị cần coview_pairs
    gold[0] >> ml[4]                  # time series cần daily_kpis
    silver >> [ml[0], ml[1]]
    ml[0] >> ml[5]                    # stats đọc session_features
    silver >> reconciliation
    [ml[1], ml[2], ml[3]] >> export
