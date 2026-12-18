# ShopPulse — lệnh thường dùng. `make help` để xem danh sách.
SHELL := /bin/bash
PY ?= python3
K = kubectl --context "$$KUBE_CONTEXT"
H = helm --kube-context "$$KUBE_CONTEXT"
STREAM_GROUP ?= smoke
EXECUTORS ?= 1
BATCH_PROFILE ?= full
export KUBE_CONTEXT CONFIRM_CLUSTER STREAM_GROUP BATCH_PROFILE EXECUTORS JOB SCRIPT ARGS SMOKE_CSV HISTORY_CSV
export STRIMZI_CHART_VERSION SPARK_OPERATOR_CHART_VERSION TRINO_CHART_VERSION AIRFLOW_CHART_VERSION AIRFLOW_GIT_REF
export PROMETHEUS_CHART_VERSION LOKI_CHART_VERSION PROMTAIL_CHART_VERSION SUPERSET_CHART_VERSION
export PYTHONPATH := $(CURDIR)
# macOS Apple Silicon: /usr/libexec/java_home -v 17 không tìm thấy openjdk@17 của Homebrew
ifneq ($(wildcard /opt/homebrew/opt/openjdk@17/bin/java),)
  export JAVA_HOME ?= /opt/homebrew/opt/openjdk@17
  export PATH := $(JAVA_HOME)/bin:$(PATH)
endif

help:  ## Liệt kê lệnh
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-22s\033[0m %s\n",$$1,$$2}'

# ---------------------------------------------------------------- phát triển local
venv:  ## Tạo môi trường Python (cần Java 17)
	"$(PY)" -m venv .venv
	.venv/bin/python -m pip install -r requirements-dev.txt

lint:  ## Kiểm tra mã nguồn
	ruff check --no-cache .

test:  ## Chạy toàn bộ test (unit + integration, ~1 phút)
	"$(PY)" -m pytest

sample-data:  ## Sinh dữ liệu mẫu REES46 trong thư mục mới
	PYTHON="$(PY)" DATA_ONLY=1 bash scripts/run_local_pipeline.sh

local-pipeline:  ## Chạy smoke local cô lập qua 2 luồng; không ghi raw/benchmark
	PYTHON="$(PY)" bash scripts/run_local_pipeline.sh

api-local:  ## Chạy API trên dữ liệu local: http://localhost:8000/docs
	@test -n "$$SHOPPULSE_LAKE_ROOT" || { echo "Cần SHOPPULSE_LAKE_ROOT" >&2; exit 2; }
	"$(PY)" -m uvicorn serving.api.app:app --host 127.0.0.1 --port 8000

download-data:  ## Tắt tải tự động, xem hướng dẫn dữ liệu
	@echo "Dùng CSV được chuẩn bị riêng; Make không tự tải hoặc ghi đè raw." >&2
	@exit 2

# ---------------------------------------------------------------- image
images:  ## Build image Docker (đúng kiến trúc của máy đang chạy: amd64 hoặc arm64)
	docker build -f infra/docker/hadoop/Dockerfile -t shoppulse/hadoop:3.4.1 .
	docker build -f infra/docker/spark/Dockerfile -t shoppulse/spark:1.0-ab .
	docker build -f serving/api/Dockerfile -t shoppulse/api:1.0 .
	docker build -f infra/docker/replayer/Dockerfile -t shoppulse/replayer:1.0-ab .
	docker build -f infra/docker/hive-metastore/Dockerfile -t shoppulse/hive-metastore:4.0.1 .
	docker build -f infra/docker/hadoop-python/Dockerfile -t shoppulse/hadoop-python:3.4.1 .

images-k3s: cluster-guard  ## Nạp image vào containerd của k3s — chạy trên TỪNG node (không cần registry)
	@set -eo pipefail; for i in hadoop:3.4.1 spark:1.0-ab api:1.0 replayer:1.0-ab hive-metastore:4.0.1 hadoop-python:3.4.1; do \
	  docker save shoppulse/$$i | sudo k3s ctr images import -; done

# ---------------------------------------------------------------- Kubernetes
helm-repos: cluster-guard
	helm repo add strimzi https://strimzi.io/charts/
	helm repo add spark-operator https://kubeflow.github.io/spark-operator
	helm repo add trino https://trinodb.github.io/charts
	helm repo add apache-airflow https://airflow.apache.org
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
	helm repo add grafana https://grafana.github.io/helm-charts
	helm repo add superset https://apache.github.io/superset
	helm repo update

k8s-secrets: cluster-guard  ## Chỉ kiểm tên Secret smoke, không lấy nội dung
	$(K) -n compute get secret shoppulse-secrets replayer-kafka -o name

k8s-core: cluster-guard  ## Kafka + HDFS; không tự cài serving hay kích hoạt backup
	@test -n "$$STRIMZI_CHART_VERSION" || { echo "Thiếu STRIMZI_CHART_VERSION" >&2; exit 2; }
	$(K) apply -f infra/k8s/00-namespaces.yaml
	$(K) apply -f infra/k8s/security/network-policies.yaml
	$(H) upgrade --install strimzi strimzi/strimzi-kafka-operator --version "$$STRIMZI_CHART_VERSION" -n kafka \
	  -f infra/k8s/kafka/strimzi-values.yaml --wait --timeout 10m
	$(K) wait --for=condition=Established crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io \
	  crd/kafkatopics.kafka.strimzi.io crd/kafkausers.kafka.strimzi.io --timeout=120s
	$(K) apply -f infra/k8s/kafka/kafka-cluster.yaml -f infra/k8s/kafka/topics.yaml -f infra/k8s/kafka/users.yaml
	$(K) apply -f infra/k8s/hdfs/hdfs.yaml
	$(K) -n kafka wait kafka/shoppulse --for=condition=Ready --timeout=600s
	$(K) -n kafka wait kafkatopic/shoppulse.events kafkatopic/shoppulse.smoke.events kafkauser/spark kafkauser/replayer --for=condition=Ready --timeout=300s
	$(K) -n storage wait job/hdfs-init --for=condition=Complete --timeout=600s

k8s-compute: cluster-guard  ## Spark Operator; Airflow đi theo pha tùy chọn riêng
	@test -n "$$SPARK_OPERATOR_CHART_VERSION" || { echo "Thiếu SPARK_OPERATOR_CHART_VERSION" >&2; exit 2; }
	$(K) apply -f infra/k8s/security/rbac.yaml
	$(H) upgrade --install spark-operator spark-operator/spark-operator --version "$$SPARK_OPERATOR_CHART_VERSION" \
	  -n compute -f infra/k8s/spark/spark-operator-values.yaml --wait --timeout 10m
	$(K) wait --for=condition=Established crd/sparkapplications.sparkoperator.k8s.io --timeout=120s

k8s-monitoring: cluster-guard  ## Tầng 3: Prometheus, Grafana, Loki/Promtail, cảnh báo, dashboard
	@test -n "$$PROMETHEUS_CHART_VERSION" && test -n "$$LOKI_CHART_VERSION" && test -n "$$PROMTAIL_CHART_VERSION" || { echo "Thiếu chart versions monitor" >&2; exit 2; }
	$(H) upgrade --install monitoring prometheus-community/kube-prometheus-stack --version "$$PROMETHEUS_CHART_VERSION" -n monitoring -f infra/k8s/monitoring/kube-prometheus-stack-values.yaml
	$(H) upgrade --install loki grafana/loki --version "$$LOKI_CHART_VERSION" -n monitoring -f infra/k8s/monitoring/loki-values.yaml
	$(H) upgrade --install promtail grafana/promtail --version "$$PROMTAIL_CHART_VERSION" -n monitoring -f infra/k8s/monitoring/promtail-values.yaml
	$(K) apply -f infra/k8s/monitoring/podmonitors.yaml -f infra/k8s/monitoring/prometheus-rules.yaml
	"$(PY)" dashboards/grafana/build.py
	for f in dashboards/grafana/*.json; do n=$$(basename $$f .json); \
	  $(K) -n monitoring create configmap grafana-$$n --from-file=$$f --dry-run=client -o yaml | \
	  $(K) label --local -f - grafana_dashboard=1 -o yaml | $(K) apply -f -; done

k8s-serving: cluster-guard  ## Tầng 4: API + Superset
	@test -n "$$SUPERSET_CHART_VERSION" || { echo "Thiếu SUPERSET_CHART_VERSION" >&2; exit 2; }
	$(K) -n serving get secret shoppulse-secrets superset-shoppulse -o name
	$(K) apply -f infra/k8s/api/api.yaml
	$(H) upgrade --install superset superset/superset --version "$$SUPERSET_CHART_VERSION" -n serving -f infra/k8s/superset/values.yaml

load-history: cluster-guard  ## Stage một CSV smoke đã kiểm, không ghi đè
	@"$(PY)" scripts/validate_smoke_csv.py -- "$$SMOKE_CSV"
	$(K) -n storage exec -i hdfs-namenode-0 -- env HADOOP_USER_NAME=spark \
	  hdfs dfs -put - /shoppulse/replay/smoke.csv < "$$SMOKE_CSV"

spark-batch: compute-idle  ## Gửi đúng một job batch khi compute rảnh
	@set -eo pipefail; "$(PY)" scripts/render_spark_app.py --job "$$JOB" --script "$$SCRIPT" --args="$$ARGS" \
	  --profile "$$BATCH_PROFILE" --executors "$$EXECUTORS" | $(K) create -f -

streaming-up: compute-idle  ## Chọn đúng một nhóm: smoke HDFS, serving ou analytics
	$(K) -n compute get secret shoppulse-secrets -o name
	@case "$$STREAM_GROUP" in \
	  smoke) $(K) create -f infra/k8s/spark/smoke/stream-bronze-sink.yaml -f infra/k8s/spark/smoke/stream-kpi-minute.yaml ;; \
	  serving) $(K) create -f infra/k8s/spark/apps/stream-bronze-sink.yaml -f infra/k8s/spark/apps/stream-kpi-minute.yaml ;; \
	  analytics) $(K) create -f infra/k8s/spark/apps/stream-trending.yaml -f infra/k8s/spark/apps/stream-sessions.yaml \
	    -f infra/k8s/spark/apps/stream-category-summary.yaml ;; \
	  *) echo "STREAM_GROUP chỉ nhận smoke, serving, analytics" >&2; exit 2 ;; esac

streaming-down: cluster-guard  ## Dừng các SparkApplication của một nhóm, giữ data/checkpoint
	@case "$$STREAM_GROUP" in \
	  smoke|serving) $(K) -n compute delete sparkapplication stream-bronze-sink stream-kpi-minute --ignore-not-found ;; \
	  analytics) $(K) -n compute delete sparkapplication stream-trending stream-sessions stream-category-summary --ignore-not-found ;; \
	  *) echo "STREAM_GROUP chỉ nhận smoke, serving, analytics" >&2; exit 2 ;; esac

replay: cluster-guard  ## Chỉ chạy fixture smoke khi hai stream smoke Running, không tự xóa job cũ
	@set -eo pipefail; { $(K) -n compute get sparkapplications -o json && $(K) -n compute get pods -o json; } \
	  | "$(PY)" scripts/check_compute_phase.py --phase replay
	$(K) -n compute get secret replayer-kafka -o name
	$(K) create -f infra/k8s/jobs/replayer.yaml

replay-serving: cluster-guard  ## Phát lại fixture vào topic serving (shoppulse.events) khi stream serving Running
	@set -eo pipefail; { $(K) -n compute get sparkapplications -o json && $(K) -n compute get pods -o json; } \
	  | "$(PY)" scripts/check_compute_phase.py --phase replay-serving
	$(K) -n compute get secret replayer-kafka -o name
	$(K) create -f infra/k8s/jobs/replayer-serving.yaml

trino-tables: cluster-guard  ## Đăng ký bảng + view Lambda trong Trino
	$(K) -n serving exec -i deploy/trino-coordinator -- trino < serving/trino/tables.sql
	$(K) -n serving exec -i deploy/trino-coordinator -- trino < serving/trino/views.sql

# ---------------------------------------------------------------- thí nghiệm (tuần 9–10)
bench:  ## Gửi đúng 1 loại benchmark: JOB=optimization hoặc JOB=format-bench
	@case "$$JOB" in \
	  optimization) $(MAKE) spark-batch JOB=optimization SCRIPT=batch/optimization.py ARGS="--repeat 3" ;; \
	  format-bench) $(MAKE) spark-batch JOB=format-bench SCRIPT=batch/format_benchmark.py ARGS= ;; \
	  *) echo "Chọn JOB=optimization hoặc JOB=format-bench; đợi job hoàn tất trước khi chạy loại khác" >&2; exit 2 ;; esac

chaos-kafka chaos-driver chaos-datanode chaos-cassandra:
	@echo "$@: fault injection cần kế hoạch thử riêng, không chạy tự động trên cụm." >&2
	@exit 2

cluster-guard:
	@test "$$CONFIRM_CLUSTER" = shoppulse-smoke && test -n "$$KUBE_CONTEXT" || { \
	  echo "Cần KUBE_CONTEXT=<cụm thử riêng> và CONFIRM_CLUSTER=shoppulse-smoke" >&2; exit 2; }

compute-idle: cluster-guard
	@set -eo pipefail; { $(K) -n compute get sparkapplications -o json && $(K) -n compute get pods -o json; } \
	  | "$(PY)" scripts/check_compute_phase.py --phase idle

render-smoke:  ## Chỉ render YAML, không gọi cụm
	@"$(PY)" scripts/render_spark_app.py --job silver-smoke --script batch/silver.py --smoke

k8s-storage: cluster-guard  ## Dịch vụ mở rộng, sau khi cấp Secret storage
	$(K) -n storage get secret shoppulse-secrets -o name
	@set -eo pipefail; $(K) -n storage create configmap cassandra-schema --from-file=serving/cassandra/schema.cql \
	  --dry-run=client -o yaml | $(K) apply -f -
	@set -eo pipefail; $(K) -n storage create configmap postgres-init --from-file=infra/k8s/postgres/init/ \
	  --dry-run=client -o yaml | $(K) apply -f -
	$(K) apply -f infra/k8s/cassandra/cassandra.yaml -f infra/k8s/redis/redis.yaml -f infra/k8s/postgres/postgres.yaml
	$(K) -n storage rollout status statefulset/cassandra --timeout=900s
	$(K) -n storage rollout status statefulset/postgres --timeout=600s
	$(K) apply -f infra/k8s/cassandra/init-schema-job.yaml
	$(K) -n storage wait job/cassandra-init-schema --for=condition=Complete --timeout=600s

k8s-backup: cluster-guard  ## Mở lịch backup riêng sau khi kiểm dung lượng
	$(K) -n storage get secret shoppulse-secrets -o name
	$(K) apply -f infra/k8s/jobs/backup-cronjob.yaml

k8s-query: cluster-guard  ## Hive + Trino sau k8s-storage
	@test -n "$$TRINO_CHART_VERSION" || { echo "Thiếu TRINO_CHART_VERSION" >&2; exit 2; }
	$(K) apply -f infra/k8s/hive-metastore/hive-metastore.yaml -f infra/k8s/trino/hadoop-conf.yaml
	$(K) -n serving rollout status deployment/hive-metastore --timeout=600s
	$(H) upgrade --install trino trino/trino --version "$$TRINO_CHART_VERSION" -n serving -f infra/k8s/trino/values.yaml --wait

k8s-airflow: compute-idle  ## Scheduler riêng, chỉ pin SHA đã xuất bản
	@test -n "$$AIRFLOW_CHART_VERSION" && [[ "$$AIRFLOW_GIT_REF" =~ ^[0-9a-f]{40}$$ ]] || { \
	  echo "Cần AIRFLOW_CHART_VERSION và AIRFLOW_GIT_REF=<SHA đã xuất bản>" >&2; exit 2; }
	$(K) apply -f infra/k8s/airflow/rbac.yaml
	$(H) upgrade --install airflow apache-airflow/airflow --version "$$AIRFLOW_CHART_VERSION" -n orchestration \
	  -f infra/k8s/airflow/values.yaml --set-string "dags.gitSync.ref=$$AIRFLOW_GIT_REF" \
	  --set-string "dags.gitSync.rev=$$AIRFLOW_GIT_REF" --wait --timeout 10m

load-history-full: cluster-guard  ## Nạp một CSV YYYY-Mon.csv chỉ định; không ghi đè
	@[[ -s "$$HISTORY_CSV" && "$$HISTORY_CSV" =~ (^|/)[0-9]{4}-[A-Za-z]{3}\.csv$$ ]] \
	  || { echo "HISTORY_CSV phải là một CSV lịch sử YYYY-Mon.csv" >&2; exit 2; }
	$(K) -n storage exec -i hdfs-namenode-0 -- env HADOOP_USER_NAME=spark \
	  hdfs dfs -put - "/shoppulse/raw/$${HISTORY_CSV##*/}" < "$$HISTORY_CSV"

bronze-smoke:  ## Batch từ cùng fixture với replay (vào /shoppulse/lake-smoke)
	$(MAKE) spark-batch JOB=csv-to-parquet-smoke SCRIPT=ingestion/csv_to_parquet.py BATCH_PROFILE=smoke \
	  ARGS="--input hdfs://hdfs-namenode.storage.svc.cluster.local:8020/shoppulse/replay/smoke.csv"

reconcile-smoke:  ## Đối soát theo từng phút (day, cat_l1, window_start) trên /shoppulse/lake-smoke
	$(MAKE) spark-batch JOB=reconcile-smoke SCRIPT=batch/reconciliation.py BATCH_PROFILE=smoke \
	  ARGS="--sink-mode local --include-last-window"

.PHONY: help venv lint test sample-data local-pipeline api-local download-data render-smoke images images-k3s \
	cluster-guard compute-idle helm-repos k8s-secrets k8s-core k8s-compute k8s-storage k8s-query k8s-airflow \
	k8s-backup k8s-monitoring k8s-serving load-history load-history-full bronze-smoke reconcile-smoke spark-batch streaming-up \
	streaming-down replay replay-serving trino-tables bench chaos-kafka chaos-driver chaos-datanode chaos-cassandra
