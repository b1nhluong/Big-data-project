#!/usr/bin/env bash
# [TV1] Chạy 2 job Hadoop Streaming trên dữ liệu HDFS.
# Trên cụm K8s không có YARN (Spark chạy trên K8s thay YARN — xem docs/adr/0002),
# nên job chạy với LocalJobRunner (mapreduce.framework.name=local) trong một pod Hadoop,
# đọc/ghi trực tiếp HDFS. Manifest: infra/k8s/jobs/mapreduce-coview.yaml
set -euo pipefail
HDFS=${HDFS:-hdfs://hdfs-namenode.storage.svc.cluster.local:8020}
BASE=${BASE:-/shoppulse/lake/mapreduce}
MIN_SUPPORT=${MIN_SUPPORT:-2}
JAR=$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -1)
DIR=$(cd "$(dirname "$0")" && pwd)
hdfs dfs -rm -r -f "$BASE/job1" "$BASE/output" || true
start=$(date +%s)
hadoop jar "$JAR" -D mapreduce.framework.name=local -D mapreduce.job.reduces=4 \
  -files "$DIR/mapper_sessions.py,$DIR/reducer_pairs.py" \
  -mapper "python3 mapper_sessions.py" -reducer "python3 reducer_pairs.py" \
  -input "$HDFS$BASE/input" -output "$HDFS$BASE/job1"
hadoop jar "$JAR" -D mapreduce.framework.name=local -D mapreduce.job.reduces=4 \
  -files "$DIR/reducer_sum.py" -cmdenv MIN_SUPPORT="$MIN_SUPPORT" \
  -mapper cat -combiner "env MIN_SUPPORT=1 python3 reducer_sum.py" -reducer "python3 reducer_sum.py" \
  -input "$HDFS$BASE/job1" -output "$HDFS$BASE/output"
echo "mapreduce_seconds=$(( $(date +%s) - start ))"
