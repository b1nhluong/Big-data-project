#!/usr/bin/env bash
# [TV3] Chaos 2 — Kill driver của job kpi-minute giữa chừng. Spark Operator khởi động lại,
# job đọc checkpoint (offset + state) trên HDFS và xử lý tiếp. Sau đó chạy đối soát:
# nếu exactly-once đúng thì speed == batch (views/purchases khớp 100%).
set -euo pipefail
DRIVER=$(kubectl -n compute get pods -l spark-role=driver,job=kpi-minute -o name | head -1)
echo "Kill $DRIVER lúc $(date -u +%T)"
kubectl -n compute delete "$DRIVER" --grace-period=0 --force
for i in $(seq 1 60); do
  sleep 5
  NEW=$(kubectl -n compute get pods -l spark-role=driver,job=kpi-minute --field-selector=status.phase=Running -o name | head -1)
  [ -n "$NEW" ] && [ "$NEW" != "$DRIVER" ] && echo "Driver mới: $NEW sau $((i*5)) s" && break
done
echo "Đợi replayer chạy xong, rồi chạy silver + đối soát:"
echo "  make spark-batch JOB=silver SCRIPT=batch/silver.py ARGS="
echo "  make spark-batch JOB=reconciliation SCRIPT=batch/reconciliation.py ARGS="
echo "  -> xem benchmarks/results/reconciliation.json (views_match_pct phải = 100)"
