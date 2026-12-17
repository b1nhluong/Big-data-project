#!/usr/bin/env bash
# [TV1] Chaos 1 — Tắt 1/3 broker Kafka trong lúc replayer đang gửi (acks=all, min.insync=2).
# Kỳ vọng: leader partition chuyển sang ISR khác trong vài giây; producer không lỗi;
#          sau khi broker quay lại, không mất bản ghi nào (so offset với số đã gửi).
set -euo pipefail
NS=kafka; POD=shoppulse-dual-role-1
BOOT=shoppulse-kafka-bootstrap.kafka.svc:9094
ADMIN_PW=$(kubectl -n $NS get secret admin -o jsonpath='{.data.password}' | base64 -d)
kubectl -n $NS exec shoppulse-dual-role-0 -- bash -c "printf '%s\n' 'security.protocol=SASL_PLAINTEXT' \
  'sasl.mechanism=SCRAM-SHA-512' \
  'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"admin\" password=\"$ADMIN_PW\";' \
  > /tmp/admin.properties"
kt() { kubectl -n $NS exec shoppulse-dual-role-0 -- /opt/kafka/bin/kafka-topics.sh \
       --bootstrap-server $BOOT --command-config /tmp/admin.properties --describe --topic shoppulse.events "$@"; }
echo "== Trước sự cố: leader & ISR"; kt | tee /tmp/before.txt
T0=$(date +%s)
kubectl -n $NS delete pod $POD --wait=false
sleep 20
echo "== Trong sự cố (broker 1 chết): ISR co lại, leader đổi"; kt --under-replicated-partitions | tee /tmp/during.txt
kubectl -n $NS wait pod/$POD --for=condition=Ready --timeout=300s
echo "== Sau hồi phục ($(( $(date +%s) - T0 )) s)"; kt | tee /tmp/after.txt
echo "Kiểm tra mất dữ liệu: so tổng end-offset với 'sent' trong log replayer:"
kubectl -n $NS exec shoppulse-dual-role-0 -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server $BOOT --command-config /tmp/admin.properties --topic shoppulse.events | awk -F: '{s+=$3} END {print "tổng offset =", s}'
kubectl -n compute logs job/replayer | grep -E "Kết thúc|delivery_errors" || true
