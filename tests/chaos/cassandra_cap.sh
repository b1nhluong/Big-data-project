#!/usr/bin/env bash
# [TV3] Chaos 4 — Minh hoạ CAP/quorum (slide 4.2, 4.3) với RF = 3.
# Tạm dừng 2/3 node -> chỉ còn 1 bản sao sống:
#   CONSISTENCY ONE    : ghi/đọc VẪN được  (ưu tiên A — hệ AP)
#   CONSISTENCY QUORUM : lỗi Unavailable  (cần 2 bản sao — ưu tiên C)
# Sau khi node quay lại: hinted handoff + nodetool repair (Merkle tree) đồng bộ lại.
set -euo pipefail
PW=$(kubectl -n storage get secret shoppulse-secrets -o jsonpath='{.data.CASSANDRA_ADMIN_PASSWORD}' | base64 -d)
CQL() { kubectl -n storage exec cassandra-0 -- cqlsh -u cassandra -p "$PW" -e "$1"; }
CQL "CONSISTENCY QUORUM; INSERT INTO shoppulse.live_sessions (session_id, purchase_prob) VALUES ('cap-test', 0.1);"
for p in cassandra-1 cassandra-2; do kubectl -n storage exec $p -- nodetool stopdaemon || true; done
sleep 15
kubectl -n storage exec cassandra-0 -- nodetool status || true
echo "== ONE (kỳ vọng: thành công)"
CQL "CONSISTENCY ONE; INSERT INTO shoppulse.live_sessions (session_id, purchase_prob) VALUES ('cap-test', 0.9); SELECT * FROM shoppulse.live_sessions WHERE session_id='cap-test';" || true
echo "== QUORUM (kỳ vọng: Unavailable — không đủ 2 bản sao)"
CQL "CONSISTENCY QUORUM; SELECT * FROM shoppulse.live_sessions WHERE session_id='cap-test';" || true
echo "Khởi động lại 2 node (StatefulSet tự tạo lại pod):"
kubectl -n storage delete pod cassandra-1 cassandra-2
kubectl -n storage rollout status statefulset/cassandra --timeout=900s
kubectl -n storage exec cassandra-0 -- nodetool repair shoppulse live_sessions
CQL "CONSISTENCY ALL; SELECT * FROM shoppulse.live_sessions WHERE session_id='cap-test';"
