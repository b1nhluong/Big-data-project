#!/usr/bin/env bash
# [TV3] Chaos 4 — Minh hoạ CAP/quorum (slide 4.2, 4.3) với RF = 3, có bật xác thực.
#
# Kịch bản: mở một phiên cqlsh lúc đủ 3 node, ghi QUORUM; rồi scale StatefulSet 3 -> 1 để chỉ còn
# 1 bản sao sống và thử ONE / QUORUM trên chính phiên đó, thử thêm một lần đăng nhập mới.
#
# Kỳ vọng ĐÚNG với cấu hình của dự án (PasswordAuthenticator + CassandraAuthorizer, Cassandra 4.1):
#  - Lớp dữ liệu: ONE chỉ cần 1 bản sao, QUORUM cần 2 -> QUORUM phải lỗi Unavailable.
#  - Lớp xác thực: role/quyền đọc từ system_auth ở mức auth_read_consistency_level = LOCAL_QUORUM
#    (mặc định 4.1) và cache quyền chỉ sống 2 s. Khi chỉ còn 1/3 node, cả đăng nhập mới lẫn câu lệnh
#    trên phiên cũ (sau khi cache hết hạn) đều bị từ chối, nên CONSISTENCY ONE cũng KHÔNG chạy được.
#    Tức là khi có xác thực, cụm hành xử như hệ CP: thà từ chối còn hơn trả lời khi thiếu quorum.
#  - Sau khi 2 node quay lại: nodetool repair; đọc ALL phải trả đúng giá trị đã ghi QUORUM (0.1).
# Muốn thấy ONE vẫn ghi/đọc được (hành vi AP của lớp dữ liệu) thì phải đặt
# auth_read_consistency_level: LOCAL_ONE (rồi rolling restart) hoặc kéo dài roles/permissions validity;
# dự án KHÔNG làm vậy vì Cassandra khi đó có thể dùng mật khẩu/quyền đã cũ.
#
# Đã chạy thật trên cụm 3 node (18/12/2026 UTC, log: evidence-cluster-3nodes/chaos/chaos_cassandra_cap*.log).
# Sửa so với bản đầu: không dùng superuser `cassandra` (dùng shoppulse_writer), không dùng
# `nodetool stopdaemon` (container khởi động lại ngay nên không mất node thật), dùng scale StatefulSet.
set -euo pipefail
PW=$(kubectl -n storage get secret shoppulse-secrets -o jsonpath='{.data.CASSANDRA_PASSWORD}' | base64 -d)
KEY=${KEY:-cap-test}
DOWN_FLAG=$(mktemp -u)
trap 'rm -f "$DOWN_FLAG"' EXIT
NOISE="Using a password|credentials file|^$"
ST() { kubectl -n storage exec cassandra-0 -- nodetool status 2>/dev/null | grep -E "^(UN|DN|UJ)" || true; }
count_state() { kubectl -n storage exec cassandra-0 -- nodetool status 2>/dev/null | grep -c "^$1" || true; }
CQL() { kubectl -n storage exec cassandra-0 -- cqlsh -u shoppulse_writer -p "$PW" -e "$1" 2>&1 | grep --line-buffered -vE "$NOISE" || true; }

echo "== START $(date -u +%T)Z"; ST
( sleep 25
  echo "== [SỰ CỐ] scale statefulset cassandra 3 -> 1 lúc $(date -u +%T)Z"
  kubectl -n storage scale statefulset cassandra --replicas=1
  T0=$(date +%s)
  until [ "$(count_state DN)" = 2 ]; do sleep 5; done
  echo "cassandra-0 thấy 2 node DN sau $(( $(date +%s) - T0 )) s"; ST
  echo "== Trên phiên đã đăng nhập: ONE rồi QUORUM"
  touch "$DOWN_FLAG" ) &
{ echo "CONSISTENCY QUORUM;"
  echo "INSERT INTO shoppulse.live_sessions (session_id, purchase_prob) VALUES ('$KEY', 0.1);"
  until [ -f "$DOWN_FLAG" ]; do sleep 2; done
  echo "CONSISTENCY ONE;"
  echo "INSERT INTO shoppulse.live_sessions (session_id, purchase_prob) VALUES ('$KEY', 0.9);"
  echo "SELECT session_id, purchase_prob FROM shoppulse.live_sessions WHERE session_id='$KEY';"
  echo "CONSISTENCY QUORUM;"
  echo "SELECT session_id, purchase_prob FROM shoppulse.live_sessions WHERE session_id='$KEY';"
  sleep 5
} | kubectl -n storage exec -i cassandra-0 -- cqlsh -u shoppulse_writer -p "$PW" 2>&1 | grep --line-buffered -vE "$NOISE" || true
wait
echo "== Đăng nhập mới trong lúc 2/3 node tắt (kỳ vọng: lỗi xác thực LOCAL_QUORUM)"
CQL "SELECT now() FROM system.local;"
echo "== Còn ${HOLD:-90} s để chụp Grafana trong lúc 2/3 node tắt"; sleep "${HOLD:-90}"
echo "== [PHỤC HỒI] scale 1 -> 3 lúc $(date -u +%T)Z"
kubectl -n storage scale statefulset cassandra --replicas=3
kubectl -n storage rollout status statefulset/cassandra --timeout=1800s
until [ "$(count_state UN)" = 3 ]; do sleep 5; done
ST
kubectl -n storage exec cassandra-0 -- nodetool repair shoppulse live_sessions 2>&1 | tail -2
echo "== ALL sau repair (kỳ vọng: giá trị ghi QUORUM lúc đủ node, 0.1, trên cả 3 bản sao)"
CQL "CONSISTENCY ALL; SELECT session_id, purchase_prob FROM shoppulse.live_sessions WHERE session_id='$KEY';"
echo "== END $(date -u +%T)Z"
