#!/usr/bin/env bash
# [TV2] Chaos 3 — Tắt hẳn 1 DataNode (scale 3 -> 2). NameNode phát hiện sau ~90 s
# (heartbeat 3 s, recheck 30 s) -> block thiếu bản sao -> tái nhân bản sang node còn lại.
# Lưu ý: với 2 DataNode, replication=3 không thể đạt -> 'under-replicated' là ĐÚNG kỳ vọng;
# điều quan trọng: KHÔNG có 'missing blocks' và job đọc vẫn chạy (đọc từ bản sao khác).
#
# Đã chạy thật trên cụm 3 node (18/12/2026 UTC): 1110 block under-replicated, 0 missing,
# fsck HEALTHY, đọc silver được; DataNode quay lại sau 48 s và under-replicated về 0.
#
# Sửa so với bản đầu:
#  - Không dùng `... | grep -q` trong vòng `until` dưới `set -o pipefail`: grep -q thoát ngay khi
#    khớp, kubectl exec nhận SIGPIPE và trả mã khác 0 -> pipefail coi cả ống là lỗi -> vòng lặp
#    chạy mãi dù đã khớp. Giờ đọc hết báo cáo rồi mới so số node.
#  - Tự chọn lake có silver: /shoppulse/lake (full) hoặc /shoppulse/lake-smoke (smoke).
#  - Có thời hạn chờ để script không treo vô hạn.
set -euo pipefail
NN="kubectl -n storage exec hdfs-namenode-0 --"
TIMEOUT=${TIMEOUT:-600}

live_datanodes() {   # in ra số DataNode sống, đọc hết output nên không có SIGPIPE
  $NN hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' | head -1 || true
}
wait_live() {
  local want=$1 t0; t0=$(date +%s)
  until [ "$(live_datanodes)" = "$want" ]; do
    if (( $(date +%s) - t0 > TIMEOUT )); then echo "Hết ${TIMEOUT}s mà chưa thấy ${want} DataNode sống" >&2; exit 1; fi
    sleep 5
  done
  echo "Thấy ${want} DataNode sống sau $(( $(date +%s) - t0 )) s"
}
report() { $NN hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Dead datanodes|Under replicated|Missing blocks" || true; }

if [ -n "${LAKE:-}" ]; then :
elif $NN hdfs dfs -test -d /shoppulse/lake/silver 2>/dev/null; then LAKE=/shoppulse/lake
else LAKE=/shoppulse/lake-smoke; fi
SILVER=$LAKE/silver
echo "== Dùng $SILVER"

echo "== [TRƯỚC SỰ CỐ] $(date -u +%FT%TZ)"; report
kubectl -n storage scale statefulset hdfs-datanode --replicas=2
echo "== [SỰ CỐ] scale hdfs-datanode 3 -> 2"
wait_live 2
report
$NN hdfs fsck "$SILVER" -blocks 2>/dev/null | tail -15
echo "== Đọc thử $SILVER/events trong lúc thiếu 1 node:"
$NN hdfs dfs -count -h "$SILVER/events" 2>/dev/null
echo "== [PHỤC HỒI] scale 2 -> 3 lúc $(date -u +%FT%TZ)"
kubectl -n storage scale statefulset hdfs-datanode --replicas=3
wait_live 3
sleep 60
report
$NN hdfs fsck "$SILVER" 2>/dev/null | tail -8
