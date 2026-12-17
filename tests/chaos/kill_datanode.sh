#!/usr/bin/env bash
# [TV2] Chaos 3 — Tắt hẳn 1 DataNode (scale 3 -> 2). NameNode phát hiện sau ~90 s
# (heartbeat 3 s, recheck 30 s) -> block thiếu bản sao -> tái nhân bản sang node còn lại.
# Lưu ý: với 2 DataNode, replication=3 không thể đạt -> 'under-replicated' là ĐÚNG kỳ vọng;
# điều quan trọng: KHÔNG có 'missing blocks' và job đọc vẫn chạy (đọc từ bản sao khác).
set -euo pipefail
NN="kubectl -n storage exec hdfs-namenode-0 --"
$NN hdfs dfsadmin -report | grep -E "Live datanodes|Under replicated|Missing blocks"
kubectl -n storage scale statefulset hdfs-datanode --replicas=2
T0=$(date +%s)
until $NN hdfs dfsadmin -report | grep -q "Live datanodes (2)"; do sleep 5; done
echo "NameNode phát hiện DataNode chết sau $(( $(date +%s) - T0 )) s"
$NN hdfs fsck /shoppulse/lake/silver -blocks | tail -15
echo "Đọc thử bảng silver trong lúc thiếu 1 node:"
$NN hdfs dfs -count -h /shoppulse/lake/silver/events
kubectl -n storage scale statefulset hdfs-datanode --replicas=3
until $NN hdfs dfsadmin -report | grep -q "Live datanodes (3)"; do sleep 5; done
sleep 60; $NN hdfs fsck /shoppulse/lake/silver | tail -8
