#!/usr/bin/env bash
# Đổi hệ số nhân bản trên một bản sao riêng của fixture
set -euo pipefail
H() { kubectl -n storage exec hdfs-namenode-0 -- env HADOOP_USER_NAME=spark hdfs "$@" 2>&1 | grep -vE "log4j|^$"; }
F=/shoppulse/config-test/replication.csv
H dfs -mkdir -p /shoppulse/config-test || true; H dfs -cp -f /shoppulse/replay/smoke.csv $F || true
show() { H fsck $F -files -blocks -locations | grep -E "repl=|Live_repl|Status|Average block" | sed -E 's/DatanodeInfoWithStorage\[([0-9.]+):[^]]*\]/\1/g'; H dfs -stat "replication=%r size=%b" $F; }
echo "== RF mặc định"; show
echo "== Đổi RF 3 -> 2"; H dfs -setrep 2 $F; sleep 12; show
echo "== Đổi RF 2 -> 3"; H dfs -setrep 3 $F; sleep 12; show
