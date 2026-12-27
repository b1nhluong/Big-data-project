#!/usr/bin/env bash
# Đo độ lệch đồng hồ của 3 máy so với k3s-mac, qua pod Kafka trên từng máy (chỉ đọc).
# Lệch vài phút làm Cassandra bỏ hết tin nhắn của node đó ("Unable to gossip with any peers").
set -euo pipefail
MAX=${MAX:-5}; BAD=0
for i in 0 1 2; do
  P=shoppulse-dual-role-$i; N=$(kubectl -n kafka get pod "$P" -o jsonpath='{.spec.nodeName}')
  A=$(date +%s%3N); T=$(kubectl -n kafka exec "$P" -c kafka -- date +%s%3N); B=$(date +%s%3N)
  D=$(( (T - (A + B) / 2) / 1000 ))
  if (( ${D#-} > MAX )); then BAD=1; S="LỆCH, cần chỉnh giờ"; else S=ổn; fi
  echo "$N lệch $D giây: $S"
done
[ "$BAD" = 0 ] || exit 1
