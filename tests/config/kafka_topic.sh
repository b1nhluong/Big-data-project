#!/usr/bin/env bash
# Đổi số partition và retention trên topic thử riêng shoppulse.cfgdemo (không đụng topic của nhóm)
set -euo pipefail
cd "$(dirname "$0")/../.."; . tests/chaos/lib_kafka.sh
TOPIC=shoppulse.cfgdemo; kafka_login; trap kafka_logout EXIT
off() { kafka_cli kafka-get-offsets.sh --topic "$TOPIC" | sort -t: -k2n | awk -F: '{printf "p%s=%s ",$2,$3} END{print ""}'; }
send() { kubectl -n kafka exec -i "$CLI_POD" -c kafka -- env KAFKA_HEAP_OPTS="-Xms64m -Xmx192m" /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9094 --producer.config "$PROPS" --topic "$TOPIC" --property parse.key=true --property key.separator=: ; }
echo "== Tạo topic 3 partition, RF 3"; kafka_cli kafka-topics.sh --create --topic "$TOPIC" --partitions 3 --replication-factor 3 --config min.insync.replicas=2
seq 1 600 | awk '{print "user"$1%200":event"$1}' | send; echo "600 bản ghi, 200 user:"; off
echo "== Đổi 3 -> 6 partition"; kafka_cli kafka-topics.sh --alter --topic "$TOPIC" --partitions 6
seq 601 1200 | awk '{print "user"$1%200":event"$1}' | send; echo "gửi thêm 600 bản ghi cùng 200 user:"; off
echo "== Thử giảm 6 -> 3 (Kafka phải từ chối)"; kafka_cli kafka-topics.sh --alter --topic "$TOPIC" --partitions 3 2>&1 | grep -iE "error|exception|partitions" | head -2 || true
echo "== Đổi retention 7 ngày -> 1 giờ"
kafka_cli kafka-configs.sh --alter --entity-type topics --entity-name "$TOPIC" --add-config retention.ms=3600000
kafka_cli kafka-configs.sh --describe --entity-type topics --entity-name "$TOPIC" | sed -E 's/ synonyms=.*//'
kafka_cli kafka-topics.sh --describe --topic "$TOPIC"
echo "== Xoá topic thử để chạy lại được"; kafka_cli kafka-topics.sh --delete --topic "$TOPIC" && echo "đã xoá $TOPIC"
