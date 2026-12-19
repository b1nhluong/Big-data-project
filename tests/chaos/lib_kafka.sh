# Hàm Kafka dùng chung cho chaos test (được source, không chạy trực tiếp).
# CLI chạy trong broker 0, heap nhỏ để không đẩy pod broker vượt giới hạn RAM.
TOPIC=${TOPIC:-shoppulse.chaos.events}
PARTITIONS=${PARTITIONS:-6}
CLI_POD=${CLI_POD:-shoppulse-dual-role-0}
PROPS=/tmp/chaos-admin.properties

kafka_login() {   # ghi file đăng nhập qua stdin để mật khẩu không nằm trên dòng lệnh
  local pw
  pw=$(kubectl -n kafka get secret admin -o jsonpath='{.data.password}' | base64 -d)
  printf '%s\n' 'security.protocol=SASL_PLAINTEXT' 'sasl.mechanism=SCRAM-SHA-512' \
    "sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"admin\" password=\"$pw\";" \
    | kubectl -n kafka exec -i "$CLI_POD" -c kafka -- bash -c "umask 077; cat > $PROPS"
}
kafka_logout() { kubectl -n kafka exec "$CLI_POD" -c kafka -- rm -f "$PROPS" >/dev/null 2>&1 || true; }
kafka_cli() {     # kafka_cli <tên script> <tham số...>
  local tool=$1; shift
  kubectl -n kafka exec "$CLI_POD" -c kafka -- env KAFKA_HEAP_OPTS="-Xms64m -Xmx192m" \
    "/opt/kafka/bin/$tool" --bootstrap-server localhost:9094 --command-config "$PROPS" "$@"
}
topic_describe() { kafka_cli kafka-topics.sh --describe --topic "$TOPIC" 2>/dev/null | grep "Partition:" || true; }
topic_total() {   # tổng end-offset của đủ mọi partition; "?" nếu đọc thiếu partition (thử 3 lần)
  local i r="?"
  for i in 1 2 3; do
    r=$(kafka_cli kafka-get-offsets.sh --topic "$TOPIC" 2>/dev/null \
      | awk -F: -v want="$PARTITIONS" 'NF==3 && $3!="" {s+=$3; n++} END {if (n==want) print s; else print "?"}' || true)
    [ "$r" = "?" ] || break
    sleep 2
  done
  echo "${r:-?}"
}

# Dấu vết hạ tầng để phát hiện sự cố NGOÀI kịch bản (một máy khởi động lại, broker khác chết).
# Đã gặp thật: node chứa replayer rớt giữa bài tắt broker, trông giống như Kafka mất dữ liệu.
env_state() {     # env_state [pod broker được phép khởi động lại]
  kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" boot="}{.status.nodeInfo.bootID}{" ready="}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>/dev/null || true
  kubectl -n kafka get pods -l strimzi.io/pool-name=dual-role \
    -o jsonpath='{range .items[*]}{.metadata.name}{" restarts="}{.status.containerStatuses[0].restartCount}{"\n"}{end}' 2>/dev/null \
    | awk -v skip="${1:-}" '$1 != skip' || true
}
ENV0=""; NOISE=""
env_watch() {     # so với ENV0, in ngay lần đầu thấy khác
  local now; now=$(env_state "${1:-}")
  if [ -z "$NOISE" ] && [ -n "$now" ] && [ "$now" != "$ENV0" ]; then
    NOISE=$(diff <(echo "$ENV0") <(echo "$now") | grep '^[<>]' || true)
    echo "!! SỰ CỐ NGOÀI KỊCH BẢN lúc $(date -u +%FT%TZ) (< trước, > lúc này):"; echo "$NOISE"
  fi
}
