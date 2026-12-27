#!/usr/bin/env bash
# [TV1] Chaos 1 — Broker Kafka chết đột ngột (kill -9) trong lúc replayer đang gửi.
# Cấu hình: RF 3, min.insync.replicas 2, producer acks=all + idempotence.
# Kỳ vọng: leader của broker chết chuyển sang broker khác, ISR còn 2; producer không lỗi;
#          end-offset tăng đúng bằng số bản ghi đã gửi (không mất, không trùng); ISR về đủ 3.
#
# Replayer chạy cùng máy với broker 0, không nằm trên máy có broker bị tắt. Nếu một máy khác
# hoặc broker khác cũng rớt trong lúc đo thì script báo KHÔNG KẾT LUẬN thay vì đạt/chưa đạt.
#
# Cô lập: chỉ ghi vào topic shoppulse.chaos.events, không đụng topic smoke và serving.
# Dữ liệu ghi ở đây được kill_streaming_driver.sh dùng tiếp.
# Cần: fixture /shoppulse/replay/smoke.csv đã có trên HDFS (make load-history).
#
#   bash tests/chaos/kill_kafka_broker.sh | tee ~/evidence/chaos/chaos_kafka_broker.log
set -euo pipefail
cd "$(dirname "$0")/../.."
. tests/chaos/lib_kafka.sh
BROKER=${BROKER:-1}; VICTIM=shoppulse-dual-role-$BROKER
EXPECT=${EXPECT:-5000}; KILL_AFTER=${KILL_AFTER:-25}; TIMEOUT=${TIMEOUT:-900}; POLL=${POLL:-5}
OUT=${OUT:-$HOME/evidence/chaos}; mkdir -p "$OUT"
JOB=replayer-chaos
[ "$VICTIM" != "$CLI_POD" ] || { echo "Không tắt $CLI_POD: script đang dùng nó để quan sát" >&2; exit 2; }
trap kafka_logout EXIT

restarts() { kubectl -n kafka get pod "$VICTIM" -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null || true; }
ready() { kubectl -n kafka get pod "$VICTIM" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true; }
job_state() { kubectl -n compute get job "$JOB" -o jsonpath='{.status.succeeded}/{.status.failed}' 2>/dev/null || true; }
# Từ kết quả describe: "số partition do broker này làm leader / số partition thiếu ISR"
summary() { awk -v b="$BROKER" '{for(i=1;i<=NF;i++){if($i=="Leader:")l=$(i+1); if($i=="Isr:")s=$(i+1)}
  if(l==b)a++; if(split(s,x,",")<3)u++; n++} END {if(n) printf "%d/%d", a, u; else printf "?/?"}'; }

# Controller tự ghi log khi loại một broker. Cần dòng này vì broker có thể rớt rồi vào lại ISR
# trong vài giây, lọt giữa hai lần hỏi (gặp thật 28/12: bị loại ở +13 s, đủ ISR lại trước +20 s).
fenced() {
  local p
  for p in $(kubectl -n kafka get pods -l strimzi.io/pool-name=dual-role -o name 2>/dev/null); do
    kubectl -n kafka logs "$p" -c kafka --since-time="$1" 2>/dev/null \
      | grep -E "Fencing broker $BROKER |handleBrokerFenced: changing" | sed -E 's/ INFO .* - \[/ [/' || true
  done
}

echo "== Chuẩn bị $(date -u +%FT%TZ): topic và quyền ghi cho chaos"
kubectl apply -f infra/k8s/kafka/topics.yaml -f infra/k8s/kafka/users.yaml
kubectl -n kafka wait "kafkatopic/$TOPIC" kafkauser/replayer --for=condition=Ready --timeout=180s
sleep 10   # đợi User Operator đẩy ACL mới xuống broker
kafka_login
BEFORE=$(topic_total)
[ "$BEFORE" != "?" ] || { echo "Không đọc được offset của $TOPIC" >&2; exit 1; }
echo "== [TRƯỚC SỰ CỐ] tổng offset = $BEFORE"; topic_describe
ENV0=$(env_state "$VICTIM"); echo "$ENV0"
[ -n "$ENV0" ] && ! grep -E 'ready=(False|Unknown)' <<<"$ENV0" || { echo "Có node chưa Ready, không chạy" >&2; exit 1; }
NODE=$(kubectl -n kafka get pod "$CLI_POD" -o jsonpath='{.spec.nodeName}'); echo "Replayer sẽ chạy trên $NODE"

kubectl -n compute delete job "$JOB" --ignore-not-found
# Phát chậm (x15, khoảng 127 s) để broker chết và quay lại trong lúc producer còn đang gửi
sed -e "s/name: replayer, namespace/name: $JOB, namespace/" -e "s/shoppulse\.smoke\.events/$TOPIC/" \
    -e 's/"--speed", "60"/"--speed", "15"/' -e 's/activeDeadlineSeconds: 300/activeDeadlineSeconds: 900/' \
    -e "s/^      restartPolicy: Never/&\n      nodeSelector: {kubernetes.io\/hostname: $NODE}/" \
    infra/k8s/jobs/replayer.yaml | kubectl create -f -
T=$(date +%s)
until kubectl -n compute logs "job/$JOB" -c replayer 2>/dev/null | grep "Đọc /data" >/dev/null; do
  W=$(kubectl -n compute get pods -l "job-name=$JOB" -o jsonpath='{.items[*].status.initContainerStatuses[*].state.waiting.reason} {.items[*].status.containerStatuses[*].state.waiting.reason}' 2>/dev/null || true)
  case "$W" in *ImagePull*|*ErrImage*) echo "$NODE thiếu image của replayer: $W" >&2; exit 1 ;; esac
  (( $(date +%s) - T < TIMEOUT )) || { echo "Replayer không khởi động" >&2; exit 1; }; sleep 3
done
echo "== Replayer bắt đầu gửi; đợi $KILL_AFTER s rồi tắt broker"; sleep "$KILL_AFTER"
MID=$(topic_total); R0=$(restarts); R0=${R0:-0}
[ "$MID" != "?" ] || { echo "Không đọc được offset ngay trước sự cố" >&2; exit 1; }
echo "Đã ghi $((MID - BEFORE)) bản ghi trước sự cố"
(( MID > BEFORE && MID - BEFORE < EXPECT )) || { echo "Replayer không ở giữa chừng, không tắt broker" >&2; exit 1; }

echo "== [SỰ CỐ] kill -9 Kafka trên $VICTIM lúc $(date -u +%FT%TZ)"
T0=$(date +%s); T0_UTC=$(date -u +%FT%TZ)
# tìm tiến trình theo comm để không tự khớp với chính lệnh này
kubectl -n kafka exec "$VICTIM" -c kafka -- bash -c \
  'for p in /proc/[0-9]*; do if [ "$(cat $p/comm 2>/dev/null)" = java ]; then echo "PID ${p#/proc/}"; kill -9 "${p#/proc/}"; fi; done' || true

SAW_DOWN=0; DONE=0; RTO=""
while (( $(date +%s) - T0 < TIMEOUT )); do
  S=$(topic_describe | summary); RD=$(ready); RS=$(restarts); J=$(job_state)
  echo "+$(( $(date +%s) - T0 )) s | $VICTIM ready=${RD:-?} restarts=${RS:-?} | leader ở broker $BROKER / partition thiếu ISR = $S | replayer ok/lỗi = $J"
  case "$S" in "?/?"|*/0) ;; *) SAW_DOWN=1 ;; esac
  if [ "$SAW_DOWN" = 0 ]; then
    F=$(fenced "$T0_UTC")
    if grep -q "Fencing broker $BROKER " <<<"$F"; then SAW_DOWN=1; echo "== [KAFKA TỰ XỬ LÝ] log của controller:"; echo "$F"; fi
  fi
  env_watch "$VICTIM"
  if [ "$SAW_DOWN" = 1 ] && [ "${RS:-0}" -gt "$R0" ] && [ "$RD" = True ] && [ "${S#*/}" = 0 ]; then
    [ -n "$RTO" ] || { RTO=$(( $(date +%s) - T0 )); echo "== [PHỤC HỒI] $VICTIM chạy lại, mọi partition đủ 3 bản sao sau $RTO s"; }
    if [ "$J" != / ]; then DONE=1; break; fi
  fi
  sleep "$POLL"
done
[ "$DONE" = 1 ] || echo "== HẾT ${TIMEOUT}s mà chưa phục hồi đủ hoặc replayer chưa kết thúc"
topic_describe
kubectl -n compute logs "job/$JOB" -c replayer > "$OUT/chaos_kafka_replayer.log" 2>&1 || true
grep "Kết thúc" "$OUT/chaos_kafka_replayer.log" || tail -5 "$OUT/chaos_kafka_replayer.log"
AFTER=$(topic_total); [ "$AFTER" != "?" ] || AFTER=$BEFORE
GOT=$((AFTER - BEFORE)); J=$(job_state); env_watch "$VICTIM"
SENT=$(sed -n "s/.*Kết thúc: {'sent': \([0-9]*\).*/\1/p" "$OUT/chaos_kafka_replayer.log" | tail -1); SENT=${SENT:-?}
echo "== KẾT QUẢ: cần gửi $EXPECT, replayer xác nhận đã gửi $SENT, Kafka nhận $GOT; phục hồi ${RTO:-?} s; thấy broker bị loại khỏi ISR: $([ $SAW_DOWN = 1 ] && echo có || echo không)"
if [ -n "$NOISE" ]; then echo "CHAOS_KAFKA: KHÔNG KẾT LUẬN ĐƯỢC, có sự cố ngoài kịch bản"; exit 3
elif [ "$DONE" = 1 ] && [ "$SENT" = "$EXPECT" ] && [ "$GOT" = "$EXPECT" ] && [ "$J" = "1/" ] && [ "$SAW_DOWN" = 1 ]; then echo "CHAOS_KAFKA: ĐẠT"
else echo "CHAOS_KAFKA: CHƯA ĐẠT, xem log"; exit 1; fi
