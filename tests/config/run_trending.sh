#!/usr/bin/env bash
# Chạy job trending trên cụm với 5.000 sự kiện smoke, ghi Cassandra (trending_by_window) và Redis
# (trending:latest), rồi tính lại từ CSV gốc và so từng dòng.
#
#   bash tests/config/run_trending.sh
#
# Image shoppulse/spark:1.0-ab còn giữ bản trending cũ (xếp hạng cả cửa sổ đang mở), nên script nạp
# streaming/trending.py hiện tại qua ConfigMap. Checkpoint nằm riêng ở /shoppulse/trending-<giờ>.
set -euo pipefail
cd "$(dirname "$0")/../.."; . tests/config/lib_serving.sh
export SHUFFLE=${SHUFFLE:-12} EXECUTORS=${EXECUTORS:-2} MAX_PER_TRIGGER=${MAX_PER_TRIGGER:-2500}
export NODE=${NODE-k3s-win2} TOPIC=${TOPIC:-shoppulse.smoke.events} APP=trending-smoke
export ROOT=/shoppulse/trending-$(date -u +%m%d-%H%M%S)
TIMEOUT=${TIMEOUT:-1500}; OUT=${OUT:-$HOME/evidence/trending}; mkdir -p "$OUT"
BUSY=$(kubectl -n compute get sparkapplications --no-headers \
  -o custom-columns=N:.metadata.name,S:.status.applicationState.state | grep -vE "COMPLETED|FAILED" || true)
[ -z "$BUSY" ] || { echo "Đang có job khác: $BUSY" >&2; exit 1; }
[ -n "${DRY_RUN:-}" ] || bash tests/config/check_clock.sh || { echo "Chỉnh giờ trước khi chạy" >&2; exit 1; }
U=$(kubectl -n storage get sts cassandra -o jsonpath='{.status.readyReplicas}')
[ "${U:-0}" -ge 3 ] || { echo "Cassandra mới sẵn sàng ${U:-0}/3 node, chưa chạy" >&2; exit 1; }
LOGPID=""; trap '[ -z "$LOGPID" ] || kill "$LOGPID" 2>/dev/null || true; cql_logout' EXIT
cql_login
rows() { cql "SELECT JSON window_end, rank, product_id, score, views FROM shoppulse.trending_by_window WHERE day='2019-11-01'" | grep -oE '\{.*\}' || true; }

echo "== $(date -u +%FT%TZ) trending: cửa sổ 10 phút, trượt 1 phút, watermark 10 phút, top 50; topic=$TOPIC"
echo "Số dòng trong Cassandra trước khi chạy: $(rows | wc -l)"
kubectl -n compute create configmap trending-code --from-file=trending.py=streaming/trending.py --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n compute delete sparkapplication "$APP" --ignore-not-found >/dev/null
python3 - > "$OUT/manifest.yaml" <<'PY'
import os, yaml
e = os.environ
d = yaml.safe_load(open("infra/k8s/spark/apps/stream-trending.yaml", encoding="utf-8"))
d["metadata"]["name"] = e["APP"]; s = d["spec"]
s["restartPolicy"] = {"type": "Never"}
s["mainApplicationFile"] = "local:///opt/trending-code/trending.py"
s["arguments"] = ["--source", "kafka", "--available-now", "--max-per-trigger", e["MAX_PER_TRIGGER"]]
s["volumes"] = [{"name": "code", "configMap": {"name": "trending-code"}}]
s["driver"]["volumeMounts"] = [{"name": "code", "mountPath": "/opt/trending-code"}]
s["executor"]["instances"] = int(e["EXECUTORS"])
fs = "hdfs://hdfs-namenode.storage.svc.cluster.local:8020" + e["ROOT"]
over = {"SHOPPULSE_TOPIC_EVENTS": e["TOPIC"], "SHOPPULSE_CHECKPOINT_ROOT": fs + "/checkpoints",
        "SHOPPULSE_SHUFFLE_PARTITIONS": e["SHUFFLE"]}
for role in ("driver", "executor"):
    env = {x["name"]: x["value"] for x in s[role]["env"]}; env.update(over)
    s[role]["env"] = [{"name": k, "value": v} for k, v in env.items()]
    if e["NODE"]:
        s[role]["nodeSelector"] = {"kubernetes.io/hostname": e["NODE"]}
print(yaml.safe_dump(d, sort_keys=False, allow_unicode=True))
PY
[ -z "${DRY_RUN:-}" ] || { kubectl create --dry-run=server -f "$OUT/manifest.yaml"; exit 0; }
T0=$(date +%s); kubectl create -f "$OUT/manifest.yaml"
until kubectl -n compute get pod "$APP-driver" -o jsonpath='{.status.phase}' 2>/dev/null | grep -E "Running|Succeeded|Failed" >/dev/null; do
  (( $(date +%s) - T0 < 300 )) || { echo "driver không khởi động sau 300 s" >&2; exit 1; }; sleep 3; done
echo "+$(( $(date +%s) - T0 )) s | driver đã chạy, đợi batch đầu (thường 3-5 phút)"
kubectl -n compute logs -f "$APP-driver" > "$OUT/driver.log" 2>&1 & LOGPID=$!
N=0; S=""
while :; do
  S=$(kubectl -n compute get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  P=$(kubectl -n compute get pods -o wide --no-headers 2>/dev/null | grep -E "$APP|trending.*exec" || true)
  ! grep -q "exec.*Running" <<<"$P" || echo "$P" > "$OUT/pods.txt"
  M=$(grep -c "\[trending\] batch=" "$OUT/driver.log" || true)
  [ "$M" = "$N" ] || { N=$M; echo "+$(( $(date +%s) - T0 )) s | $(grep '\[trending\] batch=' "$OUT/driver.log" | tail -1 | sed 's/.*\[trending\] //')"; }
  case "$S" in COMPLETED|FAILED) break ;; esac
  (( $(date +%s) - T0 < TIMEOUT )) || { echo "quá ${TIMEOUT}s" >&2; kubectl -n compute delete sparkapplication "$APP"; exit 1; }
  sleep 4
done
echo "== $APP: $S sau $(( $(date +%s) - T0 )) s"
[ "$S" = COMPLETED ] || { tail -30 "$OUT/driver.log"; exit 1; }
{ echo "seconds=$(( $(date +%s) - T0 )) shuffle=$SHUFFLE executors=$EXECUTORS max_per_trigger=$MAX_PER_TRIGGER checkpoint=$ROOT"
  grep "\[trending\] batch=" "$OUT/driver.log" | sed 's/ INFO.*\[trending\]//' || true; } > "$OUT/summary.txt"

echo "== Đọc lại kết quả từ Cassandra và Redis"
rows > "$OUT/cassandra_rows.jsonl"
redis_ zrevrange trending:latest 0 -1 withscores > "$OUT/redis_latest.txt"
echo "Cassandra: $(wc -l < "$OUT/cassandra_rows.jsonl") dòng; Redis: $(( $(wc -l < "$OUT/redis_latest.txt") / 2 )) sản phẩm, còn $(redis_ ttl trending:latest) s thì hết hạn"
hdfs_ -cat /shoppulse/replay/smoke.csv > /tmp/trending-events.csv
python3 tests/config/check_trending.py /tmp/trending-events.csv "$OUT/cassandra_rows.jsonl" "$OUT/redis_latest.txt" | tee "$OUT/check.txt"
rm -f /tmp/trending-events.csv
