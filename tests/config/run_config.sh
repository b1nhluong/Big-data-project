#!/usr/bin/env bash
# Chạy job KPI phút với MỘT cấu hình thay đổi, trong lake và checkpoint riêng.
# Không ghi Cassandra, không đụng lake-smoke, topic chaos hay topic serving.
#
#   NAME=shuffle12 SHUFFLE=12 bash tests/config/run_config.sh
#
# Biến đổi được (mặc định = cấu hình gốc của nhóm):
#   SHUFFLE=64  EXECUTORS=2  MAX_PER_TRIGGER=2500  WINDOW="1 minute"  WATERMARK="10 minutes"
#   EXEC_MEMORY=1g  TRIGGER=now (xử lý hết rồi dừng) hoặc "10 seconds" (chạy tới khi hết HOLD giây)
#   NODE=k3s-win2 (để trống = Kubernetes tự xếp)  TOPIC=shoppulse.smoke.events
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${NAME:?Cần NAME=<tên lần chạy, chữ thường và số>}"
export NAME SHUFFLE=${SHUFFLE:-64} EXECUTORS=${EXECUTORS:-2} MAX_PER_TRIGGER=${MAX_PER_TRIGGER:-2500}
export WINDOW=${WINDOW:-1 minute} WATERMARK=${WATERMARK:-10 minutes} EXEC_MEMORY=${EXEC_MEMORY:-1g}
export TRIGGER=${TRIGGER:-now} NODE=${NODE-k3s-win2} TOPIC=${TOPIC:-shoppulse.smoke.events}
HOLD=${HOLD:-300}; TIMEOUT=${TIMEOUT:-1800}; OUT=${OUT:-$HOME/evidence/config}/$NAME
export ROOT=/shoppulse/config-test/$NAME-$(date -u +%m%d-%H%M%S) APP=cfg-$NAME
[[ "$NAME" =~ ^[a-z0-9-]{1,30}$ ]] || { echo "NAME chỉ gồm chữ thường, số, gạch nối" >&2; exit 2; }
mkdir -p "$OUT"
hdfs_() { kubectl -n storage exec hdfs-namenode-0 -- env HADOOP_USER_NAME=spark hdfs dfs "$@" 2> >(grep -v log4j >&2); }
state() { kubectl -n compute get sparkapplication "$APP" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true; }
BUSY=$(kubectl -n compute get sparkapplications --no-headers \
  -o custom-columns=N:.metadata.name,S:.status.applicationState.state | grep -vE "COMPLETED|FAILED" || true)
[ -z "$BUSY" ] || { echo "Đang có job khác: $BUSY" >&2; exit 1; }
LOGPID=""; trap '[ -z "$LOGPID" ] || kill "$LOGPID" 2>/dev/null || true' EXIT

echo "== $NAME: shuffle=$SHUFFLE executor=$EXECUTORS($EXEC_MEMORY) max/trigger=$MAX_PER_TRIGGER window=$WINDOW watermark=$WATERMARK trigger=$TRIGGER node=${NODE:-tự xếp} topic=$TOPIC"
hdfs_ -mkdir -p "$ROOT/lake/silver"
hdfs_ -cp /shoppulse/lake-smoke/silver/dim_product "$ROOT/lake/silver/dim_product"
kubectl -n compute delete sparkapplication "$APP" --ignore-not-found >/dev/null
python3 - > "$OUT/manifest.yaml" <<'PY'
import os, yaml
e = os.environ
d = yaml.safe_load(open("infra/k8s/spark/smoke/stream-kpi-minute.yaml", encoding="utf-8"))
d["metadata"]["name"] = e["APP"]; d["metadata"]["labels"]["profile"] = "config-test"
s = d["spec"]; s["restartPolicy"] = {"type": "Never"}
trig = ["--available-now"] if e["TRIGGER"] == "now" else ["--trigger", e["TRIGGER"]]
s["arguments"] = ["--source", "kafka", *trig, "--max-per-trigger", e["MAX_PER_TRIGGER"]]
s["sparkConf"]["spark.sql.shuffle.partitions"] = e["SHUFFLE"]
s["executor"]["instances"] = int(e["EXECUTORS"]); s["executor"]["memory"] = e["EXEC_MEMORY"]
fs = "hdfs://hdfs-namenode.storage.svc.cluster.local:8020" + e["ROOT"]
over = {"SHOPPULSE_TOPIC_EVENTS": e["TOPIC"], "SHOPPULSE_LAKE_ROOT": fs + "/lake",
        "SHOPPULSE_CHECKPOINT_ROOT": fs + "/checkpoints", "SHOPPULSE_SHUFFLE_PARTITIONS": e["SHUFFLE"],
        "SHOPPULSE_KPI_WINDOW": e["WINDOW"], "SHOPPULSE_WATERMARK_DELAY": e["WATERMARK"]}
for role in ("driver", "executor"):
    env = {x["name"]: x["value"] for x in s[role]["env"]}; env.update(over)
    s[role]["env"] = [{"name": k, "value": v} for k, v in env.items()]
    if e["NODE"]:
        s[role]["nodeSelector"] = {"kubernetes.io/hostname": e["NODE"]}
print(yaml.safe_dump(d, sort_keys=False, allow_unicode=True))
PY
T0=$(date +%s); kubectl create -f "$OUT/manifest.yaml"
until kubectl -n compute get pod "$APP-driver" -o jsonpath='{.status.phase}' 2>/dev/null | grep -E "Running|Succeeded|Failed" >/dev/null; do
  (( $(date +%s) - T0 < 300 )) || { echo "driver không khởi động sau 300 s" >&2; exit 1; }; sleep 3; done
kubectl -n compute logs -f "$APP-driver" > "$OUT/driver.log" 2>&1 & LOGPID=$!
PODS=""; N=0; TR=$(date +%s)
while :; do
  S=$(state)
  P=$(kubectl -n compute get pods -o wide --no-headers 2>/dev/null | grep -E "$APP-driver|^shoppulse-kpi-minute.*exec|^kpi-minute.*exec" || true)
  [ -z "$P" ] || [ "$(wc -l <<<"$P")" -lt "$(wc -l <<<"$PODS")" ] || { PODS=$P; echo "$P" > "$OUT/pods.txt"; }
  M=$(grep -c "\[kpi_minute\] batch=" "$OUT/driver.log" || true)
  [ "$M" = "$N" ] || { N=$M; echo "+$(( $(date +%s) - T0 )) s | $(grep '\[kpi_minute\] batch=' "$OUT/driver.log" | tail -1 | sed 's/.*\[kpi_minute\] //')"; }
  case "$S" in COMPLETED|FAILED) break ;; esac
  if [ "$TRIGGER" != now ] && (( $(date +%s) - TR > HOLD )); then
    kubectl -n compute delete sparkapplication "$APP" >/dev/null; S=STOPPED; break; fi
  (( $(date +%s) - T0 < TIMEOUT )) || { echo "quá ${TIMEOUT}s" >&2; kubectl -n compute delete sparkapplication "$APP"; exit 1; }
  sleep 4
done
sleep 2
echo "== $APP: ${S} sau $(( $(date +%s) - T0 )) s; HDFS $ROOT"
{ echo "root=$ROOT state=$S seconds=$(( $(date +%s) - T0 ))"; grep "\[kpi_minute\] batch=" "$OUT/driver.log" | sed 's/ INFO.*\[kpi_minute\]//' || true; } | tee "$OUT/summary.txt"
hdfs_ -ls -R "$ROOT/checkpoints/kpi_minute/offsets" "$ROOT/checkpoints/kpi_minute/commits" > "$OUT/checkpoint_ls.txt" || true
hdfs_ -count "$ROOT/checkpoints/kpi_minute/state" | tee "$OUT/state_count.txt" || true
[ "$S" != FAILED ] || { tail -25 "$OUT/driver.log"; exit 1; }
