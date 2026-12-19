#!/usr/bin/env bash
# [TV3] Chaos 2 — Kill driver kpi-minute giữa một micro-batch chưa commit.
# Kỳ vọng: Spark Operator tạo driver mới, đọc checkpoint (offset + state) trên HDFS, chạy lại
#          micro-batch dở dang; đối soát từng phút với batch khớp 100% (exactly-once).
#
# Cô lập: đọc topic shoppulse.chaos.events (kill_kafka_broker.sh đã ghi), dùng lake và checkpoint
# mới cho mỗi lần chạy. Không đụng lake-smoke, lake của serving hay Cassandra.
# Batch đối chiếu là bản sao silver của lake-smoke, cùng fixture 5.000 sự kiện.
#
# Sửa so với bản đầu: driver mới trùng tên pod cũ nên phải so UID; chỉ kill khi đã có offsets/N
# mà chưa có commits/N, nếu không thì không chứng minh được gì.
#
#   bash tests/chaos/kill_streaming_driver.sh | tee ~/evidence/chaos/chaos_spark_driver.log
set -euo pipefail
cd "$(dirname "$0")/../.."
. tests/chaos/lib_kafka.sh
TIMEOUT=${TIMEOUT:-1800}; POLL=${POLL:-5}; EXPECT_KEYS=${EXPECT_KEYS:-305}; MAX_PER_TRIGGER=${MAX_PER_TRIGGER:-2500}
OUT=${OUT:-$HOME/evidence/chaos}; mkdir -p "$OUT"
RUN=$(date -u +%m%d-%H%M%S); LAKE=lake-chaos-$RUN; CKROOT=checkpoints-chaos-$RUN
APP=chaos-kpi-minute; DRV=$APP-driver; REC=reconcile-chaos
CK=/shoppulse/$CKROOT/kpi_minute
hdfs_() { kubectl -n storage exec hdfs-namenode-0 -- env HADOOP_USER_NAME=spark hdfs dfs "$@"; }
app_state() { kubectl -n compute get sparkapplication "$1" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true; }
driver() { kubectl -n compute get pod "$DRV" -o jsonpath='{.metadata.uid} {.status.phase}' 2>/dev/null || true; }
LOGPID=""
cleanup() {
  [ -z "$LOGPID" ] || kill "$LOGPID" 2>/dev/null || true
  kubectl -n compute delete sparkapplication "$APP" --ignore-not-found >/dev/null 2>&1 || true
  kafka_logout
}
trap cleanup EXIT
expired() { (( $(date +%s) - $1 > TIMEOUT )); }
die() { env_watch; echo "LỖI: $*" >&2; exit 1; }
# In "offset_lớn_nhất commit_lớn_nhất" (-1 nếu chưa có)
progress() {
  hdfs_ -ls "$CK/offsets" "$CK/commits" 2>/dev/null | awk '
    BEGIN {o=-1; c=-1} match($NF, /\/(offsets|commits)\/[0-9]+$/) {
      n=split($NF, p, "/"); v=p[n]+0; if (p[n-1]=="offsets") {if (v>o) o=v} else if (v>c) c=v}
    END {print o, c}' || true
}
offset_sum() {    # tổng offset Kafka ghi trong offsets/N
  hdfs_ -cat "$CK/offsets/$1" 2>/dev/null | python3 -c '
import json, sys
lines = [x for x in sys.stdin.read().splitlines() if x.strip()]
print(sum(v for t in json.loads(lines[-1]).values() for v in t.values()) if lines else 0)' 2>/dev/null || echo 0
}

echo "== Kiểm tra trước $(date -u +%FT%TZ)"
BUSY=$(kubectl -n compute get sparkapplications --no-headers \
  -o custom-columns=N:.metadata.name,S:.status.applicationState.state 2>/dev/null | grep -vE "COMPLETED|FAILED" || true)
[ -z "$BUSY" ] || die "compute đang có job khác: $BUSY"
ENV0=$(env_state); echo "$ENV0"
[ -n "$ENV0" ] && ! grep -E 'ready=(False|Unknown)' <<<"$ENV0" || die "có node chưa Ready"
kafka_login
TOTAL=$(topic_total); echo "Topic $TOPIC có $TOTAL bản ghi"
[ "$TOTAL" != "?" ] && [ "$TOTAL" -gt 0 ] || die "topic trống, chạy kill_kafka_broker.sh trước"
hdfs_ -test -d /shoppulse/lake-smoke/silver/events || die "chưa có silver của Case 1"
echo "== Chép silver của Case 1 sang $LAKE (có thể mất vài phút)"
hdfs_ -mkdir -p "/shoppulse/$LAKE" "/shoppulse/$CKROOT"
hdfs_ -cp /shoppulse/lake-smoke/silver "/shoppulse/$LAKE/silver"

sed -e "s/name: stream-kpi-minute/name: $APP/" -e "s/profile: smoke/profile: chaos/" \
    -e "s/shoppulse\.smoke\.events/$TOPIC/" -e "s#/shoppulse/lake-smoke#/shoppulse/$LAKE#" \
    -e "s#/shoppulse/checkpoints-smoke#/shoppulse/$CKROOT#" \
    -e "s/\"--trigger\", \"10 seconds\"/\"--trigger\", \"10 seconds\", \"--max-per-trigger\", \"$MAX_PER_TRIGGER\"/" \
    infra/k8s/spark/smoke/stream-kpi-minute.yaml | kubectl create -f -
T=$(date +%s)
until D=$(driver); [ "${D#* }" = Running ]; do expired "$T" && die "driver không chạy"; sleep "$POLL"; done
OLD=${D% *}; echo "Driver thứ nhất chạy sau $(( $(date +%s) - T )) s (uid $OLD)"
kubectl -n compute logs -f "$DRV" > "$OUT/chaos_driver_1.log" 2>&1 & LOGPID=$!

echo "== Đợi micro-batch 0 commit và micro-batch kế tiếp đang chạy dở"
T=$(date +%s); LAST=""
while :; do
  read -r O C <<<"$(progress)"; O=${O:--1}; C=${C:--1}
  [ "$O $C" = "$LAST" ] || { echo "+$(( $(date +%s) - T )) s | offsets=$O commits=$C"; LAST="$O $C"; }
  if (( C >= 0 && O > C )); then break; fi
  if (( C >= 1 )) && [ "$(offset_sum "$C")" = "$TOTAL" ]; then die "stream xử lý xong trước khi kịp kill; chạy lại với MAX_PER_TRIGGER=500"; fi
  env_watch; [ -z "$NOISE" ] || die "dừng trước khi kill, chạy lại khi cụm ổn định"
  expired "$T" && die "không thấy micro-batch dở dang"; sleep "$POLL"
done
echo "== [SỰ CỐ] kill driver lúc $(date -u +%FT%TZ), khi offsets/$O đã ghi và commits/$O chưa có"
T0=$(date +%s)
kubectl -n compute delete pod "$DRV" --grace-period=0 --force 2>&1 | grep -v Warning || true
sleep 3; read -r O2 C2 <<<"$(progress)"; O2=${O2:--1}; C2=${C2:-$O}
echo "Checkpoint ngay sau khi kill: offsets=$O2 commits=$C2"
MIDBATCH=0; if (( C2 < O )); then MIDBATCH=1; fi

LAST=""
while :; do
  D=$(driver); S=$(app_state "$APP")
  [ "$S" = "$LAST" ] || { echo "+$(( $(date +%s) - T0 )) s | SparkApplication: ${S:-?}"; LAST=$S; }
  [ -n "$D" ] && [ "${D% *}" != "$OLD" ] && [ "${D#* }" = Running ] && break
  expired "$T0" && die "không có driver mới"; sleep "$POLL"
done
RTO=$(( $(date +%s) - T0 )); echo "== [PHỤC HỒI] driver mới (uid ${D% *}) chạy sau $RTO s"
kubectl -n compute logs -f "$DRV" > "$OUT/chaos_driver_2.log" 2>&1 & LOGPID=$!
LAST=""; FIRST=0
while :; do
  read -r O3 C3 <<<"$(progress)"; O3=${O3:--1}; C3=${C3:--1}
  [ "$O3 $C3" = "$LAST" ] || { echo "+$(( $(date +%s) - T0 )) s | offsets=$O3 commits=$C3"; LAST="$O3 $C3"; }
  if [ "$FIRST" = 0 ] && (( C3 >= O )); then FIRST=$(( $(date +%s) - T0 )); echo "Micro-batch $O dở dang đã commit sau $FIRST s"; fi
  if (( C3 >= O )) && [ "$(offset_sum "$C3")" = "$TOTAL" ]; then break; fi
  env_watch; expired "$T0" && die "stream không xử lý hết"; sleep "$POLL"
done
echo "Đã commit đủ $TOTAL offset sau $(( $(date +%s) - T0 )) s kể từ sự cố"
sleep 5; kubectl -n compute delete sparkapplication "$APP"
T=$(date +%s)
while kubectl -n compute get pods --no-headers 2>/dev/null | grep "$APP\|^kpi-minute" | grep -v Completed >/dev/null; do
  expired "$T" && break; sleep "$POLL"; done

echo "== Đối soát từng phút với batch"
kubectl -n compute delete sparkapplication "$REC" --ignore-not-found
python3 scripts/render_spark_app.py --job "$REC" --script batch/reconciliation.py --profile smoke \
    --args="--sink-mode local --include-last-window" \
  | sed -e "s#/shoppulse/lake-smoke#/shoppulse/$LAKE#" -e "s#/shoppulse/checkpoints-smoke#/shoppulse/$CKROOT#" | kubectl create -f -
T=$(date +%s)
until S=$(app_state "$REC"); [ "$S" = COMPLETED ] || [ "$S" = FAILED ]; do expired "$T" && die "đối soát quá hạn"; sleep "$POLL"; done
kubectl -n compute logs "$REC-driver" > "$OUT/chaos_driver_reconcile.log" 2>&1 || true
[ "$S" = COMPLETED ] || die "job đối soát thất bại, xem $OUT/chaos_driver_reconcile.log"
hdfs_ -cat "/shoppulse/$LAKE/reports/reconciliation/*/part-*" 2>/dev/null > "$OUT/reconciliation_chaos_driver.json"
cat "$OUT/reconciliation_chaos_driver.json"
env_watch
NOISE="$NOISE" python3 - "$OUT/reconciliation_chaos_driver.json" "$EXPECT_KEYS" "$MIDBATCH" "$RTO" "$FIRST" <<'PY'
import json, os, sys
r = json.load(open(sys.argv[1], encoding="utf-8")); keys, mid, rto, first = map(int, sys.argv[2:6])
print(f"== KẾT QUẢ: khớp {r['exact_match_keys']}/{r['total_keys']} khóa (cần {keys}); kill giữa micro-batch: "
      f"{'có' if mid else 'không'}; driver mới sau {rto} s; micro-batch dở dang commit sau {first} s")
ok = r["all_keys_matched"] and r["total_keys"] == keys and mid == 1
if os.environ.get("NOISE"):
    print("CHAOS_DRIVER: KHÔNG KẾT LUẬN ĐƯỢC, có sự cố ngoài kịch bản"); sys.exit(3)
print("CHAOS_DRIVER:", "ĐẠT" if ok else "CHƯA ĐẠT, xem log"); sys.exit(not ok)
PY
