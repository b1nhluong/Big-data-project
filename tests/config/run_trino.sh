#!/usr/bin/env bash
# Dựng Trino một node, chạy 3 truy vấn liên nguồn HDFS + Cassandra và ghi lại kết quả, thời gian.
#
#   bash tests/config/run_trino.sh          # dựng (lần đầu tải image khoảng 1 GB) rồi truy vấn
#   bash tests/config/run_trino.sh down     # gỡ Trino, không đụng dữ liệu HDFS/Cassandra
set -euo pipefail
cd "$(dirname "$0")/../.."
K="kubectl -n serving"; OUT=${OUT:-$HOME/evidence/trino}; mkdir -p "$OUT"
if [ "${1:-}" = down ]; then kubectl delete -f infra/k8s/trino/trino-smoke.yaml --ignore-not-found; exit 0; fi
T0=$(date +%s)
kubectl apply -f infra/k8s/trino/hadoop-conf.yaml -f infra/k8s/trino/trino-smoke.yaml
echo "== Đợi Trino sẵn sàng (lần đầu phải tải image khoảng 1 GB)"
until [ "$($K get deploy trino-smoke -o jsonpath='{.status.readyReplicas}')" = 1 ]; do
  (( $(date +%s) - T0 < ${TIMEOUT:-1500} )) || { echo "Trino chưa lên" >&2; $K describe pod -l app=trino-smoke | tail -8; exit 1; }
  echo "+$(( $(date +%s) - T0 )) s | $($K get pods -l app=trino-smoke --no-headers | tr -s ' ' | cut -d' ' -f1-4 | tr '\n' ' ')"
  R=$($K get pods -l app=trino-smoke -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null || true)
  [ "${R:-0}" -lt 2 ] || { echo "Trino khởi động lỗi, log:" >&2; $K logs deploy/trino-smoke --previous --tail=200 | grep -E "ERROR|Error|Configuration|property" | tail -12; exit 1; }
  sleep 10
done
echo "Trino sẵn sàng sau $(( $(date +%s) - T0 )) s"
$K get pods -l app=trino-smoke -o wide > "$OUT/pods.txt"
trino_() { $K exec -i deploy/trino-smoke -- trino --output-format "${FMT:-ALIGNED}" "$@" 2> >(grep -vE "WARNING|jline" >&2); }
echo "== Tạo bảng ngoài trên HDFS"; trino_ < tests/config/trino_smoke.sql
q() {   # q <tên> <mô tả> <SQL>: chạy một câu, in kết quả và thời gian do Trino tự đo
  local t; t=$(date +%s%3N)
  echo; echo "== $2"; printf '%s\n' "$3" > "$OUT/$1.sql"
  trino_ --source "$1" --execute "$3" | tee "$OUT/$1.txt"
}
BATCH="SELECT cat_l1, count_if(event_type='view') views, count_if(event_type='purchase') purchases,
         coalesce(sum(price) FILTER (WHERE event_type='purchase'), 0) revenue
  FROM hive.smoke.events WHERE event_date = DATE '2019-11-01' GROUP BY cat_l1"
SPEED="SELECT cat_l1, sum(views) views, sum(purchases) purchases, sum(revenue) revenue
  FROM cassandra.shoppulse.kpi_minute WHERE day = DATE '2019-11-01' GROUP BY cat_l1"
SAME="(b.views = s.views AND b.purchases = s.purchases AND abs(b.revenue - s.revenue) < 0.01)"
LAMBDA="SELECT 'batch' layer, count_if(event_type='view') views, count_if(event_type='purchase') purchases,
         coalesce(sum(price) FILTER (WHERE event_type='purchase'), 0) revenue
  FROM hive.smoke.events WHERE event_date = DATE '2019-11-01' AND event_ts < TIMESTAMP '2019-11-01 00:16:00'
  UNION ALL SELECT 'speed', sum(views), sum(purchases), sum(revenue) FROM cassandra.shoppulse.kpi_minute
  WHERE day = DATE '2019-11-01' AND window_start >= TIMESTAMP '2019-11-01 00:16:00 UTC'"
TREND="FROM cassandra.shoppulse.trending_by_window t JOIN hive.smoke.dim_product p ON p.product_id = t.product_id
WHERE t.day = DATE '2019-11-01' AND t.rank <= 10
  AND t.window_end = (SELECT max(window_end) FROM cassandra.shoppulse.trending_by_window WHERE day = DATE '2019-11-01')"

q q1_reconcile "1) Đối chiếu batch (HDFS) với speed (Cassandra) theo nhóm hàng, trong một câu SQL" \
"WITH b AS ($BATCH), s AS ($SPEED)
SELECT coalesce(b.cat_l1, s.cat_l1) cat_l1, b.views batch_views, s.views speed_views, b.purchases batch_buy,
       s.purchases speed_buy, round(b.revenue, 2) batch_revenue, round(s.revenue, 2) speed_revenue,
       coalesce($SAME, false) khop
FROM b FULL JOIN s ON b.cat_l1 = s.cat_l1 ORDER BY batch_views DESC"
q q2_lambda "2) View Lambda: trước 00:16 lấy từ batch, từ 00:16 lấy từ speed" \
"WITH u AS ($LAMBDA)
SELECT coalesce(layer, 'TONG') layer, sum(views) views, sum(purchases) purchases, round(sum(revenue), 2) revenue
FROM u GROUP BY ROLLUP (layer) ORDER BY 1"
q q3_trending "3) Trending (Cassandra) ghép thông tin sản phẩm (HDFS)" \
"SELECT t.rank, t.product_id, p.brand, p.cat_l1, t.score, t.views
$TREND ORDER BY t.rank"

echo; echo "== Thời gian do Trino đo (ms)"
trino_ --execute "SELECT source, state, date_diff('millisecond', created, \"end\") tong_ms
  FROM system.runtime.queries WHERE source IN ('q1_reconcile', 'q2_lambda', 'q3_trending') ORDER BY created" | tee "$OUT/timings.txt"
FMT=CSV_UNQUOTED
R=$(trino_ --execute "WITH b AS ($BATCH), s AS ($SPEED), u AS ($LAMBDA)
SELECT (SELECT count(*) FROM b FULL JOIN s ON b.cat_l1 = s.cat_l1 WHERE NOT coalesce($SAME, false)),
       (SELECT sum(views) FROM u), (SELECT sum(purchases) FROM u), (SELECT CAST(sum(revenue) AS decimal(18,2)) FROM u),
       (SELECT count(*) $TREND)" | tr -d '\r')
echo; echo "nhóm hàng lệch, view, lượt mua, doanh thu (Lambda), dòng trending = $R" | tee "$OUT/result.txt"
if [ "$R" = "0,4894,54,21613.68,10" ]; then echo "TRINO: ĐẠT" | tee -a "$OUT/result.txt"
else echo "TRINO: CHƯA ĐẠT (cần 0,4894,54,21613.68,10; dòng trending = 0 thì chạy run_trending.sh trước)" | tee -a "$OUT/result.txt"; exit 1; fi
