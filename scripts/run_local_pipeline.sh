#!/usr/bin/env bash
# Chạy A trên dữ liệu mẫu hoặc một CSV smoke đã chọn, không dùng data/raw cũ.
set -euo pipefail
cd "$(dirname "$0")/.."
repo="$PWD"
PYTHON="${PYTHON:-python3}"
EVENTS="${EVENTS:-3000}"
if [[ -n "${SMOKE_CSV:-}" ]]; then
  "$PYTHON" scripts/validate_smoke_csv.py -- "$SMOKE_CSV"
elif ! [[ "$EVENTS" =~ ^[1-9][0-9]{0,3}$ ]] || (( EVENTS > 9000 )); then
  echo "EVENTS tạo mẫu phải từ 1 đến 9000; để đọc CSV nhỏ, gửi SMOKE_CSV=..." >&2
  exit 2
fi
if [[ -n "${OUT_DIR:-}" ]]; then
  mkdir -- "$OUT_DIR"  # không ghi đè hoặc dùng lại thư mục đã tồn tại
  out="$(cd "$OUT_DIR" && pwd -P)"
else
  out="$(mktemp -d /tmp/shoppulse-a.XXXXXXXX)"
fi
echo "SHOPPULSE_A_OUTPUT=$out"
mkdir "$out/raw"
# Khóa profile, tất cả đích ghi và đích sink kể cả khi shell có biến dự án khác.
export PYSPARK_PYTHON="$("$PYTHON" -c 'import sys; print(sys.executable)')"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export SHOPPULSE_PROFILE=local SHOPPULSE_CONFIG="$repo/conf/shoppulse.yaml" PYTHONPATH="$repo"
export SHOPPULSE_RAW_ROOT="$out/raw" SHOPPULSE_LAKE_ROOT="$out/lake"
export SHOPPULSE_REPORT_ROOT="$out/reports" SHOPPULSE_REPORT_DIR="$out/reports"
export SHOPPULSE_CHECKPOINT_ROOT="$out/checkpoints"
export SHOPPULSE_WAREHOUSE_DIR="$out/warehouse" SHOPPULSE_LOCAL_SPARK_ROOT="$out/spark"
export SHOPPULSE_STREAM_INPUT_DIR="$out/stream_in" SHOPPULSE_MODELS_ROOT="$out/models"
export SHOPPULSE_SINK_MODE=local SHOPPULSE_SPARK_MASTER="local[2]" SHOPPULSE_SHUFFLE_PARTITIONS=4
export SHOPPULSE_METRICS_PORT=null PYTHONDONTWRITEBYTECODE=1
if [[ -n "${SMOKE_CSV:-}" ]]; then
  cp -- "$SMOKE_CSV" "$out/raw/smoke.csv"
  echo "Nguồn: một CSV smoke đã chọn; không tự suy đoán nguồn gốc."
else
  "$PYTHON" -m ingestion.generate_sample --events "$EVENTS" --days 1 --out "$out/raw"
  echo "Nguồn: dữ liệu mẫu, không đại diện REES46 thật hoặc kết quả trên cụm."
fi
if [[ "${DATA_ONLY:-0}" == 1 ]]; then
  exit 0
fi

"$PYTHON" -m ingestion.csv_to_parquet
"$PYTHON" -m batch.silver
"$PYTHON" -m batch.gold_kpis
"$PYTHON" -m ingestion.replayer --input "$out/raw/*.csv" --out-dir "$out/stream_in" --sink files --speed 0 --roll-every 2000
for job in bronze_sink kpi_minute; do
  "$PYTHON" -m "streaming.$job" --source files --format json --available-now --max-files-per-trigger 1
done
echo "Xong smoke local A: $out. Không chạy Kafka/HDFS thật và không tự đánh dấu batch-stream khớp."
