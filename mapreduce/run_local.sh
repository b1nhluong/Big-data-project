#!/usr/bin/env bash
# Mô phỏng Hadoop Streaming bằng pipe Unix: map | sort (= shuffle & sort) | reduce.
# Dùng để test logic trước khi chạy trên cụm.   Cách chạy: bash mapreduce/run_local.sh
set -euo pipefail
cd "$(dirname "$0")/.."
IN=${IN:-data/lake/mapreduce/input}
OUT=${OUT:-data/lake/mapreduce/output_local}
MIN_SUPPORT=${MIN_SUPPORT:-2}
mkdir -p "$OUT"
now() { python3 -c 'import time; print(time.time())'; }   # date +%N không có trên macOS
start=$(now)
cat "$IN"/part-* | python3 mapreduce/mapper_sessions.py | LC_ALL=C sort -t$'\t' -k1,1 \
  | python3 mapreduce/reducer_pairs.py > "$OUT/job1.tsv"
LC_ALL=C sort -t$'\t' -k1,1 "$OUT/job1.tsv" | MIN_SUPPORT=$MIN_SUPPORT python3 mapreduce/reducer_sum.py > "$OUT/pairs.tsv"
end=$(now)
echo "pairs: $(wc -l < "$OUT/pairs.tsv")  time_s: $(python3 -c "print(round($end - $start, 3))")"
