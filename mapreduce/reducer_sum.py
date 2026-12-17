#!/usr/bin/env python3
"""[TV1] MapReduce job 2 — Combiner & Reducer: cộng số phiên cho mỗi cặp sản phẩm.

Dùng làm combiner (cộng cục bộ ở phía map -> giảm dữ liệu shuffle qua mạng)
và làm reducer (với MIN_SUPPORT > 1 thì lọc cặp hiếm; combiner phải đặt MIN_SUPPORT=1).
"""
import os
import sys

MIN_SUPPORT = int(os.environ.get("MIN_SUPPORT", "1"))
current, total = None, 0
for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t")
    if key != current:
        if current is not None and total >= MIN_SUPPORT:
            print(f"{current}\t{total}")
        current, total = key, 0
    total += int(value)
if current is not None and total >= MIN_SUPPORT:
    print(f"{current}\t{total}")
