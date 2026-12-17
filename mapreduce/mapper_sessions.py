#!/usr/bin/env python3
"""[TV1] MapReduce job 1 — Map: (user_session, product_id, event_type) -> (session, product).

Đầu vào: TSV do mapreduce/export_input.py xuất từ silver/events.
Chỉ giữ view/cart (giống Spark gold_products.coview_pairs).
"""
import sys

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 3:
        continue                      # dòng hỏng: bỏ qua (có thể đếm bằng counter)
    session, product, event_type = parts
    if event_type in ("view", "cart") and session:
        print(f"{session}\t{product}")
