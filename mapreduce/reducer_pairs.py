#!/usr/bin/env python3
"""[TV1] MapReduce job 1 — Reduce: gom sản phẩm của một phiên -> phát (a,b) 1 cho mỗi cặp.

Hadoop đã shuffle & sort theo khoá (session) nên các dòng cùng phiên nằm liền nhau.
Phiên có < 2 hoặc > MAX_PRODUCTS sản phẩm bị bỏ (tránh bùng nổ tổ hợp, giống bản Spark).
"""
import os
import sys

MAX_PRODUCTS = int(os.environ.get("MAX_PRODUCTS", "50"))


def flush(products):
    items = sorted(products, key=int)
    if 2 <= len(items) <= MAX_PRODUCTS:
        for i, a in enumerate(items):
            for b in items[i + 1:]:
                print(f"{a},{b}\t1")


current, products = None, set()
for line in sys.stdin:
    session, product = line.rstrip("\n").split("\t")
    if session != current:
        if current is not None:
            flush(products)
        current, products = session, set()
    products.add(product)
if current is not None:
    flush(products)
