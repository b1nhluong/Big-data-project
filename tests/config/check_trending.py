"""Tính lại bảng xếp hạng trending từ CSV gốc rồi so từng dòng với kết quả của Spark.

    python3 check_trending.py <events.csv> <trending.jsonl> [redis.txt]

trending.jsonl: mỗi dòng một JSON (window_end, rank, product_id, score, views).
redis.txt: kết quả ZREVRANGE trending:latest 0 -1 WITHSCORES. Chỉ dùng thư viện chuẩn.

Spark chỉ ghi score và views. Số lần cart/purchase/remove trong top5_last_window đếm từ CSV gốc,
để giải thích điểm: score = views×1 + carts×3 + purchases×5 − removes×1.
"""
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

WEIGHT = {"view": 1.0, "cart": 3.0, "remove_from_cart": -1.0, "purchase": 5.0}
WINDOW, SLIDE, WATERMARK, TOP_K = 10, 1, 10, 50     # phút, phút, phút, số sản phẩm


def parse(s):
    s = s.replace(" UTC", "").replace("Z", "").replace("T", " ").split(".")[0].split("+")[0]
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


def expected(path):
    score, newest = defaultdict(lambda: defaultdict(float)), None
    counts = defaultdict(Counter)       # (giờ đóng cửa sổ, sản phẩm) -> số sự kiện mỗi loại
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ts = parse(r["event_time"])
            newest = ts if newest is None else max(newest, ts)
            first_end = ts.replace(second=0) + timedelta(minutes=SLIDE)
            for i in range(WINDOW // SLIDE):
                end, pid = first_end + timedelta(minutes=i * SLIDE), int(r["product_id"])
                score[end][pid] += WEIGHT[r["event_type"]]
                counts[(end, pid)][r["event_type"]] += 1
    closed = newest - timedelta(minutes=WATERMARK)
    out = {}
    for end in score:
        if end <= closed:
            top = sorted(score[end].items(), key=lambda kv: (-kv[1], kv[0]))[:TOP_K]
            for rank, (pid, s) in enumerate(top, 1):
                out[(end, rank)] = (pid, s, counts[(end, pid)]["view"])
    return out, newest, closed, counts


def explain(row, n):
    pid, score, views = row
    return {"product_id": pid, "score": score, "views": views, "carts": n["cart"],
            "purchases": n["purchase"], "removes": n["remove_from_cart"],
            "formula": " + ".join(f"{n[t]}×{WEIGHT[t]:g}" for t in ("view", "cart", "purchase"))
                       + (f" - {n['remove_from_cart']}×1" if n["remove_from_cart"] else "")
                       + f" = {sum(WEIGHT[t] * n[t] for t in WEIGHT):g}"}


def main():
    want, newest, closed, counts = expected(sys.argv[1])
    got = {}
    with open(sys.argv[2], encoding="utf-8") as f:
        for line in f:
            if line.strip().startswith("{"):
                r = json.loads(line)
                got[(parse(r["window_end"]), int(r["rank"]))] = (int(r["product_id"]), float(r["score"]), int(r["views"]))
    same = sum(got.get(k) == v for k, v in want.items())
    ends = sorted({k[0] for k in got})
    res = {"newest_event": str(newest), "last_closed_window": str(closed),
           "expected_rows": len(want), "spark_rows": len(got), "matched_rows": same,
           "missing": len(want.keys() - got.keys()), "extra": len(got.keys() - want.keys()),
           "windows": len(ends), "first_window_end": str(ends[0]) if ends else None,
           "last_window_end": str(ends[-1]) if ends else None}
    ok = bool(want) and same == len(want) == len(got)
    if len(sys.argv) > 3 and ends:
        with open(sys.argv[3], encoding="utf-8") as f:
            v = f.read().split()
        redis = {int(p): float(s) for p, s in zip(v[::2], v[1::2])}
        last = {got[k][0]: got[k][1] for k in got if k[0] == ends[-1]}
        res["redis_products"], res["redis_equals_last_window"] = len(redis), redis == last
        ok = ok and redis == last
    res["top5_last_window"] = [explain(got[(ends[-1], i)], counts[(ends[-1], got[(ends[-1], i)][0])])
                               for i in range(1, 6) if ends and (ends[-1], i) in got]
    print(json.dumps(res, ensure_ascii=False, indent=1))
    print("TRENDING:", "ĐẠT" if ok else "CHƯA ĐẠT")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
