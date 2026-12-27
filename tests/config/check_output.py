"""Đối chiếu output của run_config.sh với CSV gốc (chạy trên máy, không cần Spark).

    python tests/config/check_output.py <thư mục kpi_minute> <fixture.csv> --window 1 [--silver <silver/events>]

Mỗi khóa (cat_l1, window_start) lấy bản ghi của batch mới nhất, không cộng mọi phiên bản.
"""
import argparse
import json
from pathlib import Path

import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("kpi"), ap.add_argument("csv")
ap.add_argument("--window", type=int, default=1, help="số phút của cửa sổ")
ap.add_argument("--silver", help="silver/events của batch để so từng khóa")
a = ap.parse_args()

parts = []
for f in sorted(Path(a.kpi).glob("batch_id=*/*.parquet")):
    d = pd.read_parquet(f)
    parts.append(d.assign(batch_id=int(f.parent.name.split("=")[1])))
raw = pd.concat(parts)
kpi = raw.sort_values("batch_id").groupby(["cat_l1", "window_start"], as_index=False).last()
length = (kpi["window_end"] - kpi["window_start"]).dt.total_seconds().unique() / 60
src = pd.read_csv(a.csv)
out = {"batches": int(raw.batch_id.nunique()), "keys": len(kpi), "windows": int(kpi.window_start.nunique()),
       "window_minutes": sorted(length.tolist()), "views": int(kpi["views"].sum()), "carts": int(kpi.carts.sum()),
       "purchases": int(kpi.purchases.sum()), "revenue": round(float(kpi.revenue.sum()), 2),
       "csv_events": len(src), "csv_views": int((src.event_type == "view").sum()),
       "csv_purchases": int((src.event_type == "purchase").sum())}
if a.silver:
    s = pd.concat(pd.read_parquet(f) for f in Path(a.silver).rglob("*.parquet"))
    s["window_start"] = s.event_ts.dt.floor(f"{a.window}min")
    s["p"] = s.price.where(s.event_type == "purchase", 0.0).astype(float)
    b = s.groupby(["cat_l1", "window_start"]).agg(
        bv=("event_type", lambda x: (x == "view").sum()), bc=("event_type", lambda x: (x == "cart").sum()),
        bp=("event_type", lambda x: (x == "purchase").sum()), br=("p", "sum")).reset_index()
    for d in (b, kpi):
        d["window_start"] = pd.to_datetime(d.window_start, utc=True).dt.tz_localize(None).astype("datetime64[us]")
    m = b.merge(kpi, on=["cat_l1", "window_start"], how="outer").fillna(
        {c: 0 for c in ("bv", "bc", "bp", "br", "views", "carts", "purchases", "revenue")})
    ok = (m.bv == m["views"]) & (m.bc == m.carts) & (m.bp == m.purchases) & ((m.br - m.revenue).abs() < 0.005)
    out |= {"batch_keys": len(b), "matched_keys": int(ok.sum()), "total_keys": len(m), "batch_views": int(b.bv.sum())}
print(json.dumps(out, ensure_ascii=False))
