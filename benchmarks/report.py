"""Tổng hợp benchmarks/results/*.json thành docs/results.md (dán thẳng vào báo cáo).

    python -m benchmarks.report
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "benchmarks" / "results"
OUT = ROOT / "docs" / "results.md"


def load(name: str) -> dict:
    p = RES / f"{name}.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def table(headers: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def main() -> None:
    parts = ["# Kết quả đo được (tự sinh bởi `python -m benchmarks.report`)", "",
             "> Số liệu dưới đây là của lần chạy gần nhất. Profile, số dòng và thời điểm chạy ghi ở",
             "> từng mục. Chạy trên dữ liệu mẫu cho số khác với dữ liệu REES46 thật — khi nộp báo",
             "> cáo cuối kỳ, chạy lại trên cụm với dữ liệu thật rồi sinh lại file này.", ""]

    d = load("silver_dq")
    if d:
        parts += ["## 1. Chất lượng dữ liệu (bronze → silver)", "",
                  table(["Chỉ số", "Giá trị"], [["Dòng vào", d["rows_in"]], ["Dòng ra", d["rows_out"]],
                        ["Trùng lặp đã loại (gồm phần chồng lấn lịch sử ∪ stream)", d.get("duplicates_removed")],
                        ["Theo luật DQ", d["dq_counts"]], ["% thiếu brand", d["null_brand_pct"]],
                        ["% danh mục unknown", d["unknown_category_pct"]],
                        ["% sự kiện trong khung khuyến mãi", d["promo_event_pct"]]]), ""]
    d = load("reconciliation")
    if d:
        parts += ["## 2. Đối soát Lambda (speed vs batch)", "",
                  f"Khoảng thời gian: {d['range_start']} → {d['range_end']}", "",
                  table(["", "Batch", "Speed", "Khớp"], [
                      ["Lượt xem", d["b_views"], d["s_views"], f"{d['views_match_pct']}%"],
                      ["Đơn mua", d["b_purchases"], d["s_purchases"], f"{d['purchases_match_pct']}%"],
                      ["Doanh thu", d["b_revenue"], d["s_revenue"], f"sai số {d['revenue_rel_error_pct']}%"]]), ""]
    d = load("optimization")
    if d:
        parts += [f"## 3. Tối ưu Spark ({d['rows']:,} dòng, median của {d['repeat']} lần)", ""]
        rows = []
        for exp in ("udf", "join", "multi_join", "pruning", "cache", "skew", "aqe"):
            for variant, v in (d.get(exp) or {}).items():
                if isinstance(v, dict) and "median_s" in v:
                    extra = ", ".join(f"{k}={v[k]}" for k in ("join", "exchanges", "partition_filters") if k in v)
                    rows.append([exp, variant, v["median_s"], extra])
        parts += [table(["Thí nghiệm", "Biến thể", "Thời gian (s)", "Ghi chú plan"], rows), "",
                  "Execution plan đầy đủ: `docs/plans/*.txt`.", ""]
    d = load("format_benchmark")
    if d:
        rows = [[k, v["size_mb"], v.get("size_vs_csv"), v["write_s"], v["full_scan_s"], v["two_column_query_s"]]
                for k, v in d.items() if isinstance(v, dict) and "size_mb" in v]
        parts += [f"## 4. Định dạng lưu trữ ({d['rows']:,} dòng)", "",
                  table(["Định dạng", "MB", "so với CSV", "Ghi (s)", "Quét toàn bộ (s)", "Truy vấn 2 cột (s)"], rows), ""]
    d = load("bronze_layout")
    if d and d.get("variants"):
        rows = [[k, v["codec"], v["size_mb"], v["size_vs_baseline"], v["bytes_per_row"],
                 v["q_sessions_seconds"], v["q_user_lookup_seconds"]]
                for k, v in d["variants"].items()]
        parts += [f"### 4b. Tối ưu bố cục Parquet trên dữ liệu REES46 thật ({d['rows']:,} dòng, ngày {', '.join(d['dates'])})", "",
                  table(["Biến thể", "Codec", "MB", "so với baseline", "Bytes/dòng", "Query session (s)", "Lookup user (s)"], rows), ""]
    d = load("mapreduce_vs_spark")
    if d:
        parts += ["## 5. MapReduce vs Spark (cặp sản phẩm xem cùng phiên)", "",
                  table(["", "MapReduce", "Spark"], [["Thời gian (s)", round(d["mapreduce_seconds"], 2), d["spark_seconds"]],
                                                    ["Số cặp", d["mapreduce_pairs"], d["spark_pairs"]]]),
                  "", f"Số cặp lệch giữa hai cách: **{d['mismatched_pairs']}**.", ""]
    d = load("rdd_vs_dataframe")
    if d:
        parts += ["## 6. RDD vs DataFrame", "",
                  (f"RDD {d['rdd_seconds']} s, DataFrame {d['dataframe_seconds']} s (nhanh hơn {d['speedup']}×), "
                   f"kết quả khớp: {d['results_match']}."), ""]
    d = load("ml_propensity")
    if d:
        parts += ["## 7. Dự đoán mua (Spark ML Pipeline)", "",
                  table(["Mô hình", "AUC-ROC", "AUC-PR", "Precision", "Recall"],
                        [[k, d[k]["auc_roc"], d[k]["auc_pr"], d[k]["precision"], d[k]["recall"]] for k in ("logreg", "gbt")]),
                  "", f"Mô hình được chọn: **{d['selected_model']}**. Tỉ lệ phiên có mua: {d['positive_rate']}.", ""]
    d = load("ml_als")
    if d:
        rows = [[k, d[k]["precisionAtK"], d[k]["ndcgAtK"], d[k]["meanAveragePrecisionAtK"], d[k]["recallAtK"]]
                for k in ("als", "als_new_items_only", "popularity_baseline") if k in d]
        parts += ["## 8. Gợi ý sản phẩm ALS (k = 10)", "",
                  table(["Phương pháp", "Precision@10", "NDCG@10", "MAP@10", "Recall@10"], rows), ""]
    d = load("ml_segmentation")
    if d:
        parts += ["## 9. Phân khúc KMeans", "", f"Silhouette theo k: {d['silhouette_by_k']} → chọn k = {d['best_k']}.", "",
                  table(list(d["clusters"][0].keys()), [list(c.values()) for c in d["clusters"]]), ""]
    d = load("ml_product_graph")
    if d:
        parts += ["## 10. Đồ thị sản phẩm", "", (f"{d['vertices']} đỉnh, {d['edges']} cạnh, engine = {d['engine']}, "
                                                f"PageRank {d['pagerank_s']} s."), ""]
    d = load("ml_timeseries")
    if d:
        parts += ["## 11. Chuỗi thời gian", "", (f"WAPE backtest 7 ngày: Holt+mùa vụ {d['backtest_wape_holt']}, "
                                                f"naive mùa vụ {d['backtest_wape_seasonal_naive']}; "
                                                f"số ngày bất thường: {d['anomalies']}."), ""]
    d = load("ml_stats")
    if d:
        c = d["chi_square_hour_band_vs_purchase"]
        parts += ["## 12. Thống kê", "", f"Chi-square khung giờ × mua: χ² = {c['statistic']}, p = {c['p_value']:.4g} → {c['conclusion']}.",
                  "", f"Tương quan Spearman với nhãn mua: {d['corr_spearman_with_label']}", ""]
    OUT.write_text("\n".join(parts), encoding="utf-8")
    print(f"Đã ghi {OUT}")


if __name__ == "__main__":
    main()
