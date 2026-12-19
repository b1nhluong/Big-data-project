"""Build six Vietnamese/English ShopPulse charts from frozen local evidence.

Source PDFs have a fixed 159 mm width. This reads the evidence; it does not
rerun Spark or alter measurements. Use --out to place outputs elsewhere.
"""
from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass
from pathlib import Path

import matplotlib
from matplotlib import pyplot as plt
from matplotlib.patches import Patch
from matplotlib.text import Text

matplotlib.use("Agg")

WIDTH = 159 / 25.4
MIN_PT = 9.5
INK = "#162539"
MUTED = "#3C5165"
RULE = "#D6DFE7"
NAVY = "#1B4965"
BLUE = "#347AA0"
TEAL = "#16796E"
ORANGE = "#BD552F"
GREY = "#66788B"
SAND = "#B97824"
LIGHT = "#F2F6FA"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": MIN_PT,
    "axes.labelsize": MIN_PT,
    "axes.titlesize": 10.5,
    "xtick.labelsize": MIN_PT,
    "ytick.labelsize": MIN_PT,
    "legend.fontsize": MIN_PT,
    "axes.labelcolor": INK,
    "xtick.color": INK,
    "ytick.color": INK,
    "text.color": INK,
    "axes.axisbelow": True,
    "pdf.fonttype": 42,
    "figure.facecolor": "white",
    "savefig.dpi": 300,
})


@dataclass(frozen=True)
class Context:
    repo: Path
    vi: bool

    def t(self, vi: str, en: str) -> str:
        return vi if self.vi else en

    def n(self, number: float, digits: int = 0) -> str:
        val = f"{number:,.{digits}f}"
        return val.translate(str.maketrans(".,", ",.")) if self.vi else val

    def read(self, filename: str) -> dict:
        return json.loads((self.repo / "benchmarks" / "results" / (filename + ".json")).read_text(encoding="utf-8"))


def canvas(height: float, title: str, evidence: str, footer: str):
    del title  # Figure captions live in the report Markdown/LaTeX, not inside the plot.
    effective = height - 0.34
    fig = plt.figure(figsize=(WIDTH, effective))
    fig.text(
        0.042,
        1 - 0.14 / effective,
        evidence,
        fontsize=MIN_PT,
        fontweight="bold",
        color=TEAL,
        va="top",
        bbox={"boxstyle": "round,pad=0.26", "facecolor": "#EEF6F5", "edgecolor": "#C6DFDC", "linewidth": 0.7},
    )
    fig.text(0.042, 0.14 / effective, footer, fontsize=MIN_PT, color=MUTED, va="bottom", linespacing=1.2)
    return fig


def axes(fig, lo: float, height: float, left: float = 0.30, right: float = 0.95):
    full = fig.get_figheight()
    return fig.add_axes([left, lo / full, right - left, height / full])


def panel(fig, y: float, title: str) -> None:
    fig.text(0.042, y / fig.get_figheight(), title, fontsize=10.6, fontweight="bold", va="bottom")


def style(ax) -> None:
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_xticks([])
    ax.tick_params(axis="y", length=0, pad=5, labelsize=MIN_PT)
    ax.grid(False)
    ax.invert_yaxis()


def hbars(ax, labels, values, annotations, colors=None, padding=1.37):
    if colors is None:
        colors = [BLUE] * len(values)
    indexes = list(range(len(values)))
    ax.barh(indexes, values, height=0.57, color=colors, alpha=0.97)
    bound = max(values) if max(values) else 1
    ax.set_xlim(0, bound * padding)
    ax.set_ylim(-0.52, len(values) - 0.48)
    ax.set_yticks(indexes, labels)
    ax.axvline(0, color=RULE, linewidth=0.9)
    style(ax)
    for index, (value, annotation) in enumerate(zip(values, annotations, strict=True)):
        ax.text(value + bound * 0.025, index, annotation, va="center", fontsize=MIN_PT)


def legend(ax, entries, columns=None):
    handles = [Patch(facecolor=color, label=text) for color, text in entries]
    ax.legend(handles=handles, loc="lower left", bbox_to_anchor=(-0.005, 1.015),
              ncols=columns or len(entries), frameon=False, handlelength=0.9, columnspacing=1.2,
              borderaxespad=0, fontsize=MIN_PT)


def read_eda(ctx: Context):
    data = (ctx.repo / "docs" / "eda.md").read_text(encoding="utf-8")
    bronze = ctx.read("csv_to_parquet")["rows"]
    parts = data.split("## ")
    event_text = next(x for x in parts if x.startswith("Phân bố"))
    events = []
    for kind, raw, rate in re.findall(r"^\|\s*(\w+)\s*\|\s*([\d,]+)\s*\|\s*([\d.]+)%\s*\|$", event_text, re.MULTILINE):
        events.append((kind, int(raw.replace(",", "")), float(rate)))
    null_text = next(x for x in parts if x.startswith("Tỉ lệ thiếu"))
    null_vals = re.search(r"^\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|", null_text, re.MULTILINE)
    if not (events and null_vals):
        raise ValueError("docs/eda.md: missing event distribution or null rates")
    cats_text = next(x for x in parts if x.startswith("Top danh mục cấp 1"))
    cats = re.findall(r"^\|\s*([a-z0-9_]+)\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|$", cats_text, re.MULTILINE)
    return events, [float(x) for x in null_vals.groups()], [(x, int(a), int(b)) for x, a, b in cats[:8]], bronze


def eda(ctx: Context):
    t, n = ctx.t, ctx.n
    ev, nulls, cats, bronze = read_eda(ctx)
    sample = sum(x[1] for x in ev)
    fig = canvas(7.55, t("Hành vi và chất lượng dữ liệu REES46", "REES46 activity and data quality"),
                 t(f"REES46 THẬT · LOCAL · mẫu 1%: {n(sample)} dòng", f"REAL REES46 · LOCAL · 1% sample: {n(sample)} rows"),
                 t(f"Nguồn: docs/eda.md. Mẫu lấy từ {n(bronze)} dòng (10–11/2019).\n"
                   "Tỷ trọng purchase là theo sự kiện, không phải chuyển đổi theo người hoặc phiên.",
                   f"Source: docs/eda.md. Sample drawn from {n(bronze)} rows (Oct–Nov 2019).\n"
                   "The purchase share counts events, not conversion per user or session."))
    panel(fig, 6.52, t("(a) Tỷ trọng sự kiện · % và số dòng", "(a) Event distribution · share and row count"))
    hbars(axes(fig, 5.25, 1.13, 0.20), [x[0] for x in ev], [x[2] for x in ev],
          [f"{n(p, 2)}%  ·  {n(c)}" for _, c, p in ev], [NAVY, BLUE, TEAL], padding=1.48)
    panel(fig, 4.95, t("(b) Tỷ lệ thiếu / null theo trường", "(b) Missing values by field"))
    hbars(axes(fig, 3.45, 1.36, 0.23), ["category_code", "brand", "price", "user_session"], nulls,
          [f"{n(v, 2)}%" for v in nulls], [ORANGE, SAND, GREY, GREY], padding=1.29)
    panel(fig, 3.08, t("(c) Top nhóm cấp 1 · sự kiện (nghìn) | sự kiện mua",
                      "(c) Top level-1 groups · events (thousands) | purchase events"))
    hbars(axes(fig, 0.88, 2.05, 0.20), [x[0] for x in cats], [x[1] / 1000 for x in cats],
          [f"{n(a / 1000, 1)}k  |  {n(b)}" for _, a, b in cats],
          [GREY if x[0] == "unknown" else BLUE for x in cats], padding=1.37)
    return fig


def bronze_layout(ctx: Context):
    t, n = ctx.t, ctx.n
    data = ctx.read("bronze_layout")
    keys = ("baseline_random", "sorted", "sorted_binary_id", "sorted_zstd")
    values = [data["variants"][x] for x in keys]
    labels = t(["Ngẫu nhiên · Snappy", "Sorted · Snappy", "Binary ID · Snappy", "Sorted · Zstd"],
               ["Random · Snappy", "Sorted · Snappy", "Binary ID · Snappy", "Sorted · Zstd"])
    fig = canvas(6.12, t("Bố cục và nén Parquet của Bronze", "Bronze Parquet layout and compression"),
                 t(f"REES46 THẬT · LOCAL · {n(data['rows']):s} dòng",
                   f"REAL REES46 · LOCAL · {n(data['rows']):s} rows"),
                 t(f"Nguồn: bronze_layout.json. Ngày {', '.join(data['dates'])}, {data['files_per_variant']} phân vùng đặt trước.\n"
                   "Sorted theo user_id, user_session, event_ts. Binary ID chỉ ở biến thể Snappy.\n"
                   "Các thời gian là nhanh nhất trong số lần lặp; không ngoại suy lên cụm.",
                   f"Source: bronze_layout.json. Date {', '.join(data['dates'])}; {data['files_per_variant']} requested partitions.\n"
                   "Sorted by user_id, user_session and event_ts. Only one Snappy variant uses binary IDs.\n"
                   "Query times are the fastest repeats; do not extrapolate to a cluster."))
    panel(fig, 5.10, t("(a) Dung lượng Parquet (MB)", "(a) Parquet size (MB)"))
    ax = axes(fig, 3.28, 1.41, 0.30)
    ids = [v["column_mb"]["event_id"] for v in values]
    sessions = [v["column_mb"]["user_session"] for v in values]
    size = [v["size_mb"] for v in values]
    rem = [x - y - z for x, y, z in zip(size, ids, sessions, strict=True)]
    parts = [(ids, NAVY, "event_id"), (sessions, TEAL, "user_session"),
             (rem, SAND, t("Còn lại + metadata", "Other + metadata"))]
    left = [0.0] * 4
    for vs, color, _ in parts:
        ax.barh(range(4), vs, height=0.55, left=left, color=color)
        left = [a + b for a, b in zip(left, vs, strict=True)]
    ax.set_yticks(range(4), labels)
    ax.set_ylim(-0.5, 3.5)
    ax.set_xlim(0, size[0] * 1.39)
    style(ax)
    legend(ax, [(color, title) for _, color, title in parts])
    for row, value in enumerate(size):
        drop = "" if row == 0 else f"  (−{n(100 * (1 - value / size[0]), 1)}%)"
        ax.text(value + size[0] * 0.02, row, f"{n(value, 1)}{drop}", va="center", fontsize=MIN_PT)
    panel(fig, 2.83, t(f"(b) Truy vấn · nhanh nhất trong {data['repeat']} lượt (giây)",
                      f"(b) Query time · best of {data['repeat']} repeats (seconds)"))
    names = t(["Đếm phiên khác nhau", "Đếm sự kiện của 1 người"],
              ["Count distinct sessions", "Count events for one user"])
    lefts = [(0.30, 0.57), (0.66, 0.95)]
    for index, key in enumerate(("q_sessions_seconds", "q_user_lookup_seconds")):
        items = [v[key] for v in values]
        a = axes(fig, 0.98, 1.39, *lefts[index])
        hbars(a, labels if index == 0 else [""] * 4, items, [n(x, 3) for x in items],
              [BLUE if index == 0 else ORANGE] * 4, padding=1.44)
        a.set_title(names[index], fontsize=MIN_PT, fontweight="bold", loc="left", pad=5)
    return fig


def silver_promo(ctx: Context):
    t, n = ctx.t, ctx.n
    data = ctx.read("silver_promo_validation_local")
    days = data["days"]
    keys = list(days)
    first, second = (days[k] for k in keys)
    before = [days[k]["unmatched_with_old_code"] for k in keys]
    after = [days[k]["unmatched_with_new_code"] for k in keys]
    fig = canvas(5.95, t("Sửa lỗi gắn khuyến mãi toàn sàn", "Fixing marketplace-wide promotion matching"),
                 t(f"REES46 THẬT · LOCAL · {n(data['rows_out'])} dòng Silver · lịch khuyến mãi mô phỏng",
                   f"REAL REES46 · LOCAL · {n(data['rows_out'])} Silver rows · synthetic promotions"),
                 t("Nguồn: silver_promo_validation_local.json. Dữ liệu hai ngày là REES46 thật;\n"
                   "lịch khuyến mãi mô phỏng chỉ dùng kiểm thử logic join, không đo hiệu quả kinh doanh.",
                   "Source: silver_promo_validation_local.json. The two days are real REES46; the\n"
                   "promotion fixture tests join correctness, not business effectiveness."))
    panel(fig, 4.96, t("(a) Số bản ghi đủ điều kiện nhưng chưa gắn khuyến mãi",
                      "(a) Eligible records missing a promotion match"))
    labels = [*keys, t("Tổng (hai ngày)", "Total (both days)")]
    ax = axes(fig, 2.96, 1.55, 0.28)
    count = [*before, sum(before)]
    matched = [*after, sum(after)]
    maximum = max(count)
    ax.barh([i - 0.14 for i in range(3)], count, height=0.24, color=ORANGE)
    ax.barh([i + 0.14 for i in range(3)], matched, height=0.24, color=TEAL)
    ax.set_xlim(0, maximum * 1.22)
    ax.set_yticks(range(3), labels)
    ax.set_ylim(-0.50, 2.50)
    style(ax)
    legend(ax, [(ORANGE, t("Trước: mở rộng theo danh mục", "Before: expand categories")),
                (TEAL, t("Sau: xử lý riêng all", "After: dedicated all rule"))])
    for row, (b, a) in enumerate(zip(count, matched, strict=True)):
        ax.text(b + maximum * 0.02, row - 0.14, n(b), va="center")
        ax.text(a + maximum * 0.02, row + 0.14, n(a), va="center", color=TEAL, fontweight="bold")
    panel(fig, 2.56, t("(b) Bản ghi được khôi phục theo danh mục", "(b) Recovered matches by category"))
    ax = axes(fig, 0.86, 1.26, 0.28)
    cats = sorted(first["old_unmatched_by_category"], key=lambda c: -(first["old_unmatched_by_category"][c]
                                                                       + second["old_unmatched_by_category"][c]))
    v1 = [first["old_unmatched_by_category"][c] for c in cats]
    v2 = [second["old_unmatched_by_category"][c] for c in cats]
    totals = [a + b for a, b in zip(v1, v2, strict=True)]
    ax.barh(range(len(cats)), v1, height=0.55, color=BLUE)
    ax.barh(range(len(cats)), v2, height=0.55, left=v1, color=NAVY)
    ax.set_yticks(range(len(cats)), cats)
    ax.set_ylim(-0.50, len(cats) - 0.50)
    ax.set_xlim(0, max(totals) * 1.42)
    style(ax)
    legend(ax, [(BLUE, keys[0]), (NAVY, keys[1])])
    for row, (a, b) in enumerate(zip(v1, v2, strict=True)):
        ax.text(a + b + max(totals) * 0.02, row, f"{n(a+b)}  ({n(a)} + {n(b)})", va="center")
    return fig


def optimization(ctx: Context):
    t, n = ctx.t, ctx.n
    opt = ctx.read("optimization")
    formats = ctx.read("format_benchmark")
    if opt["rows"] != formats["rows"]:
        raise ValueError("Format and optimization evidence use different row counts")
    fig = canvas(8.45, t("Tối ưu Spark và định dạng lưu trữ", "Spark optimization and storage formats"),
                 t(f"DỮ LIỆU TỔNG HỢP · LOCAL · {n(opt['rows'])} dòng",
                   f"SYNTHETIC DATA · LOCAL · {n(opt['rows'])} rows"),
                 t(f"Nguồn: optimization.json (a–c, trung vị {opt['repeat']} lượt); format_benchmark.json\n"
                   "(d, 1 phép đo mỗi định dạng). Cache đã làm nóng; Avro không khả dụng ở lượt này.\n"
                   "Chỉ là số đo local lịch sử, không thay cho thử nghiệm cụm k3s.",
                   f"Sources: optimization.json (a–c, median of {opt['repeat']}); format_benchmark.json\n"
                   "(d, one measurement per format). Warm caches; Avro unavailable in this run.\n"
                   "Historical local measurements only, not k3s benchmarks."))
    panel(fig, 7.43, t("(a) Join theo hai nhóm truy vấn riêng (giây)",
                      "(a) Join strategies in two distinct workloads (seconds)"))
    names = t(["2 bảng · Sort-merge", "2 bảng · Broadcast", "2 bảng · Bucketed",
               "3 bảng · Naive SMJ", "3 bảng · Pruned BHJ", "3 bảng · CBO"],
              ["2-table · Sort-merge", "2-table · Broadcast", "2-table · Bucketed",
               "3-table · Naive SMJ", "3-table · Pruned BHJ", "3-table · CBO"])
    results = [opt[g][k] for g, ks in [("join", ("sort_merge", "broadcast", "bucketed")),
                                      ("multi_join", ("naive_smj", "pruned_broadcast", "cbo_reorder"))] for k in ks]
    a = axes(fig, 5.67, 1.63, 0.32)
    hbars(a, names, [r["median_s"] for r in results],
          [f"{n(r['median_s'], 3)} s  ·  {r['exchanges']} Exch." for r in results],
          [BLUE] * 3 + [TEAL] * 3, padding=1.48)
    a.axhline(2.5, color=RULE, linewidth=0.9)
    panel(fig, 5.29, t("(b) UDF và biểu thức Spark gốc (giây)", "(b) UDFs and Spark native expressions (seconds)"))
    vals = [opt["udf"][k]["median_s"] for k in ("python_udf", "pandas_udf", "native_expr")]
    hbars(axes(fig, 4.28, 0.88, 0.32), ["Python UDF", "Pandas UDF", t("Biểu thức gốc", "Native expression")],
          vals, [f"{n(v, 3)} s" for v in vals], [ORANGE, SAND, TEAL], padding=1.27)
    panel(fig, 3.94, t("(c) AQE và cache: hai nhóm truy vấn riêng (giây)",
                      "(c) AQE and caching: separate workloads (seconds)"))
    vals = [opt["aqe"][k]["median_s"] for k in ("aqe_off", "aqe_on")]
    vals += [opt["cache"][k]["median_s"] for k in ("none", "MEMORY_ONLY", "MEMORY_AND_DISK", "DISK_ONLY")]
    labs = t(["Tắt AQE", "Bật AQE", "Không cache", "Bộ nhớ", "Bộ nhớ + đĩa", "Đĩa"],
             ["AQE off", "AQE on", "No cache", "Memory only", "Memory + disk", "Disk only"])
    a = axes(fig, 2.26, 1.55, 0.32)
    hbars(a, labs, vals, [f"{n(v, 3)} s" for v in vals], [BLUE] * 2 + [TEAL] * 4, padding=1.27)
    a.axhline(1.5, color=RULE, linewidth=0.9)
    panel(fig, 1.91, t("(d) Dung lượng (MB) | truy vấn hai cột (giây)",
                      "(d) Storage size (MB) | two-column query (seconds)"))
    order = ["json", "csv", "parquet_snappy", "parquet_gzip", "orc_zlib"]
    size = [formats[k]["size_mb"] for k in order]
    hbars(axes(fig, 0.78, 1.00, 0.32), ["JSON", "CSV", "Parquet · Snappy", "Parquet · Gzip", "ORC · Zlib"],
          size, [f"{n(formats[k]['size_mb'], 2)} MB  |  {n(formats[k]['two_column_query_s'], 2)} s" for k in order],
          [GREY, ORANGE, TEAL, BLUE, NAVY], padding=1.46)
    return fig


def grouped(ax, labels, groups, values, decimals, ctx: Context, maximum: float):
    width = 0.30
    for i, ((color, _), vals) in enumerate(zip(groups, values, strict=True)):
        points = [x + (i - (len(groups) - 1) / 2) * width for x in range(len(labels))]
        ax.bar(points, vals, width=width * 0.90, color=color)
        for x, v in zip(points, vals, strict=True):
            ax.text(x, v + maximum * 0.025, ctx.n(v, decimals), fontsize=MIN_PT, ha="center", va="bottom")
    ax.set_xticks(range(len(labels)), labels)
    ax.set_xlim(-0.51, len(labels) - 0.50)
    ax.set_ylim(0, maximum)
    ax.set_yticks([])
    ax.tick_params(axis="x", length=0, pad=4, labelsize=MIN_PT)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.axhline(0, color=RULE, linewidth=0.9)
    legend(ax, groups)


def ml_graph(ctx: Context):
    t, n = ctx.t, ctx.n
    prop, als, graph = (ctx.read(x) for x in ("ml_propensity", "ml_als", "ml_product_graph_graphframes_local"))
    if graph["engine"] != "graphframes" or graph["profile"] != "local":
        raise ValueError("GraphFrames chart requires actual local GraphFrames evidence")
    fig = canvas(7.80, t("Spark MLlib và kiểm chứng GraphFrames", "Spark MLlib and GraphFrames verification"),
                 t("DỮ LIỆU TỔNG HỢP · LOCAL · các lượt đo riêng biệt",
                   "SYNTHETIC DATA · LOCAL · separate experiments"),
                 t("Nguồn: ml_propensity.json, ml_als.json và ml_product_graph_graphframes_local.json.\n"
                   "Đây là bằng chứng local; không đánh giá chất lượng trên REES46 thật hay cụm.",
                   "Sources: ml_propensity.json, ml_als.json and ml_product_graph_graphframes_local.json.\n"
                   "Local evidence only; it does not assess quality on real REES46 or a cluster."))
    panel(fig, 6.69, t("(a) Phân loại phiên mua · tập mẫu lịch sử ~300k sự kiện",
                      "(a) Purchase propensity · historical sample ~300k events"))
    m1 = ["auc_roc", "auc_pr", "precision", "recall"]
    a = axes(fig, 4.98, 1.34, 0.09)
    grouped(a, ["AUC-ROC", "AUC-PR", "Precision", "Recall"],
            [(BLUE, "LogReg"), (TEAL, t("GBT · chọn theo AUC-PR", "GBT · selected by AUC-PR"))],
            [[prop[k][m] for m in m1] for k in ("logreg", "gbt")], 3, ctx, 1.15)
    panel(fig, 4.57, t("(b) Gợi ý @10 · tập mẫu lịch sử ~300k sự kiện",
                      "(b) Recommendation @10 · historical sample ~300k events"))
    m2 = ["precisionAtK", "ndcgAtK", "meanAveragePrecisionAtK", "recallAtK"]
    kinds = ["popularity_baseline", "als", "als_new_items_only"]
    a = axes(fig, 2.77, 1.41, 0.09)
    grouped(a, ["Precision@10", "NDCG@10", "MAP@10", "Recall@10"],
            [(GREY, t("Phổ biến", "Popularity")), (BLUE, t("ALS chuẩn", "ALS")),
             (TEAL, t("ALS loại SP đã thấy", "ALS filters seen items"))],
            [[als[k][m] for m in m2] for k in kinds], 3, ctx, 0.192)
    base = als[kinds[0]]["ndcgAtK"]
    lift = 100 * (als[kinds[2]]["ndcgAtK"] / base - 1)
    fig.text(0.043, 2.45 / fig.get_figheight(), t(f"SP chưa thấy theo từng người dùng trong train: +{n(lift, 1)}% NDCG@10 so với phổ biến.",
                                    f"Items unseen by that user in training: +{n(lift, 1)}% NDCG@10 vs popularity."))
    panel(fig, 2.11, t("(c) GraphFrames thực thi thật · lượt smoke riêng", "(c) Actual GraphFrames engine · separate smoke"))
    raw = graph["fixture"]["requested_events"]
    detail = t(
        f"GraphFrames {graph['runtime']['graphframes_python']} · {n(raw)} sự kiện tổng hợp, không dùng fallback native.\n"
        f"{n(graph['vertices'])} đỉnh, {n(graph['edges'])} cạnh vô hướng; {graph['communities']} cộng đồng, "
        f"{graph['connected_components']} thành phần liên thông.\n"
        f"PageRank: {n(graph['pagerank_s'], 3)} s. Gộp cộng đồng và thành phần: {n(graph['communities_s'], 3)} s.",
        f"GraphFrames {graph['runtime']['graphframes_python']} · {n(raw)} synthetic events; no native fallback.\n"
        f"{n(graph['vertices'])} vertices, {n(graph['edges'])} undirected edges; {graph['communities']} communities, "
        f"{graph['connected_components']} connected component.\n"
        f"PageRank: {n(graph['pagerank_s'], 3)} s. Communities and components: {n(graph['communities_s'], 3)} s combined.")
    fig.text(0.062, 1.90 / fig.get_figheight(), detail, va="top", fontsize=MIN_PT, linespacing=1.33,
             bbox={"boxstyle": "round,pad=0.47", "facecolor": LIGHT, "edgecolor": RULE})
    return fig


CLUSTER = Path("docs/evidence/cluster-3nodes/chaos")
DONE = "#1F78B4"  # checked against ORANGE for colour-vision deficiency


def _clock(text: str) -> float:
    hours, minutes, seconds = text.split(":")
    return int(hours) * 3600 + int(minutes) * 60 + float(seconds)


def read_chaos(ctx: Context):
    """Recovery timings from the k3s chaos logs; nothing is typed in by hand."""
    root = ctx.repo / CLUSTER
    kafka = (root / "chaos_kafka_broker.log").read_text(encoding="utf-8")
    polls = [tuple(map(int, row)) for row in re.findall(r"^\+(\d+) s \|.*?ISR = (\d+)/(\d+)", kafka, re.MULTILINE)]
    before = re.search(r"TRƯỚC SỰ CỐ.*?\n((?:\s+Topic:.*\n)+)", kafka).group(1)
    polls.insert(0, (0, len(re.findall(r"Leader: 1\b", before)), 0))
    restored = int(re.search(r"PHỤC HỒI.*sau (\d+) s", kafka).group(1))

    spark = (root / "chaos_spark_driver.log").read_text(encoding="utf-8")
    kill = _clock(re.search(r"kill driver lúc \S+T([\d:]+)Z", spark).group(1))
    driver = int(re.search(r"driver mới \(uid.*?chạy sau (\d+) s", spark).group(1))
    batches = []
    for name in ("chaos_driver_1.log", "chaos_driver_2.log"):
        text = (root / name).read_text(encoding="utf-8", errors="replace")
        ends = re.findall(r"^\S+ ([\d:]+) WARN ProcessingTimeExecutor.*spent (\d+) milliseconds", text, re.MULTILINE)
        rows = re.findall(r"\[kpi_minute\] batch=(\d+) rows=(\d+)", text)
        for (end, millis), (batch, count) in zip(ends, rows, strict=True):
            stop = _clock(end) - kill
            batches.append((int(batch), int(count), stop - int(millis) / 1000, stop))
    metrics = json.loads((root / "prometheus_chaos_window.json").read_text(encoding="utf-8"))
    times = [_clock(x) - kill for x in metrics["time_utc"]]
    return polls, restored, driver, batches, times, metrics["cpu_cores_by_component"]


def chaos_recovery(ctx: Context):
    polls, restored, driver, batches, times, cpu = read_chaos(ctx)
    fig = canvas(7.05, "", ctx.t("ĐO TRÊN CỤM K3S 3 MÁY · 5.000 SỰ KIỆN · 19/12/2026", "MEASURED ON 3-MACHINE K3S · 5,000 EVENTS · 19 DEC 2026"),
                 ctx.t("Mỗi bài một lần chạy đạt. (a) script kiểm tra mỗi 7–9 s; (c) trung bình trượt 2 phút.",
                       "One passing run per test. (a) polled every 7–9 s; (c) 2-minute moving average."))

    def lines(ax, xlabel):
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(RULE)
        ax.grid(axis="y", color=RULE, linewidth=0.6)
        ax.tick_params(length=0, labelsize=MIN_PT)
        ax.set_xlabel(xlabel)

    panel(fig, 5.97, ctx.t("(a) Giết broker Kafka 1: số partition (trên tổng 6)", "(a) Kafka broker 1 killed: partitions (out of 6)"))
    ax = axes(fig, 4.45, 1.12, left=0.14)
    xs = [x for x, _, _ in polls]
    for index, color, label in ((2, ORANGE, ctx.t("chỉ còn 2 bản sao đồng bộ", "down to 2 in-sync replicas")),
                                (1, DONE, ctx.t("có leader ở broker 1", "led by broker 1"))):
        ax.plot(xs, [row[index] for row in polls], color=color, linewidth=1.8, marker="o", markersize=4.5, label=label)
    ax.axvline(restored, color=MUTED, linewidth=0.9, linestyle=(0, (3, 2)))
    ax.text(restored + 1.5, 5.0, ctx.t(f"{restored} s: broker chạy lại, đủ 3 bản sao", f"{restored} s: broker back, 3 replicas again"), fontsize=MIN_PT)
    ax.set_ylim(-0.3, 6.6)
    ax.set_yticks([0, 2, 4, 6])
    ax.set_xlim(-2, max(xs) + 2)
    lines(ax, ctx.t("Giây kể từ khi tắt broker", "Seconds after the broker was killed"))
    ax.legend(loc="lower left", bbox_to_anchor=(-0.01, 1.0), ncols=2, frameon=False, borderaxespad=0, handlelength=1.6)

    panel(fig, 3.72, ctx.t("(b) Xóa driver Spark: micro-batch và số sự kiện", "(b) Spark driver deleted: micro-batches and their events"))
    ax = axes(fig, 2.42, 1.18, left=0.14)
    first = batches[0]
    resumed = batches[1]
    bars = [(first[2], first[3], 1, DONE, f"batch 0: {ctx.n(first[1])}"),
            (first[3], 0, 1, ORANGE, ""),
            (0, resumed[2], 0, GREY, "")]
    bars += [(b[2], b[3], 0, DONE, f"batch {b[0]}: {ctx.n(b[1])}") for b in batches[1:]]
    for start, stop, row, color, label in bars:
        ax.barh(row, stop - start - 2, left=start + 1, height=0.5, color=color)
        if label:
            ax.text((start + stop) / 2, row, label, color="white", ha="center", va="center", fontsize=MIN_PT)
    ax.axvline(0, color=INK, linewidth=1.0)
    ax.text(8, 1, ctx.t("batch 1 bị hủy dở dang", "batch 1 aborted"), va="center", fontsize=MIN_PT)
    ax.text(8, 0.34, ctx.t(f"khởi động lại {resumed[2]:.0f} s", f"restart {resumed[2]:.0f} s"), va="bottom", fontsize=MIN_PT)
    ax.set_yticks([1, 0], ["driver 1", "driver 2"])
    ax.set_ylim(-0.45, 1.5)
    ax.set_xlim(-400, 660)
    lines(ax, "")
    ax.grid(False)
    ax.set_xticks([-300, 0, 300, 600], [])

    panel(fig, 2.05, ctx.t("(c) CPU trong cùng khoảng thời gian (core)", "(c) CPU over the same period (cores)"))
    ax = axes(fig, 0.82, 0.93, left=0.14)
    for key, color, label in (("hdfs-namenode", ORANGE, "HDFS NameNode"),
                              ("spark kpi_minute (driver + executors)", DONE, "Spark (driver + executor)")):
        ax.plot(times, cpu[key], color=color, linewidth=1.8, label=label)
    ax.axvline(0, color=INK, linewidth=1.0)
    ax.set_xlim(-400, 660)
    ax.set_ylim(0, 1.5)
    ax.set_yticks([0, 0.5, 1.0, 1.5], [ctx.n(v, 1) for v in (0, 0.5, 1.0, 1.5)])
    lines(ax, ctx.t("Giây kể từ khi xóa driver", "Seconds after the driver was deleted"))
    ax.set_xticks([-300, 0, 300, 600])
    ax.legend(loc="lower right", bbox_to_anchor=(1.0, 1.0), ncols=2, frameon=False, borderaxespad=0, handlelength=1.6)
    return fig


FIGURES = {
    "fig01_eda_real_rees46": eda,
    "fig02_bronze_layout_real_rees46": bronze_layout,
    "fig03_silver_promo_fix_real_rees46": silver_promo,
    "fig04_spark_optimization_sample300k": optimization,
    "fig05_ml_and_graphframes_sample": ml_graph,
    "fig06_chaos_recovery_k3s": chaos_recovery,
}


def save_checked(fig, target: Path) -> None:
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    page = fig.bbox
    for item in fig.findobj(Text):
        if not item.get_visible() or not item.get_text().strip():
            continue
        if item.get_fontsize() < MIN_PT:
            raise ValueError(f"{target.name}: text below {MIN_PT} pt: {item.get_text()!r}")
        if not item.get_clip_on():
            b = item.get_window_extent(renderer)
            if b.x0 < page.x0 - 1 or b.y0 < page.y0 - 1 or b.x1 > page.x1 + 1 or b.y1 > page.y1 + 1:
                raise ValueError(f"{target.name}: text beyond page: {item.get_text()!r}")
    for ax in fig.axes:
        key = ax.get_legend()
        if key is not None:
            b = key.get_window_extent(renderer)
            if b.x0 < page.x0 or b.y0 < page.y0 or b.x1 > page.x1 or b.y1 > page.y1:
                raise ValueError(f"{target.name}: legend beyond page")
    fig.savefig(target.with_suffix(".pdf"), metadata={"CreationDate": None, "ModDate": None})
    fig.savefig(target.with_suffix(".png"), dpi=300)
    plt.close(fig)


def main() -> None:
    here = Path(__file__).resolve()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, default=here.parents[2], help="root containing frozen evidence")
    ap.add_argument("--out", type=Path, default=here.parent, help="output directory")
    ap.add_argument("--lang", choices=("vi", "en", "both"), default="both")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for language in (("vi", "en") if args.lang == "both" else (args.lang,)):
        ctx = Context(args.repo.resolve(), language == "vi")
        for stem, build in FIGURES.items():
            path = args.out / f"{stem}_{language}"
            save_checked(build(ctx), path)
            print(f"{path.name}: PDF + PNG")


if __name__ == "__main__":
    main()
