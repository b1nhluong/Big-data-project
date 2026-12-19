# Biểu đồ thực nghiệm / Experimental charts

Mỗi biểu đồ có PDF vector và PNG 300 DPI, bản tiếng Việt (`_vi`) và tiếng Anh (`_en`). PDF có chiều rộng tự nhiên **159 mm**, cỡ chữ nhỏ nhất **9,5 pt** ở chiều rộng đó. Khi đưa vào báo cáo, đặt ở 159 mm và dùng caption bên ngoài ảnh để tự đánh số.

Each chart has a vector PDF and a 300 DPI PNG in Vietnamese (`_vi`) and English (`_en`). The PDFs are **159 mm** wide; their smallest embedded type is **9.5 pt** at that width. Place at 159 mm and use an external, automatically numbered caption.

| Tệp / File stem | Dữ liệu và phép đo / Data and method |
| --- | --- |
| `fig01_eda_real_rees46` | REES46 thật / real, mẫu 1% / 1% sample (1,100,979 rows). `purchase` đếm sự kiện, không phải đơn hàng hay tỷ lệ chuyển đổi / counts events, not orders or conversion. Source: [EDA](../eda.md). |
| `fig02_bronze_layout_real_rees46` | REES46 thật / real, one day, 6,395,377 rows. Dung lượng / stored sizes; mỗi truy vấn lấy lượt nhanh nhất trong 3 / fastest of three per query. Sorted + Zstd không nén ID sang binary / does not encode IDs as binary. Source: [Bronze layout](../../benchmarks/results/bronze_layout.json). |
| `fig03_silver_promo_fix_real_rees46` | Sự kiện REES46 thật trong hai ngày / real events from two dates, joined against a synthetic promotion dimension. Chỉ kiểm tính đúng của join / join correctness, not promotion effectiveness. Source: [Silver validation](../../benchmarks/results/silver_promo_validation_local.json). |
| `fig04_spark_optimization_sample300k` | 299,620 dòng tổng hợp / synthetic rows. Tối ưu lấy trung vị 3 lượt / optimization medians of three; mỗi định dạng đo 1 lượt / one run per storage format. Cache warm; Avro unavailable in this run. Sources: [optimization](../../benchmarks/results/optimization.json), [format benchmark](../../benchmarks/results/format_benchmark.json). |
| `fig05_ml_and_graphframes_sample` | MLlib: mẫu tổng hợp lịch sử ~300k / historical synthetic sample of ~300k events. Nhánh ALS chỉ giữ item người dùng chưa thấy trong train / novel ALS filters previously seen items per user. GraphFrames 0.12.2: lượt smoke local riêng trên mẫu tổng hợp 15k / separate local synthetic 15k-event smoke, actual GraphFrames engine with no native fallback. Sources: [propensity](../../benchmarks/results/ml_propensity.json), [ALS](../../benchmarks/results/ml_als.json), [GraphFrames](../../benchmarks/results/ml_product_graph_graphframes_local.json). |
| `fig06_chaos_recovery_k3s` | Cụm k3s 3 máy / three-machine k3s, 5,000 events, 19 Dec 2026, one passing run per test. Sources: [chaos logs](../evidence/cluster-3nodes/chaos/) and `prometheus_chaos_window.json`. |

Chỉ `fig06` là số đo trên cụm k3s. / Only `fig06` is a k3s measurement.

## Tái tạo / Reproduce

Từ thư mục gốc repo; môi trường vẽ tách khỏi runtime dự án. Bộ sinh chỉ đọc bằng chứng đã lưu và ghi vào thư mục đích, không chạy lại Spark hay benchmark. / From the repo root, use a separate plotting environment. The generator reads existing evidence and writes only the destination; it does not rerun Spark or benchmarks.

```bash
python3.11 -m venv /tmp/shoppulse-figures-env
/tmp/shoppulse-figures-env/bin/python -m pip install -r docs/figures/requirements-viz.txt
/tmp/shoppulse-figures-env/bin/python docs/figures/generate_charts.py --lang both --out /tmp/shoppulse-figures-render
```

Dùng `--lang vi` hoặc `--lang en` để vẽ một ngôn ngữ. Bỏ `--out` chỉ khi muốn cập nhật bộ hình trong repo. / Use `--lang vi` or `--lang en` for one language. Omit `--out` only when intentionally refreshing the in-repo figures.
