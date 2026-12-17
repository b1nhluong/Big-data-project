### Lesson 9: Data Quality & Testing — Kiểm định Dữ liệu và Kiểm thử Đơn vị, Tích hợp, Hiệu năng

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV5

#### Problem Description
- **Context and background:** Trong kiến trúc Lambda, hai nhánh xử lý độc lập (Speed layer bằng Structured Streaming và Batch layer bằng Spark Batch) cùng tính KPI doanh thu và hành vi khách hàng từ dữ liệu thực có nhiều nhiễu (giá 0, thiếu nhãn, trùng lặp, sự kiện đến trễ).
- **Challenges encountered:**
  1. *Lệch logic giữa hai lớp Lambda:* Lần đối soát đầu tiên cho thấy Speed layer lệch Batch layer **1 đơn mua** và **63,51 đơn vị doanh thu**, dù unit test riêng lẻ của từng lớp đều vượt qua.
  2. *Khó kiểm thử logic streaming có trạng thái & exactly-once:* Chạy Kafka thật trong mọi lần test quá chậm và thiếu ổn định trên CI.
  3. *Ô nhiễm dữ liệu benchmark khi chạy test:* `save_report()` ban đầu ghi cứng vào `benchmarks/results/`, khiến mỗi lần chạy `pytest` vô tình ghi đè báo cáo 300.000 dòng bằng fixture test 6.018 dòng!
  4. *Đảm bảo hiệu năng khi chịu tải (Performance Testing):* Cần đo p95 latency, thông lượng API và phát hiện sớm hồi quy tốc độ truy vấn Spark khi sửa code.
- **System impact:** Lệch luật DQ gây mất niềm tin vào số liệu báo cáo giữa dashboard realtime và báo cáo tài chính cuối ngày; ghi đè nhầm file benchmark làm sai lệch số liệu báo cáo.

#### Approaches Tried
- **Approach 1 — Viết riêng điều kiện lọc dữ liệu ở từng job (`silver.py`, `kpi_minute.py`, `trending.py`, `sessions.py`):** Nhanh lúc mới viết nhưng dẫn ngay tới lỗi bỏ sót luật `zero_price_purchase` ở Speed layer khi nghiệp vụ cập nhật.
- **Approach 2 — Chỉ kiểm thử bằng mắt qua notebook / chạy tay trên dữ liệu mẫu:** Không tái lập được, không chặn được lỗi hồi quy (regression) khi nhiều thành viên cùng commit.
- **Approach 3 (Được chọn) — Kim tự tháp kiểm thử 5 tầng + Luật DQ dùng chung duy nhất (`shoppulse/quality.py`) + Đối soát Lambda tự động + Performance/Chaos Harness:** Tăng công sức viết fixture ban đầu nhưng đảm bảo tự tin khi refactor và phát hiện lỗi xuyên lớp tự động trên CI.

#### Final Solution
- **Kiểm định Chất lượng Dữ liệu (Data Validation):**
  - Hợp nhất toàn bộ luật DQ vào **một nguồn chân lý duy nhất** `shoppulse/quality.py` (`dq_reason()` cho Batch để cách ly vào `silver/events_quarantine`, và `is_valid()` cho toàn bộ 4 job Speed layer).
  - Mỗi lần chạy `batch/silver.py` tự sinh báo cáo `silver_dq.json` (tỉ lệ hợp lệ, trùng lặp, null brand, unknown category, tỉ lệ khớp khuyến mãi).
  - Job đối soát hằng đêm `batch/reconciliation.py` loại bỏ cửa sổ phút cuối chưa đóng và so sánh Speed vs Batch theo từng ngày/danh mục.
- **Kiểm thử Đơn vị & Tích hợp (Unit & Integration Testing — `pytest` trên CI GitHub Actions với Java 17):**
  - *Unit tests (40 test):* Schema & đồng nhất `event_id` Python↔Spark, pandas UDF↔Python, bộ bơm lỗi chaos, luật DQ, các bảng Gold (ROLLUP, PIVOT/UNPIVOT, RFM quantile vs ntile, coview pairs), máy trạng thái `sessions` dùng `GroupState` giả lập (`test_sessions_state.py`), MapReduce, cấu hình, FastAPI + **vòng đời & single-probe Circuit Breaker + suy giảm duyên dáng + audit log JSON không rò PII** (`test_api.py`).
  - *Integration tests (2 test):* Toàn bộ pipeline `CSV → Bronze → Silver → Gold` (`test_batch_pipeline.py`) và kiểm thử **Exactly-Once 3 lần chạy** phủ đủ cả 3 output mode `append` (`bronze_sink`), `update` (`kpi_minute`), `complete` (`category_summary`) với 5% sự kiện trùng (`test_streaming_exactly_once.py`).
  - *Cô lập môi trường test:* Sửa `shoppulse/io.py` đọc `SHOPPULSE_REPORT_DIR` và cấu hình trong `tests/conftest.py` ghi báo cáo test ra thư mục tạm, không bao giờ làm bẩn `benchmarks/results/`.
- **Kiểm thử Hiệu năng & Hỗn loạn (Performance & Chaos Testing):**
  - *API Load Testing (`benchmarks/locustfile.py`):* Kịch bản Locust mô phỏng tỷ lệ lưu lượng thật (50% `/recommendations`, 25% `/trending`, 15% `/also-viewed`, 10% `/profile`) để đo RPS, p50/p95 latency (mục tiêu SLO p95 < 250 ms) và kích hoạt HPA.
  - *Spark Performance Regression:* `batch/optimization.py`, `batch/format_benchmark.py`, `batch/bronze_layout_benchmark.py`, `batch/rdd_vs_dataframe.py`, `mapreduce/compare.py` đo lặp 3 lần lấy median, tổng hợp tự động ra `docs/results.md`.
  - *Chaos Testing (`tests/chaos/*.sh`):* 4 kịch bản tự động trên cụm K8s (tắt broker Kafka, kill driver streaming, tắt DataNode, chia cắt 2/3 node Cassandra).
- **Metrics & Results:**

| Tầng kiểm thử | Công cụ / File | Kết quả đo thực tế |
|---|---|---|
| Lint mã nguồn | `ruff check --select F,E9` | **0 lỗi** |
| Unit + Integration tests | `pytest` (Spark local, Java 17) | **42 / 42 PASS** |
| Chất lượng dữ liệu Silver (300k mẫu) | `batch/silver.py` → `silver_dq.json` | 300.900 vào → 299.620 ra (cách ly 18 `zero_price_purchase`, khử 1.262 trùng; 6,56% khớp khuyến mãi) |
| Đối soát Lambda Speed vs Batch | `batch/reconciliation.py` | **100,0%** lượt xem (52.600) & đơn mua (2.228); sai số doanh thu **0,0%** |
| MapReduce vs Spark | `mapreduce/compare.py` | 98.700 cặp, **0 cặp lệch** |
| Performance / Chaos trên cụm | `locustfile.py`, `tests/chaos/*.sh` | Sẵn sàng chạy trên cụm k3s (mục tiêu API p95 < 250 ms) |

#### Key Takeaways
- **Đối soát giữa Speed và Batch** là bài kiểm thử giá trị nhất của kiến trúc Lambda: nó phát hiện được sai lệch nghiệp vụ mà unit test của từng thành phần riêng lẻ không nhìn thấy.
- Luật kiểm định dữ liệu phải đặt tại **một module dùng chung duy nhất**; không bao giờ sao chép logic lọc giữa batch và streaming.
- Môi trường test phải được cô lập hoàn toàn về file system và thư mục báo cáo (`tmp_path_factory`) để tránh làm sai lệch kết quả thực nghiệm thật.
