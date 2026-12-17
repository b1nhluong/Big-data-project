### Lesson 2: Data Processing with Spark — Tối ưu Job, Quản lý Bộ nhớ, Tinh chỉnh Partition và CBO

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV2

#### Problem Description
- **Context and background:** Tầng Batch (`batch/silver.py`, `batch/gold_*.py`) xử lý hàng chục đến hàng trăm triệu sự kiện để tái dựng phiên, chấm điểm RFM, tính chỉ số tập trung thương hiệu (Gini UDAF), sinh cặp sản phẩm xem cùng phiên và nối nhiều bảng chiều/sự kiện.
- **Challenges encountered:**
  1. *Cửa sổ toàn cục (Job Optimization):* Phiên bản RFM đầu tiên dùng `ntile(5).over(Window.orderBy(...))` không có `partitionBy`, khiến Spark cảnh báo *"No Partition Defined for Window operation! Moving all data to a single partition"*.
  2. *Bùng nổ self-join & giới hạn pandas UDAF:* Sinh cặp sản phẩm bằng self-join gây bùng nổ $O(n^2)$; Spark cũng ném lỗi `INVALID_PANDAS_UDF_PLACEMENT` khi trộn pandas UDAF với hàm tổng hợp tích hợp trong cùng một `agg()`.
  3. *Quản lý bộ nhớ (Memory Management):* Chạy pandas UDF qua Apache Arrow kết hợp caching nhiều bảng trung gian dễ gây tràn bộ nhớ off-heap/executor nếu không giải phóng (`unpersist`) và tuần tự hoá hiệu quả.
  4. *Partition tuning & Multi-join / Cost-Based Optimization (CBO):* Mặc định 200 shuffle partition tạo nhiều tác vụ rỗng trên dữ liệu nhỏ nhưng thiếu độ song song trên dữ liệu lớn; truy vấn nối 3 bảng (`events × user_features × dim_product`) phát sinh tới 5 bước `Exchange` nếu không có thống kê bảng/cột cho CBO.
- **System impact:** Dồn toàn bộ dữ liệu khách hàng về 1 executor gây tắc cổ chai và OOM trên tập dữ liệu REES46 thật; dư thừa shuffle làm tăng mạnh thời gian chạy job ban đêm.

#### Approaches Tried
- **Approach 1 — `ntile` / `percent_rank` toàn cục & self-join truyền thống:** Chính xác tuyệt đối theo thứ hạng nhưng bắt buộc gom về 1 partition, không thể mở rộng ngang; self-join sinh cặp sản phẩm tạo shuffle cực lớn.
- **Approach 2 — Bật cấu hình mặc định Spark (tắt CBO, 200 shuffle partitions, tắt AQE):** Không cần thống kê bảng nhưng truy vấn 3-way join chọn 2 `SortMergeJoin` nối tiếp (5 `Exchange`), lãng phí CPU/mạng.
- **Approach 3 (Được chọn) — `approxQuantile` song song + Higher-Order Functions + Kryo/Arrow tuning + AQE + Catalyst CBO:**
  - *Trade-off:* `approxQuantile` (Greenwald–Khanna, sai số tương đối 1%) có ranh giới phân vị xấp xỉ nhưng song song hoàn toàn trong 1 lượt quét; `ANALYZE TABLE ... COMPUTE STATISTICS` tốn thêm chi phí thu thập thống kê một lần sau khi ghi bảng nhưng giúp Catalyst tự chọn thứ tự và chiến lược join tối ưu cho mọi truy vấn về sau.

#### Final Solution
- **Tối ưu Job (`batch/gold_customers.py`, `batch/gold_products.py`):**
  - Chuyển RFM sang `_score_by_quantiles()` (song song hoàn toàn), giữ `--rfm-method ntile` để đối chiếu; kiểm chứng bằng `test_rfm_scores_in_range`.
  - Tái dựng phiên dùng `Window.partitionBy("user_key").orderBy("event_ts", "event_id")` (song song theo từng user).
  - Sinh cặp sản phẩm (`coview_pairs`) dùng `collect_set` + `array_sort` + `flatten(transform(sequence(...), slice(...)))` trên mảng trong phạm vi phiên, loại bỏ hoàn toàn self-join.
  - Tách `brand_concentration` thành 2 `groupBy` riêng (hàm tích hợp và `gini_udaf`/`median_udaf`) rồi join theo `brand`.
- **Quản lý bộ nhớ (`shoppulse/spark.py`):** Bật `KryoSerializer`, Arrow cho pandas UDF, đặt `spark.driver.memory` phù hợp profile, và gọi `.unpersist()` ngay sau khi kết thúc dùng DataFrame đã cache (`gold_kpis.py`, `gold_customers.py`, `gold_products.py`).
- **Tinh chỉnh Partition:** Profile `local` đặt `shuffle_partitions=8`, `k8s` đặt `64` (hướng tới ~128 MB/partition sau shuffle), luôn bật AQE `coalescePartitions` và `repartition("event_date")` trước khi ghi bảng phân vùng.
- **Cost-Based Optimization (`batch/optimization.py::exp_multi_join`):** Đăng ký bảng, chạy `ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS ...`, bật `spark.sql.cbo.enabled=true` và `spark.sql.cbo.joinReorder.enabled=true`.
- **Metrics & Results (local, 299.620 dòng, median 3 lần):**

| Thí nghiệm | Biến thể | Thời gian (s) | Kế hoạch thực thi (`docs/plans/*.txt`) |
|---|---|---|---|
| Multi-join 3 bảng | `naive_smj` (tắt broadcast, AQE, CBO) | 0,116 | `SortMergeJoin`, **5 Exchange** |
| Multi-join 3 bảng | `pruned_broadcast` (tối ưu thủ công) | 0,096 | `BroadcastHashJoin`, **3 Exchange** |
| Multi-join 3 bảng | `cbo_reorder` (`ANALYZE TABLE` + CBO + AQE) | 0,100 | `BroadcastHashJoin`, **3 Exchange** (tự động) |
| AQE Partition Tuning | 200 partition — AQE tắt vs AQE bật | 1,048 → 0,266 | Nhanh hơn **3,94×** nhờ gộp partition nhỏ |
| API cấp cao | RDD vs DataFrame (cùng truy vấn) | 4,190 → 1,403 | Nhanh hơn **2,99×** nhờ Catalyst + Tungsten |
| RFM (quantile) | `_score_by_quantiles` (5.000 khách mẫu) | 3,45 | Song song hoàn toàn, không gom về 1 partition |

#### Key Takeaways
- Không bao giờ bỏ qua cảnh báo `No Partition Defined for Window operation` của Spark — mọi window trên bảng lớn phải có `partitionBy`, hoặc thay thế bằng thuật toán xấp xỉ phân tán (`approxQuantile`).
- Kết hợp **AQE** (tối ưu động lúc chạy) với **CBO** (`ANALYZE TABLE` — tối ưu tĩnh dựa trên phân phối dữ liệu) giúp giảm số bước `Exchange` mà không cần hard-code quá nhiều hint trong mã nguồn.
- Luôn ưu tiên hàm tích hợp và Higher-Order Functions (Catalyst/Tungsten) trước khi viết UDF, và luôn `unpersist()` DataFrame trung gian để giữ áp lực GC thấp.
