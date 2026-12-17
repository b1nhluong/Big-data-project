### Lesson 6: Performance Optimization — Caching, Tối ưu Truy vấn, Phân bổ Tài nguyên và Cổ chai

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV2

#### Problem Description
- **Context and background:** Các job phân tích trong tầng Batch và ML thực hiện nhiều thao tác tốn kém: join bảng sự kiện lớn với bảng đặc trưng người dùng (`user_features`) và bảng sản phẩm (`dim_product`), chạy UDF phân loại giá/danh mục, tái sử dụng cùng DataFrame cho nhiều bảng Gold, và xử lý dữ liệu bị lệch khoá (*data skew*) tại các sản phẩm siêu hot.
- **Challenges encountered:**
  1. *Cổ chai mạng (Shuffle Bottleneck):* `SortMergeJoin` giữa hai bảng lớn phải shuffle và sort cả hai phía (3 `Exchange`), trong khi join 3 bảng tạo tới 5 `Exchange`.
  2. *Chi phí tuần tự hoá UDF:* Python UDF từng dòng phải gửi từng hàng qua tiến trình Python (pickle), chậm hơn biểu thức native rất nhiều.
  3. *Lệch dữ liệu (Data Skew):* Một vài sản phẩm flash sale chiếm lượng sự kiện gấp hàng chục lần trung bình, gây ra hiện tượng "straggler task" (99% task xong nhưng 1 task chạy rất lâu).
  4. *Tính toán lặp & phân bổ tài nguyên:* Đọc lại từ đĩa nhiều lần cho 5 bảng KPI từ cùng `silver/events`; cấp cố định quá nhiều executor gây lãng phí tài nguyên trên cụm 24–32 GB RAM.
- **System impact:** Thời gian chạy batch kéo dài gấp 3–5×, tăng nguy cơ trễ SLA của DAG hằng đêm và chiếm dụng RAM/CPU ảnh hưởng tới các job streaming chạy cùng cụm.

#### Approaches Tried
- **Approach 1 — Python UDF + SortMergeJoin mặc định + không cache + tắt AQE:** Dễ viết nhưng hiệu năng kém nhất (Python UDF 1,331 s; SortMergeJoin 1,120 s với 3 Exchange; AQE tắt 1,048 s).
- **Approach 2 — Broadcast mọi bảng / Cache mọi DataFrame:** Nhanh trên dữ liệu nhỏ nhưng gây OOM driver khi bảng chiều vượt quá `autoBroadcastJoinThreshold` hoặc khi cache bảng chỉ dùng 1 lần.
- **Approach 3 — Manual Salting cho skew join:** Chia nhỏ khoá hot thành $N=8$ muối (`exp_skew`), giúp phân tán task khi dữ liệu cực lớn, nhưng trên dữ liệu vừa phải phải nhân bản bảng phải lên 8 lần nên phát sinh thêm shuffle (1,116 s).
- **Approach 4 (Được chọn) — Chiến lược tối ưu theo đặc tính dữ liệu (Native expr → Pandas UDF; Broadcast bảng nhỏ + Bucketing 2 phía cho join lớn lặp lại; AQE + CBO; Cache chọn lọc `MEMORY_AND_DISK`; Dynamic Allocation):** Tối ưu đồng thời CPU, RAM và băng thông mạng.

#### Final Solution
- **Tối ưu Truy vấn & Join (`batch/optimization.py`, `docs/plans/*.txt`):**
  - Bảng chiều nhỏ (`dim_promotion`, `dim_product`) dùng `F.broadcast()`.
  - Hai bảng lớn join lặp lại theo `user_key` dùng **Bucketing cùng số bucket + `sortBy("user_key")`** để loại bỏ 2/3 bước shuffle (3 → 1 `Exchange`).
  - Truy vấn 3 bảng (`exp_multi_join`) áp dụng lọc/cắt cột sớm và CBO (`ANALYZE TABLE` + `spark.sql.cbo.joinReorder.enabled=true`), giảm từ 5 → 3 `Exchange`.
  - Thay Python UDF từng dòng bằng biểu thức native Spark hoặc pandas UDF vector hoá qua Arrow.
- **Caching & Persistence:** Chỉ gọi `.persist(StorageLevel.MEMORY_AND_DISK)` / `.cache()` với DataFrame dùng từ ≥ 2 action (`silver/events` trong `gold_kpis.py`, `gold_customers.py`; `product_daily` trong `gold_products.py`; `vertices/edges` trong `product_graph.py`) và luôn `unpersist()` ngay sau đó.
- **Phân bổ tài nguyên (Resource Allocation):** Job batch trong Airflow (`airflow/dags/templates/spark_batch.yaml`) bật `spark.dynamicAllocation.enabled=true` (tự co giãn executor theo nhu cầu, nhả tài nguyên ngay khi rảnh), kết hợp `ResourceQuota` ở namespace `compute` để không chèn ép speed layer.
- **Metrics & Results (`batch/optimization.py`, 299.620 dòng, median 3 lần):**

| Nhóm thí nghiệm | Biến thể | Thời gian (s) | Ghi chú Execution Plan (`docs/plans/`) |
|---|---|---:|---|
| **Join 2 bảng** | `sort_merge` (tắt broadcast/AQE) | 1,120 | `SortMergeJoin`, **3 Exchange** |
| | `broadcast` | **0,496** | `BroadcastHashJoin`, 2 Exchange (nhanh hơn **2,26×**) |
| | `bucketed` (2 phía theo `user_key`) | 0,537 | `SortMergeJoin`, **1 Exchange** (bỏ shuffle join) |
| **Multi-join 3 bảng** | `naive_smj` | 0,116 | `SortMergeJoin`, **5 Exchange** |
| | `pruned_broadcast` / `cbo_reorder` | **0,096 / 0,100** | `BroadcastHashJoin`, **3 Exchange** |
| **UDF** | `python_udf` → `pandas_udf` → `native_expr` | 1,331 → 0,689 → **0,263** | Native nhanh hơn Python UDF **5,06×** |
| **Caching (3 query)** | `none` → `MEMORY_ONLY` → `MEMORY_AND_DISK` → `DISK_ONLY` | 0,684 → 0,383 → **0,349** → 0,343 | Giảm **~49%** thời gian thực thi |
| **Partition Pruning** | `unpartitioned` → `partitioned` (`event_date`) | 0,200 → **0,156** | `PartitionFilters: true` |
| **AQE (200 partitions)** | `aqe_off` → `aqe_on` | 1,048 → **0,266** | Nhanh hơn **3,94×** |

#### Key Takeaways
- Khi tối ưu trên dữ liệu vừa/nhỏ, hãy đánh giá bằng **số lượng `Exchange` và loại Join trong Physical Plan** (`docs/plans/*.txt`) song song với thời gian chạy, vì lợi ích bỏ shuffle sẽ nhân lên nhiều lần trên dữ liệu hàng trăm triệu dòng qua mạng thật.
- Luôn ưu tiên theo thứ tự: **Biểu thức native > Pandas UDF (Arrow) > Python UDF**, và chỉ cache khi DataFrame thực sự được tái sử dụng.
- Bật AQE mặc định để Spark tự xử lý gộp partition nhỏ và skew join mà không cần viết salting thủ công trừ trường hợp skew cực đoan.
