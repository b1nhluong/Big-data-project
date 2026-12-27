### Lesson 3: Stream Processing — Exactly-Once, Windowing, Quản lý State và Khôi phục Sự cố

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV3

#### Problem Description
- **Context and background:** Speed layer của ShopPulse vận hành 5 job Spark Structured Streaming đồng thời trên cùng luồng Kafka `shoppulse.events`: `bronze_sink` (lưu thô), `kpi_minute` (KPI mỗi phút), `trending` (sản phẩm hot), `sessions` (sessionization + phát hiện bỏ giỏ/bot + chấm điểm ML), và `category_summary` (bảng tổng hợp lũy kế theo danh mục).
- **Challenges encountered:**
  1. *Dữ liệu trễ & sai thứ tự:* 2% sự kiện đến trễ tối đa 15 phút; cần cân bằng giữa giữ state nhỏ (độ trễ chốt kết quả thấp) và không đánh rơi quá nhiều sự kiện hợp lệ.
  2. *Lựa chọn Output Mode:* Mỗi bài toán có kích thước bảng kết quả và ngữ nghĩa phát dữ liệu khác nhau (`append`, `update`, `complete`).
  3. *Quản lý state dài hạn:* Theo dõi hàng chục nghìn phiên đang mở với danh sách sản phẩm đã xem và timeout 30 phút không hoạt động có thể làm cạn heap JVM.
  4. *Đảm bảo Exactly-Once và khôi phục (Recovery):* Khi driver hoặc executor bị kill giữa chừng, hệ thống không được mất sự kiện và không được đếm trùng.
- **System impact:** State không giới hạn dẫn đến OOM; watermark quá ngắn gây lệch số liệu speed layer; thiếu sink idempotent khiến lần chạy lại sau khi crash nhân đôi doanh thu.

#### Approaches Tried
- **Approach 1 — Không dùng watermark / dùng DStream `updateStateByKey`:** Không mất sự kiện trễ nhưng state phình vô hạn → OOM; DStream làm việc theo processing-time và khó đảm bảo exactly-once end-to-end.
- **Approach 2 — Watermark quá ngắn (2 phút) hoặc dùng `complete` mode cho mọi job:** State rất nhỏ nhưng loại bỏ nhiều sự kiện trễ; `complete` mode trên cửa sổ phút sẽ phải phát lại toàn bộ lịch sử mỗi trigger, không mở rộng được.
- **Approach 3 (Được chọn) — Structured Streaming kết hợp đủ 3 Output Mode + Watermark 10 phút + `applyInPandasWithState` (RocksDB) + Sink Idempotent:**
  - *Trade-off:* Sự kiện trễ > 10 phút bị loại khỏi speed layer, nhưng đã có tầng Batch đọc từ Bronze để bù chính xác (triết lý cốt lõi của kiến trúc Lambda). `applyInPandasWithState` chậm hơn hàm SQL tích hợp một chút nhưng cho phép hiện thực máy trạng thái tùy biến (bot + bỏ giỏ + chấm điểm ML).

#### Final Solution
- **Đa dạng Output Mode & Windowing:**
  - `append`: `streaming/bronze_sink.py` ghi Parquet có commit log `_spark_metadata`; `streaming/trending.py` (sliding 10′/1′) chỉ phát cửa sổ đã đóng.
  - `update`: `streaming/kpi_minute.py` (tumbling 1 phút, watermark 10′, `dropDuplicatesWithinWatermark`), `streaming/sessions.py` (stateful).
  - `complete`: `streaming/category_summary.py` phát toàn bộ bảng tổng hợp lũy kế (~14–15 danh mục cấp 1 — kích thước bảng bị chặn nhỏ) sau mỗi trigger.
- **Quản lý State & Timeout (`streaming/sessions.py`):**
  - Lưu state gọn gồm bộ đếm, danh sách sản phẩm chặn tối đa `MAX_TRACKED_PRODUCTS = 300`, và cờ `bot_flag`.
  - Dùng `GroupStateTimeout.EventTimeTimeout` đặt timeout = `max(last_ts + 30 phút, watermark + 1)` để đóng phiên và phát `alert_cart_abandoned`. Trên cụm K8s bật `RocksDBStateStoreProvider` nhằm đẩy state ra ngoài heap JVM.
  - Máy trạng thái tách thành hàm thuần Python (`make_state_func`) để kiểm thử đơn vị độc lập (`tests/unit/test_sessions_state.py`).
- **Exactly-Once & Recovery (`streaming/sinks.py`):**
  - Ba trụ cột: (1) nguồn phát lại được theo offset Kafka, (2) checkpoint offset + state trên HDFS (`checkpointLocation`), (3) sink idempotent (Cassandra upsert theo khoá chính, Redis `RENAME` nguyên tử, Parquet ghi đè theo `batch_id=N`, bronze file sink dùng `_spark_metadata`).
  - Khi driver crash, Spark Operator (`restartPolicy: Always`) khởi động driver mới đọc đúng dải offset `[a, b)` chưa commit từ checkpoint HDFS và ghi lại an toàn. Nếu nâng cấp thay đổi schema state không tương thích, quy trình trong `docs/runbook.md` xoá checkpoint của riêng job đó và chạy lại từ Kafka offset `earliest` (sink idempotent tránh đếm trùng).
- **Metrics & Results:**

| Chỉ số | Local (đo thực tế) | Cụm K8s (đo khi triển khai thật) |
|---|---|---|
| Kiểm thử tích hợp Exactly-Once (`append` + `update` + `complete`, bơm 5% trùng, chạy 3 lần) | **PASS 100%** (0 mất, 0 trùng) | Kill driver giữa micro-batch: khớp **305/305** khóa phút (fixture 5.000 sự kiện, sink Parquet) |
| Đối soát `kpi_minute` vs Batch (bơm 1% trùng, 2% trễ ≤ 15′) | Khớp **100%** lượt xem & đơn mua, sai số doanh thu **0,0%** | Khớp **305/305** khóa phút, doanh thu lệch 0 (fixture 5.000 sự kiện, không bơm trùng/trễ) |
| Sự kiện trễ > 600 s trong kịch bản local / Cảnh báo bỏ giỏ & bot | 386 / 60.608; 1.226 bỏ giỏ, 21 bot | _(đo với trigger 10–30 s)_ |
| Thông lượng `sessions` local | ~1.100 dòng/giây | _(đo với RocksDB + 2 executor)_ |

#### Key Takeaways
- Chọn kích thước watermark dựa trên **phân phối độ trễ thực đo**, và chấp nhận giao phần đuôi rất trễ cho Batch layer trong kiến trúc Lambda.
- Chọn đúng Output Mode theo đặc tính dữ liệu: `append` cho dữ liệu thô, `update` cho tổng hợp có cửa sổ/state lớn, và chỉ dùng `complete` cho bảng tổng hợp có số nhóm nhỏ bị chặn.
- Luôn giới hạn kích thước phần tử trong state (ví dụ tối đa 300 sản phẩm/phiên) và tách logic state để unit-test được mà không cần khởi động Kafka.
