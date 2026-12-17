### Lesson 4: Data Storage — Định dạng Lưu trữ, Phân vùng, Nén và Phân tầng Dữ liệu Nóng/Lạnh

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV2

#### Problem Description
- **Context and background:** Data lake ShopPulse lưu trữ 285 triệu sự kiện REES46 (~14,8 GB CSV chỉ riêng 2 tháng đầu) qua 3 tầng Bronze/Silver/Gold trên HDFS (RF=3), đồng thời phục vụ truy vấn thời gian thực qua Redis và Cassandra.
- **Challenges encountered:**
  1. *Định dạng & dung lượng:* Lưu CSV/JSON trên HDFS tốn gấp 4–7 lần dung lượng và buộc Spark quét toàn bộ cột không cần thiết.
  2. *Chi phí nén và bố cục vật lý (physical layout):* Ngay cả khi đã dùng Parquet Snappy, dữ liệu chưa sắp xếp khiến cột `user_session` và `event_id` dạng chuỗi hex 40 byte chiếm gần 83% tổng dung lượng file!
  3. *Vấn đề file nhỏ (Small Files):* Streaming ghi micro-batch liên tục sinh hàng nghìn file nhỏ, làm cạn RAM lưu metadata của HDFS NameNode.
  4. *Vòng đời dữ liệu nóng/lạnh (Hot/Cold Data):* Dữ liệu 10 phút gần nhất cần độ trễ đọc < 10 ms, trong khi dữ liệu lịch sử 6 tháng trước chỉ phục vụ huấn luyện ML định kỳ.
- **System impact:** Lưu sai định dạng/bố cục làm cạn ổ cứng cụm laptop gấp 2–4 lần và tăng độ trễ đọc; file nhỏ làm chậm NameNode và tăng thời gian lập kế hoạch truy vấn Spark/Trino.

#### Approaches Tried
- **Approach 1 — CSV / JSON thuần:** Dễ đọc bằng mắt thường nhưng phình dung lượng (JSON lớn hơn CSV 1,78×) và chậm hơn 3–5× khi truy vấn lọc cột.
- **Approach 2 — Parquet Snappy mặc định (không sắp xếp, `event_id` dạng chuỗi hex):** Giảm 75% dung lượng so với CSV nhưng trên 1 ngày REES46 thật (6,4 triệu dòng) vẫn tốn 567,1 MB vì `event_id` (258 MB) và `user_session` (211,9 MB) có độ nén kém khi nằm rải rác.
- **Approach 3 — ORC Zlib:** Tỉ lệ nén rất tốt (16,2% so với CSV) nhưng hệ sinh thái Python/pandas hỗ trợ kém mượt hơn Parquet.
- **Approach 4 (Được chọn) — Phân tầng lưu trữ nóng/ấm/lạnh + Parquet (Snappy cho ấm, Sorted+Binary+Zstd cho lạnh/lớn) + Avro cho Kafka + Compaction an toàn:** Cân bằng tối ưu giữa tốc độ truy vấn, dung lượng đĩa và khả năng tương thích đa công cụ (Spark, Trino, pandas).

#### Final Solution
- **Định dạng & Nén:**
  - *Kafka:* Avro (`ingestion/avro/event.avsc`) — định dạng hướng dòng gọn nhẹ, có lược đồ cho từng bản ghi đơn lẻ.
  - *Data lake ấm (Silver/Gold):* Parquet + Snappy — giải nén nhanh, đọc chọn lọc cột (column pruning) và đẩy bộ lọc (predicate pushdown).
  - *Tối ưu bố cục Bronze (`batch/bronze_layout_benchmark.py`):* Sắp xếp theo `(user_session, event_ts)` (gom cùng phiên vào cùng row-group giúp dictionary/RLE nén cột `user_session` từ 211,9 MB → 22,7 MB!), chuyển `event_id` từ hex string sang binary 20 byte (giảm 258 MB → 144,2 MB), và nén Zstd.
- **Phân vùng & Xử lý file nhỏ:**
  - Mọi bảng sự kiện lớn đều phân vùng theo `event_date` (khớp mẫu truy vấn theo ngày → kích hoạt `PartitionFilters` trong Catalyst).
  - `bronze_sink` dùng trigger 1 phút; `silver.py` gọi `repartition("event_date")` trước khi ghi; `batch/compaction.py` định kỳ gom các partition tĩnh có > 8 file bằng cơ chế ghi thư mục tạm rồi đổi tên nguyên tử. **Tuyệt đối không** gom file trực tiếp trong thư mục sink đang chạy của Structured Streaming để tránh làm hỏng log `_spark_metadata`.
- **Chiến lược Dữ liệu Nóng / Ấm / Lạnh (Hot / Warm / Cold):**
  - *Hot (độ trễ ms):* Redis (`trending:latest`, TTL 1 giờ) và Cassandra (bảng `live_sessions` TTL 1 ngày, `trending_by_window`/`alerts_by_day` TTL 7 ngày, `kpi_minute` TTL 30 ngày dùng `TimeWindowCompactionStrategy`).
  - *Warm (độ trễ giây):* HDFS `silver/` và `gold/` định dạng Parquet Snappy, truy vấn qua Trino/Superset.
  - *Cold (lưu trữ dài hạn):* HDFS `bronze/` bất biến (Parquet + Zstd sau tối ưu bố cục) và HDFS Snapshot định kỳ.
- **Metrics & Results:**

*Thí nghiệm 1 — So sánh định dạng (local, 299.620 dòng, `batch/format_benchmark.py`):*

| Định dạng | Dung lượng (MB) | So với CSV | Ghi (s) | Quét toàn bộ (s) | Truy vấn 2 cột (s) |
|---|---:|---:|---:|---:|---:|
| CSV | 82,47 | 1,00× | 2,19 | 2,63 | 1,54 |
| JSON | 146,72 | 1,78× | 1,76 | 3,22 | 1,07 |
| **Parquet Snappy** | **20,32** | **0,25×** | 2,88 | **0,84** | 0,47 |
| Parquet Gzip | 13,99 | 0,17× | 2,27 | 0,76 | 0,32 |
| ORC Zlib | 13,39 | 0,16× | 2,64 | 0,83 | 0,33 |

*Thí nghiệm 2 — Tối ưu bố cục Parquet trên **dữ liệu REES46 thật** (ngày `2019-11-17`, **6.395.377 dòng**, `batch/bronze_layout_benchmark.py`):*

| Biến thể bố cục | Codec | MB | So với baseline | Bytes/dòng | Query session (s) | Lookup user (s) |
|---|---|---:|---:|---:|---:|---:|
| `baseline_random` | snappy | 567,1 | 1,000× | 88,7 | 1,416 | 0,062 |
| `sorted` (`user_session, event_ts`) | snappy | 404,1 | 0,713× | 63,2 | 0,656 | 0,043 |
| `sorted_binary_id` | snappy | 291,7 | 0,514× | 45,6 | **0,583** | 0,035 |
| **`sorted_zstd`** | **zstd** | **242,4** | **0,427×** | **37,9** | 0,647 | **0,033** |

#### Key Takeaways
- Chọn định dạng hướng cột (Parquet) cho phân tích và hướng dòng (Avro) cho message queue; riêng việc sắp xếp row-group theo khoá truy vấn kết hợp Zstd đã cắt giảm **57,3% dung lượng đĩa** và tăng tốc truy vấn phiên **2,2×** trên dữ liệu thật.
- Tách bạch rõ vòng đời dữ liệu Hot/Warm/Cold bằng TTL tự động ở Redis/Cassandra giúp giữ cụm NoSQL luôn nhỏ gọn mà không cần xóa thủ công.
- Không bao giờ compact trực tiếp thư mục đích của Spark Structured Streaming file sink vì sẽ phá vỡ tính nhất quán của `_spark_metadata`.
