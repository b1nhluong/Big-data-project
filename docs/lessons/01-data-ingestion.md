### Lesson 1: Data Ingestion — Đa nguồn, Chất lượng, Dữ liệu trễ, Khử trùng và Quản lý phiên bản

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV1

#### Problem Description
- **Context and background:** ShopPulse tiếp nhận dữ liệu từ **3 nguồn khác loại**: (1) tệp CSV lịch sử REES46 (285 triệu sự kiện nạp theo lô vào HDFS), (2) luồng sự kiện thời gian thực qua Apache Kafka (`shoppulse.events`, do `ingestion/replayer.py` phát lại kèm bơm lỗi), và (3) bảng quan hệ lịch khuyến mãi/flash sale lưu trong PostgreSQL (đọc song song qua JDBC như Sqoop).
- **Challenges encountered:**
  1. *Dữ liệu trùng lặp & chồng lấn đường truyền:* Cùng một sự kiện có thể đi qua cả đường batch và đường stream, kèm bản gửi lại khi producer retry và 0,42% bản trùng có sẵn trong REES46 ([EDA](../eda.md)).
  2. *Dữ liệu đến trễ (late-arriving) và mất thứ tự:* Mạng di động/client gửi sự kiện trễ tới 15 phút (mô phỏng 2% trong `ingestion/chaos.py`).
  3. *Chất lượng dữ liệu không đồng nhất:* Thiếu `category_code` (~32%), thiếu `brand` (~17%), đơn mua có `price <= 0`, định dạng thời gian khác nhau giữa CSV và JSON.
  4. *Tiến hoá lược đồ (schema versioning):* Thông điệp sự kiện cần thay đổi/bổ sung trường (ví dụ `ingest_ts`, `promo_campaign_id`) mà không làm vỡ các consumer đang chạy.
- **System impact:** Nếu không có định danh thống nhất và kiểm soát lược đồ, tầng Silver sẽ đếm đúp vùng chồng lấn Batch ∪ Stream, làm phồng doanh thu và khiến job đối soát Lambda không bao giờ hội tụ về 0%.

#### Approaches Tried
- **Approach 1 — Khử trùng theo toàn bộ 9 cột gốc:** Không cần tạo cột mới, nhưng phải so sánh chuỗi dài trên mọi hàng và dễ lệch khi `price` dạng số thực bị làm tròn khác nhau giữa CSV và JSON.
- **Approach 2 — Gán UUID ngẫu nhiên tại producer hoặc dùng Kafka offset:** Đơn giản cho luồng, nhưng đường batch CSV không có Kafka offset và hai đường sinh hai UUID khác nhau → không thể khử trùng vùng chồng lấn; producer retry cũng tạo UUID mới.
- **Approach 3 — JSON không lược đồ (schema-less) trên Kafka:** Linh hoạt lúc phát triển nhưng không kiểm tra được kiểu dữ liệu lúc ghi, dễ gây lỗi parsing muộn ở Spark Streaming.
- **Approach 4 (Được chọn) — `event_id` tất định (SHA-1) + Idempotent Producer + Avro schema có phiên bản + JDBC song song:** Định danh giống hệt nhau ở mọi đường, tự khử trùng retry tại broker, và kiểm soát schema tương thích ngược. Trade-off: hai sự kiện thật xảy ra cùng đúng 1 giây cho cùng `(user, product, session, type)` bị coi là trùng (tỉ lệ thực tế < 0,01%, chấp nhận được).

#### Final Solution
- **Định danh tất định (`shoppulse/schemas.py`):** Cả `event_id_py()` (Python/replayer) và `event_id_col()` (Spark) đều tính `SHA-1(event_time | event_type | product_id | user_id | user_session)` sau khi chuẩn hoá timestamp về cùng định dạng UTC. Unit test `test_event_id_python_matches_spark` khoá chặt tính đồng nhất này.
- **Đa nguồn & chất lượng:**
  - *CSV batch:* `ingestion/csv_to_parquet.py` nạp bất biến vào `bronze/events_batch` (partition `event_date`).
  - *Kafka stream:* `ingestion/replayer.py` dùng `acks=all` + `enable.idempotence=true`, key = `user_id` để giữ thứ tự theo user trong từng partition; `streaming/bronze_sink.py` ghi `bronze/events_stream`.
  - *PostgreSQL JDBC:* `ingestion/promotions.py` đọc song song theo `campaign_id` (`numPartitions`, `lowerBound`, `upperBound`) vào `silver/dim_promotion`, sau đó `batch/silver.py` trải theo `(cat_l1, promo_hour)` để broadcast join.
  - *Chất lượng & dữ liệu trễ:* Bộ luật dùng chung `shoppulse/quality.py` lọc bản ghi lỗi sang `silver/events_quarantine`; dữ liệu trễ ≤ 10 phút được xử lý ngay ở speed layer nhờ watermark, phần trễ > 10 phút được batch layer bù chính xác vào ban đêm.
- **Quản lý phiên bản (Versioning):** Lược đồ Avro tại `ingestion/avro/event.avsc` quy định các trường mở rộng đều có giá trị mặc định `["null", ...]` (tương thích ngược — backward compatible); dữ liệu tầng Bronze là bất biến (*immutable*) theo ngày nên mọi thay đổi logic đều tái lập được từ đầu.
- **Metrics & Results:**

| Chỉ số | Local (300k mẫu, đo thực tế) | Cụm K8s (đo khi triển khai thật) |
|---|---|---|
| Tổng dòng Bronze vào Silver / Dòng hợp lệ ra | 300.900 → 299.620 | _(đo trên cụm)_ |
| Bản trùng đã khử (gồm chồng lấn Batch ∪ Stream) / Cách ly DQ (`zero_price_purchase`) | 1.262 trùng (608 từ chaos 1%) · 18 lỗi giá 0 | _(đo trên cụm)_ |
| Tỉ lệ sự kiện khớp khuyến mãi từ PostgreSQL | 6,56% | _(đo trên cụm)_ |
| Lệch lượt xem & đơn mua Speed vs Batch sau khử trùng | 0 (khớp 100,0%, sai số doanh thu 0,0%) | 0 (305/305 khóa phút, fixture 5.000 sự kiện) |
| Thông lượng Replayer (ghi file local) | ~46.800 sự kiện/giây | 153 sự kiện/giây ở `--speed 60` (nhịp phát đặt trước, không phải mức tối đa) |

#### Key Takeaways
- Định danh sự kiện (`event_id`) phải được thiết kế **tất định ngay từ đầu** trước khi tách thành hai đường Batch và Stream.
- Luôn giữ tầng Bronze bất biến và kiểm soát lược đồ bằng Avro có giá trị mặc định để hỗ trợ nâng cấp không gián đoạn.
- Chủ động bơm dữ liệu trùng, lỗi và trễ có kiểm soát (`ingestion/chaos.py`) để đo đạc định lượng thay vì giả định dữ liệu đầu vào sạch.
