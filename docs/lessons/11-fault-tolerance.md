### Lesson 11: Fault Tolerance — Khôi phục Lỗi, Nhân bản, Sao lưu và Phục hồi Thảm hoạ (DR)

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV3 & TV5

#### Problem Description
- **Context and background:** ShopPulse vận hành trên cụm 2–3 laptop nối qua Tailscale, nơi việc một máy bị mất Wi-Fi, sleep hoặc một pod driver Spark bị OOMKill là tình huống thực tế hoàn toàn có thể xảy ra.
- **Challenges encountered:**
  1. *Chịu lỗi thành phần đơn lẻ (Failure Recovery & Replication):* Hệ thống phải tiếp tục hoạt động mà không mất dữ liệu hay đếm trùng khi 1 broker Kafka, 1 DataNode HDFS, 1 node Cassandra hoặc 1 driver Spark Streaming bị chết đột ngột.
  2. *Đánh đổi CAP (Consistency vs Availability):* Khi 2/3 node Cassandra bất khả dụng, hệ thống phải phân định rõ truy vấn nào ưu tiên khả dụng (`ONE`) và truy vấn nào ưu tiên nhất quán (`LOCAL_QUORUM`).
  3. *Sao lưu và Phục hồi Thảm hoạ (Backup & Disaster Recovery):* Nhân bản (`RF=3`) bảo vệ khỏi lỗi phần cứng nhưng **không bảo vệ** khỏi lỗi thao tác của con người (ví dụ `DROP TABLE`, xoá nhầm thư mục Gold, hỏng metadata PostgreSQL/Hive Metastore).
- **System impact:** Thiếu cơ chế checkpoint + sink idempotent làm mất/trùng sự kiện sau crash; thiếu sao lưu định kỳ khiến lỗi thao tác hoặc hỏng metadata mất nhiều giờ/ngày để dựng lại từ đầu.

#### Approaches Tried
- **Approach 1 — Chỉ dựa vào Replication (`RF=3`), không có Backup định kỳ và không có Circuit Breaker:** Chịu được chết 1 node vật lý, nhưng bất lực trước lỗi xoá nhầm dữ liệu (lệnh xoá nhân bản ngay sang cả 3 bản sao!) và không ngăn được lỗi dây chuyền khi cụm NoSQL gặp sự cố.
- **Approach 2 — Sao chép toàn bộ dữ liệu Bronze/Silver/Gold hằng ngày sang cụm thứ hai (Active-Active Multi-Cluster):** RPO/RTO gần bằng 0 nhưng vượt xa ngân sách phần cứng cụm laptop sinh viên.
- **Approach 3 (Được chọn) — Chịu lỗi đa tầng (RF=3 + Checkpoint + Sink Idempotent + Anti-Affinity + Circuit Breaker) kết hợp Sao lưu gọn nhẹ hằng ngày (PostgreSQL `pg_dump` + HDFS Snapshot $O(1)$ + Cassandra `nodetool snapshot`) và Kiến trúc Bronze bất biến cho DR:**
  - *Trade-off:* HDFS Snapshot và Cassandra `nodetool snapshot` dùng cơ chế metadata/hard-link nên tốn rất ít dung lượng tăng thêm và không làm nghẽn I/O, nhưng vẫn cần lưu bản sao metadata PostgreSQL riêng sang PVC độc lập; khi xảy ra thảm hoạ toàn cụm, RTO dài hơn Active-Active nhưng chi phí gần như bằng 0.

#### Final Solution
- **Nhân bản & Khôi phục Lỗi theo từng thành phần:**

| Thành phần | Cơ chế nhân bản & chịu lỗi | Hành vi khôi phục |
|---|---|---|
| **Kafka** | `RF=3`, `min.insync.replicas=2`, `acks=all`, idempotent producer, pod anti-affinity | Mất 1 broker → bầu leader mới từ ISR, không mất bản ghi đã commit |
| **HDFS** | `RF=3`, heartbeat 3 s, tự tái nhân bản block | Mất 1 DataNode → phát hiện sau ~90 s, 0 missing block, đọc vẫn chạy |
| **Cassandra** | `RF=3`, hinted handoff, Merkle-tree `nodetool repair`, `LOCAL_QUORUM` (W=2) / `ONE` | Mất 1 node → cả ghi/đọc `LOCAL_QUORUM` bình thường; mất 2 node → về lý thuyết `ONE` chạy, `QUORUM` báo `Unavailable`; trên cụm thật có bật xác thực thì cả `ONE` cũng bị chặn vì `system_auth` cần `LOCAL_QUORUM` (xem mục 3.4 báo cáo) |
| **Spark Batch** | RDD Lineage tính lại partition mất; Airflow `retries=2` | Task/executor chết → tự chạy lại partition lỗi |
| **Spark Streaming** | Checkpoint offset + RocksDB state trên HDFS + Sink idempotent + `restartPolicy: Always` | Kill driver → driver mới đọc tiếp đúng offset `[a, b)`, 0 mất / 0 trùng |
| **FastAPI Serving** | 2–6 replica + `CircuitBreaker` cho Cassandra & Redis | Backend lỗi → tự ngắt mạch, fallback sang Redis trending (`trending_degraded`) |

- **Sao lưu Định kỳ (Backup — `infra/k8s/jobs/backup-cronjob.yaml`):**
  - Kubernetes `CronJob` chạy hằng ngày lúc `03:00 UTC` (kèm ServiceAccount tối thiểu `shoppulse-backup` trong namespace `storage`, báo lỗi ngay nếu bất kỳ bước nào thất bại) thực hiện tự động cả 3 tầng:
    1. `pg_dump -Fc` toàn bộ cơ sở dữ liệu `shoppulse` (lịch khuyến mãi) và `metastore` (Hive Metastore metadata) vào PVC `shoppulse-backups`, giữ luân phiên 7 bản.
    2. Tạo **HDFS Snapshot** (`snap-YYYYMMDD`) bằng uid `1000` (superuser HDFS) cho `/shoppulse/lake/gold` và `/shoppulse/models` (chỉ lưu metadata con trỏ, độ phức tạp $O(1)$, khôi phục tức thì khi xoá nhầm).
    3. Gọi `nodetool snapshot -t snap-YYYYMMDD shoppulse` trên cả 3 pod `cassandra-0..2` (tạo hard-link SSTable không chặn luồng ghi).
- **Kế hoạch Phục hồi Thảm hoạ (Disaster Recovery — RPO & RTO):**
  - *Tầng Metadata (PostgreSQL / Hive Metastore):* RPO = 24 giờ (bản `pg_dump` gần nhất), RTO ≈ 5 phút (`pg_restore` + `make trino-tables`).
  - *Tầng Data Lake (Silver / Gold / ML Models):* RPO = 0 cho dữ liệu đã vào Bronze/Kafka (nhờ Bronze bất biến + Kafka giữ 7 ngày); nếu hỏng Gold, khôi phục tức thì từ HDFS Snapshot (< 2 phút) hoặc chạy lại DAG `shoppulse_daily` từ Bronze (RTO ≈ 15–30 phút).
  - *Tầng Serving (Cassandra / Redis):* Toàn bộ bảng serving đều là dẫn xuất từ Batch (`export_serving.py`) hoặc Speed (replay Kafka), nên có thể tái tạo 100% sau khi dựng lại cụm.
- **Metrics & Kiểm chứng:**

| Kịch bản kiểm chứng | Công cụ / Script | Kết quả |
|---|---|---|
| Exactly-Once local (3 lần chạy, 5% trùng, đủ `append`/`update`/`complete`) | `tests/integration/test_streaming_exactly_once.py` | **PASS 100%** (0 mất, 0 trùng) |
| Fail-fast & Graceful Degradation khi Cassandra lỗi | `tests/unit/test_api.py` (`CircuitBreaker`) | **PASS 100%** |
| 4 kịch bản Chaos trên cụm K8s (tắt 1 broker, kill driver, tắt 1 DataNode, dừng 2/3 node Cassandra) | `tests/chaos/*.sh` → `docs/chaos.md` | Broker: đủ 3 ISR sau 40 s, 0 mất. Driver: bản mới sau 20 s, khớp 305/305. DataNode: đủ 3 node sau 48 s, 0 missing. Cassandra: khác kỳ vọng, xem `docs/chaos.md` |

#### Key Takeaways
- **Exactly-once** là thuộc tính của **toàn bộ chuỗi hệ thống**, chỉ đạt được khi hội đủ 3 điều kiện: nguồn phát lại được, checkpoint tin cậy, và sink idempotent — thiếu một điều kiện thì chỉ còn at-least-once.
- **Nhân bản (Replication) ≠ Sao lưu (Backup):** Nhân bản chống lỗi phần cứng, còn Snapshot + `pg_dump` chống lỗi con người và hỏng logic.
- Thiết kế tầng **Bronze bất biến** kết hợp với lưu giữ Kafka 7 ngày là tấm lưới phục hồi thảm hoạ mạnh nhất của kiến trúc Lambda: mọi bảng phục vụ đều có thể tái tạo tất định từ đầu.
