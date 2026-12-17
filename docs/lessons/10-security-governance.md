### Lesson 10: Security & Governance — Kiểm soát Truy cập, Mã hoá, Audit Logging và Tuân thủ

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV1

#### Problem Description
- **Context and background:** ShopPulse xử lý dữ liệu hành vi gắn với `user_id` cá nhân (PII) và có nhiều thành phần (Replayer, Spark, Trino, FastAPI, Superset, Grafana) cùng truy cập vào Kafka, HDFS, Cassandra, Redis và PostgreSQL trên cụm Kubernetes đa namespace.
- **Challenges encountered:**
  1. *Rò rỉ PII:* Nếu giữ nguyên `user_id` ở tầng Silver/Gold, dashboard và log API có thể để lộ danh tính người dùng.
  2. *Phân quyền lỏng lẻo & lộ mật khẩu:* Tài khoản mặc định của Cassandra/Kafka cho phép mọi client đọc/ghi tuỳ ý; commit mật khẩu vào Git gây mất an toàn nghiêm trọng.
  3. *Truy vết hành động (Audit Logging):* Cần ghi nhận lịch sử truy cập API và thay đổi quyền mà không ghi nhầm raw `user_id` vào file log.
  4. *Tuân thủ vòng đời dữ liệu (Compliance & Governance):* Cần định nghĩa rõ lược đồ, chủ sở hữu dữ liệu, chính sách lưu giữ (retention) và cơ chế xoá dữ liệu theo yêu cầu người dùng (như GDPR).
- **System impact:** Lộ thông tin cá nhân vi phạm quy định bảo vệ dữ liệu; một service bị chiếm quyền có thể xoá dữ liệu gốc hoặc ghi giả mạo vào topic cảnh báo.

#### Approaches Tried
- **Approach 1 — Bỏ qua xác thực nội cụm (chỉ dựa vào mạng riêng Tailscale) và lưu `user_id` nguyên bản:** Triển khai nhanh nhưng không có phòng thủ theo chiều sâu (*defense-in-depth*); bất kỳ pod lỗi nào cũng truy cập được toàn bộ cơ sở dữ liệu.
- **Approach 2 — Mã hoá đối xứng (AES) cho `user_id` + bật đầy đủ Kerberos và mTLS nội bộ:** Bảo mật mức doanh nghiệp cao nhất, nhưng Kerberos/mTLS cho HDFS + Kafka + Cassandra + Spark tạo độ phức tạp vận hành vượt quá phạm vi cụm 2–3 laptop của môn học; mã hoá đảo ngược được cũng làm tăng rủi ro nếu lộ khoá giải mã.
- **Approach 3 (Được chọn) — Phòng thủ đa tầng thực dụng (Least-Privilege Access Control + Ẩn danh hoá SHA-256 có Salt + Structured Audit Logging + Data Governance & TTL):**
  - *Trade-off:* Băm có salt không đảo ngược được (an toàn hơn mã hoá nếu lộ bảng Gold) nhưng vẫn giữ được khả năng join giữa các bảng và giữa API với Cassandra; cần quản lý `PII_SALT` như một bí mật dài hạn (nếu xoay salt phải băm lại lịch sử). Ghi rõ giới hạn chưa bật TLS nội cụm/Kerberos và đề xuất lộ trình nâng cấp.

#### Final Solution
- **Kiểm soát Truy cập (Access Control — Least Privilege):**
  - *Kafka (`infra/k8s/kafka/users.yaml`):* Xác thực `SCRAM-SHA-512` và ACL tối thiểu cho từng client (`replayer` chỉ có quyền `Write` vào `shoppulse.events`, bị chặn ghi vào `shoppulse.alerts`; `spark` chỉ được đọc/ghi đúng topic nhiệm vụ).
  - *Cassandra (`serving/cassandra/schema.cql`):* Bật `PasswordAuthenticator` + `CassandraAuthorizer`, tách role `shoppulse_writer` (`MODIFY` + `SELECT`) và `dashboard_reader` (chỉ `SELECT`).
  - *HDFS (`infra/k8s/hdfs/hdfs.yaml`):* Thư mục `/shoppulse/raw` và `/shoppulse/bronze` đặt `chmod 700` + HDFS ACL chỉ cấp cho user `spark`; Trino và dashboard chỉ đọc từ `silver`/`gold`.
  - *Kubernetes (`infra/k8s/security/`):* `NetworkPolicy` chặn mặc định toàn bộ ingress vào namespace `storage` và `kafka`, chỉ mở đúng luồng hợp lệ; RBAC tối thiểu cho ServiceAccount `spark` và tài khoản chỉ-đọc `viewer`; mật khẩu lưu trong Kubernetes `Secret` (không commit, chỉ giữ mẫu `secrets.example.yaml`); API container chạy non-root (`runAsUser: 10001`).
- **Mã hoá & Bảo vệ PII:**
  - Ẩn danh hoá nhất quán bằng `user_key = SHA-256(PII_SALT || user_id)` ngay từ tầng Silver (`batch/silver.py`), Speed layer (`streaming/sessions.py`), và tầng API (`serving/api/store.py::user_key_of`).
  - Mã hoá đường truyền giữa các laptop thực hiện ở tầng mạng qua đường hầm WireGuard của Tailscale (mã hoá đầu-cuối mức node).
- **Audit Logging:**
  - Middleware `observe` trong `serving/api/app.py` ghi audit log JSON có cấu trúc (`ts`, `event: "api_access"`, `request_id`, `method`, `route`, `status`, `latency_ms`, `client`) về Loki/Promtail, **tuyệt đối không ghi `user_id` thô** (kiểm chứng tự động trong `tests/unit/test_api.py`).
  - Kafka bật authorizer audit log cho các nỗ lực truy cập trái phép; mọi thay đổi manifest hạ tầng được truy vết qua Git history (GitOps).
- **Tuân thủ & Quản trị Dữ liệu (Compliance & Governance):**
  - Danh mục dữ liệu đầy đủ tại `docs/data-dictionary.md` (mô tả cột, nguồn gốc lineage Bronze → Silver → Gold).
  - Chính sách lưu giữ (Retention/TTL) rõ ràng: Redis 1 giờ, Cassandra `live_sessions` 1 ngày / `alerts` & `trending` 7 ngày / `kpi_minute` 30 ngày, Kafka 7 ngày, Loki 7 ngày.
  - Hỗ trợ quyền được lãng quên (GDPR *Right to Erasure*): chỉ cần xoá theo `user_key` ở Cassandra/Silver/Gold (hoặc loại khỏi lần rebuild từ Bronze khi xoá bản ghi gốc).
- **Metrics & Ma trận kiểm chứng bảo mật:**

| Kịch bản kiểm chứng | Kỳ vọng | Trạng thái |
|---|---|---|
| Unit test audit log API (`test_api_with_parquet_store`) | Ghi JSON `api_access`, **không chứa** `user_id` thô (`42`) | **PASS** (local CI) |
| Kiểm tra đồng nhất `SHA-256(salt \|\| user_id)` giữa Spark & API | Khớp tuyệt đối 100% | **PASS** (local CI) |
| Replayer ghi vào `shoppulse.alerts` (Kafka ACL) | `TopicAuthorizationException` | _(kiểm chứng trên cụm k3s)_ |
| `dashboard_reader` chạy `INSERT` vào Cassandra | `Unauthorized` | _(kiểm chứng trên cụm k3s)_ |
| Pod ở namespace `default` kết nối Cassandra / `trino` đọc `/shoppulse/raw` | Timeout (`NetworkPolicy`) / `Permission denied` | _(kiểm chứng trên cụm k3s)_ |

#### Key Takeaways
- Áp dụng **phòng thủ theo chiều sâu** ở mọi lớp (mạng → K8s RBAC → DB/Kafka ACL → ẩn danh hoá dữ liệu) giúp cô lập bán kính thiệt hại nếu một thành phần gặp lỗ hổng.
- Ẩn danh hoá bằng băm có salt cho phép phân tích và join dữ liệu an toàn mà không cần giữ PII thô ở các tầng phục vụ dashboard/ML.
- Audit log phải có cấu trúc JSON, gắn `X-Request-ID`, và phải được kiểm thử tự động để chắc chắn không vô tình làm lộ PII vào hệ thống log.
