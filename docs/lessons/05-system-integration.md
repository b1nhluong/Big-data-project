### Lesson 5: System Integration — Service Discovery, Xử lý Lỗi, Circuit Breaker và Cân bằng Tải

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV1 & TV5

#### Problem Description
- **Context and background:** ShopPulse tích hợp hơn 10 dịch vụ phân tán trên 5 namespace Kubernetes (`kafka`, `storage`, `compute`, `serving`, `monitoring`): Replayer, Kafka 3 broker, HDFS, PostgreSQL, Spark Batch/Streaming, Hive Metastore, Trino, Cassandra 3 node, Redis, Airflow, FastAPI, Prometheus, Grafana và Superset.
- **Challenges encountered:**
  1. *Tương thích runtime:* Chạy Spark 3.5 trên JDK 21 gây lỗi `Python worker exited unexpectedly (EOFError)` ở pandas UDF do Arrow không tương thích; thiếu đồng bộ `PYSPARK_PYTHON` gây `PYTHON_VERSION_MISMATCH`; Trino bản mới yêu cầu `fs.hadoop.enabled=true`; JAR connector phải khớp đúng Spark 3.5.7 / Scala 2.12.
  2. *Service discovery đa namespace:* Các pod ở `compute` phải định vị chính xác dịch vụ ở `storage` và `kafka` mà không hard-code IP động.
  3. *Lỗi dây chuyền (Cascading Failure):* Khi Cassandra quá tải hoặc tạm mất kết nối, mỗi request vào FastAPI chờ tới timeout 2 giây, làm nghẽn toàn bộ worker và kéo sập cả endpoint không phụ thuộc Cassandra.
  4. *Phân phối tải (Load Balancing):* Lưu lượng đọc/ghi phải phân tán đều giữa các broker Kafka, node Cassandra và pod API.
- **System impact:** Sai phiên bản runtime làm gãy toàn bộ pipeline ngay ở tầng Silver; không có circuit breaker khiến sự cố cục bộ ở một backend lan sang toàn bộ lớp serving.

#### Approaches Tried
- **Approach 1 — Tải connector qua `--packages` lúc chạy & cấu hình địa chỉ cố định trong code:** Dễ bắt đầu nhưng phụ thuộc mạng Internet mỗi lần pod khởi động lại, dễ lệch phiên bản và không chạy được giữa môi trường `local` và `k8s`.
- **Approach 2 — Gọi trực tiếp Cassandra/Redis chỉ với timeout đơn thuần (không có Circuit Breaker):** Đơn giản nhưng khi backend chết, mọi request mới đều phải chờ hết timeout trước khi trả lỗi 500, lãng phí CPU/socket và làm tăng p99 latency.
- **Approach 3 (Được chọn) — Cấu hình theo profile + CoreDNS + Image cố định phiên bản + Circuit Breaker có suy giảm duyên dáng + Load Balancing đa tầng:** Tăng nhẹ mã hạ tầng ban đầu nhưng loại bỏ lỗi tương thích và cô lập hoàn toàn sự cố giữa các thành phần.

#### Final Solution
- **Service Discovery (`conf/shoppulse.yaml`):** Toàn bộ địa chỉ dịch vụ chuẩn hoá theo FQDN của Kubernetes CoreDNS (`<svc>.<ns>.svc.cluster.local`, ví dụ `hdfs-namenode.storage.svc.cluster.local:8020`, `shoppulse-kafka-bootstrap.kafka.svc.cluster.local:9094`) và tách hai profile `local` / `k8s`, cho phép ghi đè qua biến môi trường `SHOPPULSE_*`.
- **Xử lý lỗi & Tương thích (`infra/docker/spark/Dockerfile`, `shoppulse/spark.py`):**
  - Cố định **Java 17** (`apache/spark:3.5.7-scala2.12-java17-python3-ubuntu`, CI `setup-java@v4` với Java 17) và tự gán `PYSPARK_PYTHON = sys.executable` trong `shoppulse/spark.py`.
  - Đóng gói sẵn toàn bộ JAR (Kafka, Avro, Cassandra, GraphFrames, PostgreSQL) ngay lúc build Docker image.
  - Job khởi tạo có vòng chờ (`hdfs-init` chờ đủ 3 DataNode), `make k8s-core` dùng `kubectl wait`, Spark Operator đặt `restartPolicy: Always`, Airflow retry 2 lần.
- **Circuit Breaker (`serving/api/circuit_breaker.py`, `serving/api/store.py`, `serving/api/app.py`):**
  - Hai `CircuitBreaker` độc lập cho `cassandra` (ngưỡng 5 lỗi liên tiếp, mở mạch 30 s) và `redis` (ngưỡng 5 lỗi, mở mạch 15 s) với vòng đời `CLOSED → OPEN → HALF_OPEN`.
  - Xuất metric Prometheus `shoppulse_circuit_breaker_state` và cảnh báo `CircuitBreakerOpen`.
  - *Suy giảm duyên dáng (Graceful Degradation):* Khi mạch Cassandra đang `OPEN`, endpoint `/v1/recommendations/{user_id}` tự động chuyển sang trả top sản phẩm hot từ Redis (`source: "trending_degraded"`) thay vì lỗi 500; các endpoint khác fail-fast trả HTTP `503` kèm header `Retry-After`.
- **Load Balancing:**
  - *API:* Kubernetes Service (`infra/k8s/api/api.yaml`) cân bằng tải giữa 2–6 pod FastAPI (HPA).
  - *Cassandra:* Driver dùng `TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1"))` để định tuyến truy vấn trực tiếp tới node giữ replica của partition key, bỏ qua bước điều phối thừa.
  - *Kafka:* Partitioning theo `hash(user_id)` phân đều lưu lượng trên 6 partition và 3 broker.
- **Metrics & Results:**

| Hạng mục kiểm chứng | Kết quả đo / kiểm thử |
|---|---|
| Unit test vòng đời & single-probe `HALF_OPEN` Circuit Breaker (`test_api.py`) | **PASS** (`closed → open → half_open (1 probe) → closed`) |
| Unit test suy giảm duyên dáng API (`test_api_graceful_degradation_when_cassandra_circuit_open`) | **PASS** (`/recommendations` trả HTTP 200 fallback; endpoint khác fail-fast HTTP 503 + `Retry-After`) |
| Tự động đồng bộ `PYSPARK_PYTHON` + CI Java 17 | **42/42 test PASS** không cần cấu hình tay |
| Thời gian dựng cụm K8s từ đầu (`make k8s-core` → `k8s-serving`) | _(đo trên cụm k3s)_ |

#### Key Takeaways
- Cố định toàn bộ ma trận phiên bản (JDK, Spark, Scala, connector JAR) trong Dockerfile và kiểm chứng trên CI ngay từ đầu để tránh lỗi tương thích ở giai đoạn cuối.
- Mọi lời gọi từ lớp serving xuống cơ sở dữ liệu phân tán cần được bọc bằng **Circuit Breaker** kèm phương án fallback để ngăn lỗi cục bộ lan thành sập hệ thống.
- Tận dụng cân bằng tải nhận biết dữ liệu (*Token-Aware* cho Cassandra, *Key-Partitioned* cho Kafka) giúp giảm số hop mạng nội cụm.
