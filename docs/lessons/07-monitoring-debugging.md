### Lesson 7: Monitoring & Debugging — Metrics, Cảnh báo, Gom Log Tập trung và Phân tích Nguyên nhân Gốc (RCA)

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV5

#### Problem Description
- **Context and background:** Các job Spark Structured Streaming chạy liên tục 24/7 (không có điểm kết thúc như batch job), cùng lúc với Kafka, HDFS, Cassandra, Redis và FastAPI trên nhiều pod Kubernetes.
- **Challenges encountered:**
  1. *Mù trạng thái khi job chậm hoặc treo:* Spark UI chỉ xem được khi pod driver còn sống, không lưu lịch sử và không bắn cảnh báo tự động khi tốc độ xử lý tụt dưới tốc độ đầu vào.
  2. *Log phân tán nhiều pod:* Khi một yêu cầu API trả 503 hoặc một micro-batch lỗi, việc chạy `kubectl logs` thủ công trên hàng chục pod/executor ở 4 namespace rất chậm và mất dấu khi pod restart.
  3. *Lỗi gỡ listener lúc dừng ứng dụng:* Trong PySpark, nếu không gỡ `StreamingQueryListener` trước `spark.stop()`, JVM tiếp tục gọi callback sang tiến trình Python đã đóng, phát sinh ngoại lệ `Py4JNetworkException`.
- **System impact:** Độ trễ dashboard tăng âm thầm (consumer lag phình dần) hoặc dữ liệu trễ bị watermark loại bỏ mà nhóm vận hành không hay biết cho tới khi đối soát ban đêm phát hiện sai lệch.

#### Approaches Tried
- **Approach 1 — Kiểm tra thủ công qua Spark UI và `kubectl logs`:** Không tốn tài nguyên triển khai nhưng không có lịch sử, không có cảnh báo chủ động và mất log khi pod bị OOMKill/restart.
- **Approach 2 — In ra `console` sink & triển khai ELK Stack (Elasticsearch + Logstash + Kibana):** ELK mạnh về full-text search nhưng Elasticsearch ngốn quá nhiều RAM (> 4–6 GB riêng cho logging), không phù hợp cụm laptop 24–32 GB RAM.
- **Approach 3 (Được chọn) — Prometheus + Grafana + Python `StreamingQueryListener` + Loki/Promtail (Structured JSON Logs):**
  - *Trade-off:* Loki chỉ đánh chỉ mục theo label (namespace, pod, level, logger) thay vì toàn văn như Elasticsearch → tiết kiệm ~5× RAM (~256–512 MiB) trong khi vẫn tìm kiếm nhanh qua LogQL ngay trong cùng giao diện Grafana với metrics.

#### Final Solution
- **Thu thập Metrics đa tầng (`streaming/metrics.py`, `serving/api/app.py`, `infra/k8s/monitoring/podmonitors.yaml`):**
  - `StreamingQueryListener` bằng Python xuất 9 metric qua `prometheus_client` tại cổng `:9108` cho mỗi query: tốc độ vào (`input_rows_per_sec`), tốc độ xử lý (`processed_rows_per_sec`), thời gian micro-batch (`batch_duration_ms`), số dòng & bộ nhớ state, số dòng bị watermark loại (`rows_dropped_by_watermark_total`), độ trễ watermark và `batch_id`. Luôn gọi `uninstall()` trước `spark.stop()` để tránh `Py4JNetworkException`.
  - Kafka exporter đo consumer lag theo consumer group; JMX exporter theo dõi `UnderReplicatedPartitions`; FastAPI xuất histogram độ trễ `shoppulse_api_latency_seconds`, đếm request và trạng thái circuit breaker `shoppulse_circuit_breaker_state`.
- **Cảnh báo chủ động (`infra/k8s/monitoring/prometheus-rules.yaml`) & Dashboard (`dashboards/grafana/build.py`):**
  - 8 luật `PrometheusRule`: `KafkaConsumerLagHigh` (> 50k trong 5′), `StreamingBatchTooSlow` (> 30 s), `StreamingStalled` (`batch_id` không đổi 10′), `LateEventsDropped`, `KafkaUnderReplicatedPartitions`, `PodRestartingOften`, `ApiLatencyHigh` (p95 > 250 ms), và `CircuitBreakerOpen`.
  - 2 dashboard Grafana sinh bằng mã (`realtime-business.json`, `streaming-ops.json`).
- **Gom Log tập trung (`infra/k8s/monitoring/loki-values.yaml`, `promtail-values.yaml`, `kube-prometheus-stack-values.yaml`, `shoppulse/spark.py`):**
  - Hỗ trợ `LOG_FORMAT=json` xuất log JSON 1 dòng có chuẩn trường `ts`, `level`, `logger`, `msg`; FastAPI gắn `X-Request-ID` xuyên suốt từng yêu cầu.
  - Dùng chart chính thức `grafana/loki` (SingleBinary, lưu 7 ngày) + `grafana/promtail` DaemonSet thu thập log từ mọi pod; datasource **Loki** được khai báo tường minh trong `grafana.additionalDataSources` (`kube-prometheus-stack-values.yaml`) để Grafana tự nhận ngay khi dựng cụm.
- **Quy trình Phân tích Nguyên nhân gốc (RCA — `docs/runbook.md`):**
  - *Ca RCA thực tế 1 (Lệch đối soát Lambda):* Metric đối soát báo speed dư 1 đơn mua và thiếu 63,51 doanh thu → lần theo pipeline phát hiện speed thiếu luật `zero_price_purchase` và so sánh cả cửa sổ phút cuối chưa đóng → gom luật vào `shoppulse/quality.py` và loại cửa sổ cuối → khớp **100%**.
  - *Ca RCA thực tế 2 (`Py4JNetworkException` khi dừng stream):* Log stacktrace chỉ ra callback từ JVM gọi sau khi Python worker tắt → thêm hook gỡ listener trong `streaming/common.py::run_query()`.
  - *Ca RCA vận hành (`KafkaConsumerLagHigh`):* Đối chiếu `input_rows_per_sec` vs `processed_rows_per_sec` trên Grafana → mở Spark UI kiểm tra batch duration → kiểm tra log Loki theo `level=ERROR` → tăng `executor.instances` (≤ 6 partition) hoặc tinh chỉnh `--max-per-trigger`.
- **Metrics & Results:**

| Hạng mục | Trạng thái / Kết quả |
|---|---|
| Số metric streaming tự xuất / số luật cảnh báo Prometheus / số dashboard sinh bằng mã | 9 metric/query · 8 `PrometheusRule` · 2 dashboard Grafana |
| Log aggregation & structured JSON logging | Đã cấu hình chart chính thức `grafana/loki` + `grafana/promtail` + `additionalDataSources` + `LOG_FORMAT=json` _(Loki/Promtail chưa cài trên cụm)_ |
| Thời gian kích hoạt cảnh báo trong chaos test trên cụm (flash sale ×10, kill driver, tắt broker) | Chưa đo: luật cảnh báo và PodMonitor của nhóm chưa được cài lên cụm 3 máy khi chạy chaos (19/12/2026) |

#### Key Takeaways
- Hai chỉ số "sống còn" nhất của hệ streaming là **tỉ lệ tốc độ xử lý / tốc độ vào** và **Kafka consumer lag** — mọi sự cố hiệu năng đều lộ ra ở đây trước khi người dùng thấy dashboard trễ.
- Quản lý dashboard và alert bằng mã (*Monitoring as Code*) kết hợp log JSON nhẹ (Loki/Promtail) giúp tái lập môi trường giám sát trong một lệnh mà không cạn RAM cụm.
- Mọi cảnh báo cần gắn trực tiếp liên kết runbook RCA (`annotations.runbook`) để rút ngắn thời gian xử lý sự cố (MTTR).
