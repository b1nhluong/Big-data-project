### Lesson 8: Scaling — Mở rộng Ngang/Dọc, Auto-Scaling, Hoạch định Tài nguyên và Tối ưu Chi phí

> Ghi chú kỹ thuật lịch sử. Số đo ghi local chỉ mô tả lượt thử tương ứng; số k3s và hiệu quả vận hành chưa được xác nhận. Đối chiếu [báo cáo](../report/bao-cao.md) trước khi dùng làm minh chứng.

**Người viết:** TV4 & TV2

#### Problem Description
- **Context and background:** Hệ thống ShopPulse cần chạy ổn định từ quy mô phát triển 1 máy (300 nghìn sự kiện mẫu) cho tới quy mô cụm Kubernetes 2–3 laptop nối qua Tailscale (285 triệu sự kiện REES46 thật, tải flash sale phát lại ×60 và tới ×10 lưu lượng đỉnh), đồng thời phục vụ API gợi ý cho hàng trăm người dùng đồng thời.
- **Challenges encountered:**
  1. *Giới hạn mở rộng dọc (Vertical Scaling):* Tăng RAM cho một JVM Spark duy nhất vượt 8–10 GB trên laptop làm tăng thời gian dừng GC và nhanh chóng chạm trần bộ nhớ vật lý của 1 máy.
  2. *Giới hạn mở rộng ngang (Horizontal Scaling):* Thêm executor/node qua mạng Tailscale giúp tăng song song CPU, nhưng khi số partition Kafka cố định ở 6 thì tăng vượt quá 6 executor cho job streaming không còn lợi ích; đồng thời chi phí mạng shuffle giữa các laptop tăng lên.
  3. *Tải biến động theo thời gian (Flash Sale & Batch ban đêm):* Lưu lượng API tăng đột biến lúc flash sale, trong khi job Spark batch chỉ chạy 1 lần/đêm → cấp phát tĩnh gây lãng phí tài nguyên cả ngày.
  4. *Mở rộng chất lượng mô hình ML khi dữ liệu lớn & thưa:* Ở lần chạy thử đầu tiên trên dữ liệu mẫu, mô hình ALS đạt NDCG@10 chỉ 0,064 (thua baseline "phổ biến nhất" 0,142) vì dữ liệu sinh ngẫu nhiên không có tín hiệu sở thích theo user.
- **System impact:** Thiếu hoạch định tài nguyên dẫn đến pod bị Kubernetes `Evicted` hoặc `OOMKilled`; cấp tĩnh làm nghẽn cụm laptop; không có auto-scaling làm API tăng mạnh p95 latency khi lưu lượng đột biến.

#### Approaches Tried
- **Approach 1 — Mở rộng dọc (chạy toàn bộ trên 1 máy lớn hoặc Docker Compose):** Không mất chi phí mạng giữa các node, nhưng bị giới hạn cứng bởi RAM/CPU một máy, không có HA và không đáp ứng yêu cầu triển khai Kubernetes.
- **Approach 2 — Cấp phát tĩnh (Static Allocation) cho toàn bộ Spark & API:** Dễ dự đoán tài nguyên ban đầu nhưng lãng phí RAM khi API rảnh và gây tranh chấp tài nguyên khi Airflow bật batch layer song song với speed layer.
- **Approach 3 (Được chọn) — Mở rộng ngang trên k3s + Auto-Scaling hai tầng (K8s HPA cho API + Spark Dynamic Allocation cho Batch) + Hoạch định ngân sách theo Namespace (`ResourceQuota`) + Tối ưu chi phí lưu trữ/vận hành:**
  - *Trade-off:* Phải cấu hình anti-affinity, `ResourceQuota`, giới hạn partition và chấp nhận độ trễ scale-up (~15–30 s cho pod API mới) cũng như chi phí shuffle qua Tailscale khi mở rộng ngang.

#### Final Solution
- **Mở rộng Ngang vs Dọc (Horizontal vs Vertical):**
  - *Stateful storage (Kafka 3 broker, HDFS 3 DataNode, Cassandra 3 node):* Mở rộng ngang theo số node vật lý kèm `podAntiAffinity` để mỗi laptop giữ 1 bản sao; giới hạn heap vừa phải (Cassandra/Kafka/Spark 1–2 GB mỗi pod) tránh GC pause lớn.
  - *Spark Streaming:* Mở rộng ngang tỷ lệ thuận với số partition Kafka (`6 partition` → tối đa 6 task đọc song song); khi cần mở rộng thêm, tăng số partition topic `shoppulse.events`.
- **Auto-Scaling:**
  - *Serving API (`infra/k8s/api/api.yaml`):* `HorizontalPodAutoscaler` (`autoscaling/v2`) tự động co giãn từ `minReplicas: 2` đến `maxReplicas: 6` khi CPU trung bình vượt **60%**.
  - *Spark Batch (`airflow/dags/templates/spark_batch.yaml`):* Bật `spark.dynamicAllocation.enabled=true`, tự xin thêm executor khi stage nặng và tự giải phóng executor nhàn rỗi trả lại cụm ngay sau khi hoàn tất.
- **Hoạch định Tài nguyên (Resource Planning):**
  - Chia ngân sách rõ ràng trên tổng cụm 24–32 GB RAM qua 5 namespace và `ResourceQuota` cho `compute` (`infra/k8s/00-namespaces.yaml`): Storage & Kafka (~10 GB), Compute/Spark (~8–12 GB), Serving/Trino/API/Superset (~4–6 GB), Monitoring/Prometheus/Loki (~2 GB).
  - Kiểm chứng mô hình ML khi mở rộng: sửa bộ sinh mẫu có sở thích danh mục theo user và đánh giá baseline trên cùng tập user (`coldStartStrategy=drop`), giúp ALS (chỉ gợi ý sản phẩm mới) đạt **NDCG@10 = 0,162** so với baseline **0,137** (+18%).
- **Tối ưu Chi phí (Cost Optimization):**
  - Giảm **75%** dung lượng so với CSV bằng Parquet Snappy và giảm thêm **57,3%** trên dữ liệu thật (567,1 → 242,4 MB/ngày) nhờ bố cục `sorted_zstd` (`bronze_layout_benchmark.py`).
  - TTL tự động (Redis 1 giờ, Cassandra 1–30 ngày, Loki 7 ngày) tránh phình đĩa vô hạn.
  - Lập lịch batch Airflow vào khung giờ thấp điểm ban đêm và cung cấp lệnh tắt/thu gọn compute cuối ngày (`make streaming-down`, `scale --replicas=0` trong `docs/runbook.md`) mà vẫn bảo toàn dữ liệu trên PVC.
- **Metrics & Kế hoạch đo Strong / Weak Scaling:**

| Hạng mục | Local (đo thực tế) | Cụm K8s (kịch bản đo tuần 9 — `docs/benchmarks.md`) |
|---|---|---|
| Tối ưu dung lượng lưu trữ trên dữ liệu REES46 thật (6,4 triệu dòng/ngày) | 567,1 MB → **242,4 MB** (**−57,3%**) | _(đo tổng 7 tháng trên HDFS)_ |
| Chất lượng gợi ý ALS vs Baseline phổ biến (NDCG@10) | **0,162** vs 0,137 (**+18%**) | _(đo lại trên REES46 thật)_ |
| Strong scaling (7 tháng dữ liệu: 1 / 2 / 4 executor — `silver`, `gold_customers`, `ALS`) | — | _(điền số đo giây trên cụm k3s)_ |
| Weak scaling (1 tháng/1 exec · 2 tháng/2 exec · 4 tháng/4 exec) | — | _(điền số đo giây trên cụm k3s)_ |
| API Auto-scaling với Locust (`50 / 200 / 500` user đồng thời — p95 ms & số pod HPA) | — | _(điền số đo Locust trên cụm k3s)_ |

#### Key Takeaways
- Luôn hoạch định ngân sách RAM/CPU theo từng tầng (`ResourceQuota`) trước khi triển khai, vì một job Spark không giới hạn có thể chiếm sạch RAM của các pod storage cùng node.
- Mở rộng ngang chỉ hiệu quả cho tới điểm mà chi phí shuffle qua mạng lớn hơn phần tính toán được chia nhỏ — do đó tối ưu lưu trữ (Parquet sorted+Zstd) và loại bỏ shuffle (bucketing/broadcast) mang lại hiệu quả chi phí cao hơn việc chỉ mua thêm máy.
- Với ML ở quy mô lớn, luôn so sánh với baseline đơn giản trên **cùng tập đánh giá** để phát hiện sớm vấn đề về tín hiệu dữ liệu.
