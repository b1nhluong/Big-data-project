# Mẫu thu benchmark k3s — chưa chạy

Số đo **local** được sinh tự động trong [results.md](results.md). Các bảng dưới là mẫu trống cho phép đo **trên cụm với dữ liệu thật**, chưa có kết quả. Không chạy benchmark tải trước khi smoke dữ liệu thật đạt và có phạm vi cụm thử được duyệt. Mỗi thí nghiệm ghi rõ: cấu hình cụm, kích thước dữ liệu, số lần lặp và giá trị median.

**Cấu hình cụm:** (điền: số node, CPU/RAM mỗi node, phiên bản) · **Dữ liệu:** (điền: số tháng, số dòng, GB)

## 1. Kafka — acks và thông lượng (TV1)
```bash
kubectl -n kafka exec -it shoppulse-dual-role-0 -- /opt/kafka/bin/kafka-producer-perf-test.sh \
  --topic shoppulse.events --num-records 2000000 --record-size 300 --throughput -1 \
  --producer.config /tmp/admin.properties --producer-props acks=<0|1|all> linger.ms=20 batch.size=256000
```
| acks | bản ghi/giây | MB/giây | p99 latency (ms) | Mất dữ liệu khi tắt leader? |
|---|---|---|---|---|
| 0 | | | | |
| 1 | | | | |
| all | | | | |

## 2. Định dạng file trên HDFS (TV1) — `make spark-batch JOB=format SCRIPT=batch/format_benchmark.py ARGS=`
| Định dạng | GB | Ghi (s) | Quét (s) | Truy vấn 2 cột (s) |
|---|---|---|---|---|

## 3. Strong / weak scaling batch (TV2) — xem lesson 08

## 4. Tối ưu join / cache / AQE trên dữ liệu thật (TV2) — quy trình benchmark sau khi nghiệm thu smoke

## 5. Streaming (TV3)
| Trigger | Độ trễ end-to-end p50/p95 (s) | Thông lượng tối đa ổn định (sự kiện/giây) | Lag sau 10 phút |
|---|---|---|---|
| 5 s | | | |
| 10 s | | | |
| 30 s | | | |

Độ trễ end-to-end = `updated_at` (Cassandra) − `ingest_ts` (replayer).

## 6. API (TV4) — `locust -f benchmarks/locustfile.py`
| Người dùng đồng thời | RPS | p50 (ms) | p95 (ms) | Số pod (HPA) |
|---|---|---|---|---|
