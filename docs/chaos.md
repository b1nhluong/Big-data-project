# Kết quả chaos test

> Kịch bản 3 và 4 chạy trên cụm k3s 3 máy ngày 18/12/2026 (UTC), kịch bản 1 và 2 ngày 19/12/2026, sau khi smoke baseline đạt; log trong [evidence/cluster-3nodes/chaos](evidence/cluster-3nodes/README.md), giải thích chi tiết ở mục 3.4 [báo cáo](report/bao-cao.md). Kịch bản 5 chưa chạy: ô kỳ vọng không phải bằng chứng.


| # | Kịch bản | Script | Người | Kỳ vọng | Quan sát (điền) | Thời gian hồi phục | Mất/trùng |
|---|---|---|---|---|---|---|---|
| 1 | Tắt 1/3 broker Kafka khi replayer đang ghi | `tests/chaos/kill_kafka_broker.sh` | TV1 | Leader chuyển sang ISR khác; producer không lỗi; cảnh báo `KafkaUnderReplicatedPartitions` | Leader rời broker 1 trong 9–16 s, ISR còn 2/3 trên cả 6 partition; producer 0 lỗi. Không có cảnh báo vì bộ luật trong `infra/k8s/monitoring/` chưa được cài lên cụm. Lần 1 không kết luận được vì VM `k3s-win2` tự khởi động lại giữa bài | Broker chạy lại và đủ 3 ISR sau 40 s | Gửi 5.000, Kafka nhận 5.000: 0 mất, 0 trùng |
| 2 | Kill driver `kpi-minute` | `tests/chaos/kill_streaming_driver.sh` | TV3 | Driver mới đọc checkpoint; đối soát 100% | Kill lúc có `offsets/1`, chưa có `commits/1`. Driver mới chạy trên máy khác (`k3s-win1`), chạy lại đúng micro-batch 1 | Driver mới sau 20 s; micro-batch dở dang commit sau 463 s (khoảng 96 s khởi động lại, 363 s xử lý) | Khớp 305/305 khóa, doanh thu lệch 0 |
| 3 | Tắt 1 DataNode | `tests/chaos/kill_datanode.sh` | TV2 | Phát hiện ~90 s; under-replicated nhưng 0 missing block; đọc vẫn chạy | 1.110 block under-replicated, 0 missing, `fsck` silver HEALTHY, đọc `silver/events` được. Thời gian phát hiện không đo được (script cũ treo vì `grep -q` + `pipefail`, đã sửa) | Đủ 3 DataNode sau 48 s; kiểm tra lại 90 s sau đó: under-replicated bằng 0 | 0 mất |
| 4 | 2/3 node Cassandra dừng | `tests/chaos/cassandra_cap.sh` | TV5 | ONE thành công; QUORUM `Unavailable`; repair đồng bộ lại | Khác kỳ vọng: mất quorum thì lớp xác thực (`system_auth`, `auth_read_consistency_level` = `LOCAL_QUORUM`) chặn cả đăng nhập mới lẫn mọi câu lệnh, kể cả `ONE`. Bản `stopdaemon` cũ không tắt được node (container tự khởi động lại), script đã chuyển sang scale StatefulSet | Lần 2: đủ 3 node `UN` sau 252 s tính từ lúc sự cố (gồm 90 s cố ý giữ trạng thái lỗi); `repair` thành công cả 3 lần | Đọc `ALL` trả đúng giá trị ghi `QUORUM` lúc đủ node; không mất dữ liệu |
| 5 | Rút mạng một laptop | (tắt Tailscale trên máy đó) | TV1 | Pod trên node đó chuyển sang node khác sau khoảng 5 phút; dữ liệu còn nhờ nhân bản | | | |

Biểu đồ diễn biến của kịch bản 1 và 2: [fig06](figures/fig06_chaos_recovery_k3s_vi.png). CPU và mạng theo từng pod trong lúc thử: [prometheus_chaos_window.json](evidence/cluster-3nodes/chaos/prometheus_chaos_window.json).

Mỗi dòng cần kèm ảnh chụp hoặc log. Video 3 phút gộp kịch bản 1 và 2 để dùng khi bảo vệ.
