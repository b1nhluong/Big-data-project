# Kết quả chaos test (tuần 10)

> **Kế hoạch kiểm thử chịu lỗi, chưa có kết quả trên k3s.** Các ô kỳ vọng không phải bằng chứng. Chỉ thực hiện trên cụm lab được phép sau khi đường dữ liệu baseline đạt.


| # | Kịch bản | Script | Người | Kỳ vọng | Quan sát (điền) | Thời gian hồi phục | Mất/trùng |
|---|---|---|---|---|---|---|---|
| 1 | Tắt 1/3 broker Kafka khi replayer đang ghi | `tests/chaos/kill_kafka_broker.sh` | TV1 | Leader chuyển sang ISR khác; producer không lỗi; cảnh báo `KafkaUnderReplicatedPartitions` | | | |
| 2 | Kill driver `kpi-minute` | `tests/chaos/kill_streaming_driver.sh` | TV3 | Driver mới đọc checkpoint; đối soát 100% | | | |
| 3 | Tắt 1 DataNode | `tests/chaos/kill_datanode.sh` | TV2 | Phát hiện ~90 s; under-replicated nhưng 0 missing block; đọc vẫn chạy | | | |
| 4 | 2/3 node Cassandra dừng | `tests/chaos/cassandra_cap.sh` | TV5 | ONE thành công; QUORUM `Unavailable`; repair đồng bộ lại | | | |
| 5 | Rút mạng một laptop | (tắt Tailscale trên máy đó) | TV1 | Pod trên node đó chuyển sang node khác sau khoảng 5 phút; dữ liệu còn nhờ nhân bản | | | |

Mỗi dòng cần kèm ảnh chụp hoặc log. Video 3 phút gộp kịch bản 1 và 2 để dùng khi bảo vệ.
