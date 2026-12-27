# Bằng chứng chạy cụm k3s 3 máy (18–19/12/2026)

Log thu trên `k3s-mac` bằng `tee` trong lúc chạy theo `cluster-kit/GUIDE_01_MAC_SERVER.md`, rồi chép về bằng `multipass transfer`. Giờ trong log là UTC (giờ Việt Nam = UTC+7). Không có mật khẩu, token hay CSV gốc trong thư mục này. Giải thích kết quả: mục 3.4 của [báo cáo tiếng Việt](../../report/bao-cao.md) và mục 3.3 của [báo cáo tiếng Anh](../../report/report-en.md).

| Thư mục | Nội dung | Tệp chính |
|---|---|---|
| `cluster/` | Node, chart, image, log cài Kafka/HDFS/Spark Operator | `nodes.txt`, `charts.txt`, `images_arm64.txt`, `k8s_core.log`, `k8s_compute_fix.log`; ảnh chụp tối 19/12 sau khi bật lại cụm: `kubectl_nodes_pods.png`, `hdfs_ui_datanodes.png` |
| `smoke/` | Case 1: fixture, batch, replay, stream, đối soát | `smoke_rees46_5k.meta.txt`, `replayer.log`, `reconciliation_smoke.json` (lần đạt), `reconciliation_smoke_attempt1.json` (lần stream bị tắt sớm), `hdfs_fsck_smoke.txt` |
| `serving/` | Case 2: Cassandra 3 node, replay vào topic serving, tổng KPI | `cassandra_nodetool.txt`, `replayer_serving.log`, `cassandra_totals_node2.txt`, `cassandra_kpi_sample.txt` |
| `monitoring/` | 8C: Grafana đọc Cassandra | `helm_install.log`, `grafana_datasource_connected.png`, `grafana_kpi_minute.png`, `grafana_business_dashboard.png` (dashboard `dashboards/grafana/realtime-business.json`, chụp tối 19/12), `grafana_cluster_resources.png` (CPU/RAM theo namespace, không có stream đang chạy) |
| `chaos/` | Case 3: tắt DataNode, tắt 2/3 Cassandra (3 lần thử) | `chaos_datanode.log`, `chaos_cassandra_cap_attempt1.log`, `chaos_cassandra_cap_attempt2.log`, `chaos_cassandra_cap.log` |
| `chaos/` | Case 3: giết broker Kafka (tối 19/12) | `chaos_kafka_broker.log` và `chaos_kafka_replayer.log` (lần đạt); `chaos_kafka_broker_attempt1.log`, `chaos_kafka_replayer_attempt1.log`, `chaos_kafka_attempt1_win2_reboot.txt` (lần 1, VM win2 tự khởi động lại) |
| `chaos/` | Case 3: kill driver Spark (tối 19/12) | `chaos_spark_driver.log`, `reconciliation_chaos_driver.json`, `chaos_driver_1.log` (driver bị tắt), `chaos_driver_2.log` (driver mới), `chaos_driver_reconcile.log`; ảnh `spark_ui_executors_after_kill.png`, `spark_ui_streaming_after_kill.png`, `grafana_resources_during_chaos.png` (16:45–17:25 UTC); `prometheus_chaos_window.json` (CPU, mạng theo pod và cảnh báo trong cùng khoảng, truy vấn chỉ đọc ngày 20/12) |
| `config/` | Loạt thử ngày 27/12: shuffle 64/12, cửa sổ, executor, dữ liệu trùng và trễ | `README.md`, `late-wm10/`, `late-wm2/`, `replay_late.log` |
| `trending/` | Job trending ngày 28/12: ghi Cassandra và Redis, đối soát với CSV | `run.log`, `summary.txt`, `check.txt`, `check_explained.txt` (thêm số lần thêm giỏ, mua) |
| `KET_QUA_8C_CASE3.md` | Ghi chép kết quả 8C và Case 3 viết ngay sau khi chạy | |

Log DataNode và Cassandra được chạy bằng bản sao script đã sửa trong VM; bản sửa tương ứng đã đưa vào `tests/chaos/` của mã nộp nhưng chưa chạy lại nguyên vẹn. Log Kafka và Spark driver lần đạt do chính script trong `tests/chaos/` sinh ra.
