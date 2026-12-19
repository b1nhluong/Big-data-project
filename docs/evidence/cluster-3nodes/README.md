# Bằng chứng chạy cụm k3s 3 máy (18–19/12/2026)

Log thu trên `k3s-mac` bằng `tee` trong lúc chạy theo `cluster-kit/GUIDE_01_MAC_SERVER.md`, rồi chép về bằng `multipass transfer`. Giờ trong log là UTC (giờ Việt Nam = UTC+7). Không có mật khẩu, token hay CSV gốc trong thư mục này. Giải thích kết quả: mục 3.4 của [báo cáo tiếng Việt](../../report/bao-cao.md) và mục 3.3 của [báo cáo tiếng Anh](../../report/report-en.md).

| Thư mục | Nội dung | Tệp chính |
|---|---|---|
| `cluster/` | Node, chart, image, log cài Kafka/HDFS/Spark Operator | `nodes.txt`, `charts.txt`, `images_arm64.txt`, `k8s_core.log`, `k8s_compute_fix.log`; ảnh chụp tối 19/12 sau khi bật lại cụm: `kubectl_nodes_pods.png`, `hdfs_ui_datanodes.png` |
| `smoke/` | Case 1: fixture, batch, replay, stream, đối soát | `smoke_rees46_5k.meta.txt`, `replayer.log`, `reconciliation_smoke.json` (lần đạt), `reconciliation_smoke_attempt1.json` (lần stream bị tắt sớm), `hdfs_fsck_smoke.txt` |
| `serving/` | Case 2: Cassandra 3 node, replay vào topic serving, tổng KPI | `cassandra_nodetool.txt`, `replayer_serving.log`, `cassandra_totals_node2.txt`, `cassandra_kpi_sample.txt` |
| `monitoring/` | 8C: Grafana đọc Cassandra | `helm_install.log`, `grafana_datasource_connected.png`, `grafana_kpi_minute.png`, `grafana_business_dashboard.png` (dashboard `dashboards/grafana/realtime-business.json`, chụp tối 19/12), `grafana_cluster_resources.png` (CPU/RAM theo namespace, không có stream đang chạy) |
| `chaos/` | Case 3: tắt DataNode, tắt 2/3 Cassandra (3 lần thử) | `chaos_datanode.log`, `chaos_cassandra_cap_attempt1.log`, `chaos_cassandra_cap_attempt2.log`, `chaos_cassandra_cap.log` |
| `KET_QUA_8C_CASE3.md` | Ghi chép kết quả 8C và Case 3 viết ngay sau khi chạy | |

Một số log chaos được chạy bằng bản sao script đã sửa trong VM; bản sửa tương ứng đã đưa vào `tests/chaos/` của mã nộp nhưng chưa chạy lại nguyên vẹn.
