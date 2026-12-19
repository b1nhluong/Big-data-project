# Kết quả bước 8C (Grafana) và Case 3 (Chaos) trên cụm 3 máy

Cụm: k3s v1.37.4+k3s1, gồm k3s-mac (control-plane, arm64), k3s-win1 và k3s-win2 (amd64). Ba máy ở ba nơi khác nhau, nối với nhau qua Tailscale relay (Mac↔win1 khoảng 250 ms, Mac↔win2 khoảng 50 ms). Ngày chạy: 2026-12-19, giờ UTC ghi trong log (giờ VN = UTC+7).

## 8C — Grafana đọc trực tiếp từ Cassandra: ĐẠT

- Cài `kube-prometheus-stack` 96.8.1 bằng `infra/k8s/monitoring/kube-prometheus-stack-values.yaml`. Datasource Cassandra (plugin `hadesarchitect-cassandra-datasource`) dùng tài khoản chỉ đọc `dashboard_reader`, consistency `ONE`.
- Bấm Test datasource: **Connected**.
- Dashboard `ShopPulse KPI`, panel *Views/minute - computers (Cassandra kpi_minute)*: đủ 32 điểm, từ 2019-11-01 00:00 đến 00:31 UTC. Số liệu khớp với `serving/cassandra_kpi_sample.txt`.
- Ảnh chụp nằm trong `monitoring/`.
- Sự cố đã xử lý:
  - Lúc đầu Grafana chạy trên win1. Kubernetes kiểm tra sức khoẻ (liveness probe) khi Grafana còn đang tải plugin qua relay, coi là chết và khởi động lại, lặp 8 lần. Cách sửa: chuyển Grafana sang k3s-mac và tăng `initialDelaySeconds` lên 240.
  - `kube-state-metrics` trên win1 gặp lỗi `TLS handshake timeout` khi gọi API server qua relay. Cách sửa: chuyển sang k3s-mac.
- Sự cố ổ đĩa:
  - k3s-mac lên 86% (`FreeDiskSpaceFailed`), k3s tự xoá image không dùng nên mất image `shoppulse/spark` và `shoppulse/replayer`. Đã nạp lại và gắn nhãn `io.cri-containerd.pinned=pinned` cho `shoppulse/*` trên cả 3 node.
  - Sau khi cài Grafana, ổ lên 87%. Đã sao lưu image arm64 ra ngoài VM, rồi xoá bản Docker trùng và thư mục `~/hmirror`. Ổ còn 64%.

## Case 3.1 — Tắt 1/3 HDFS DataNode: ĐẠT

Log: `chaos/chaos_datanode.log`.

| Giai đoạn | Kết quả |
|---|---|
| Sự cố | `scale statefulset hdfs-datanode 3 -> 2` (tắt DataNode trên win2, 10.42.3.23). Liên lạc lần cuối: 17:59:25Z |
| Khi thiếu node | `Live datanodes (2)`, `Dead datanodes (1)`. Có 1110 block thiếu bản sao (under-replicated) nhưng **Missing blocks: 0**. `fsck /shoppulse/lake-smoke/silver` cho kết quả **HEALTHY** |
| Đọc khi thiếu node | `hdfs dfs -count /shoppulse/lake-smoke/silver/events`: 1 file, 413 KB, đọc bình thường |
| Phục hồi | Lúc 18:42:38Z scale lại 3. NameNode thấy đủ 3 DataNode sau **48 s**. Sau 90 s: **Under replicated 0**, Missing 0, HEALTHY |

Ghi chú về script `tests/chaos/kill_datanode.sh`:
- Script đọc `/shoppulse/lake/silver`, nhưng silver chỉ có trong `/shoppulse/lake-smoke`. Đã chạy một bản sao có sửa đường dẫn.
- Script có lỗi: vòng `until … | grep -q …` chạy dưới `set -o pipefail` không bao giờ dừng. `grep -q` thoát sớm, lệnh `kubectl exec` phía trước bị SIGPIPE, cả pipeline trả mã lỗi. Kết quả là script kẹt dù NameNode đã thấy DataNode chết.
- Vì vậy các bước còn lại được chạy tay và ghi vào cùng log. Thời gian NameNode phát hiện DataNode chết không đo được. Log ghi lại thời điểm "Last contact" để thay thế.

## Case 3.2 — Cassandra CAP (RF = 3): KẾT QUẢ KHÁC KỲ VỌNG, đã giải thích nguyên nhân

Kỳ vọng của `tests/chaos/cassandra_cap.sh`: tắt 2/3 node, khi đó `CONSISTENCY ONE` vẫn đọc và ghi được (hệ chọn A), còn `CONSISTENCY QUORUM` báo `Unavailable` (hệ chọn C).

| Lần | Log | Cách làm | Kết quả |
|---|---|---|---|
| 1 | `chaos_cassandra_cap_attempt1.log` | Script gốc dùng `nodetool stopdaemon`. Tài khoản đổi từ `cassandra` sang `shoppulse_writer` | Kubernetes khởi động lại container ngay. Sau 15 s chỉ 1 node `DN`, nên `QUORUM` vẫn đọc được. **Không chứng minh được gì** |
| 2 | `chaos_cassandra_cap_attempt2.log` | `scale statefulset cassandra 3 -> 1`, đợi đến khi có 2 node `DN` (21 s) | Không mở được phiên `cqlsh` mới: `Unable to perform authentication: Cannot achieve consistency level LOCAL_QUORUM`. Phục hồi đủ 3 `UN` sau 252 s. Repair OK. `ALL` đọc ra `cap-test2 = 0.1` (lần ghi 0.9 chưa từng chạy được) |
| 3 | `chaos_cassandra_cap.log` | Mở phiên `cqlsh` khi đủ 3 node, rồi mới tắt 2/3 node (2 `DN` sau 26 s) | Phiên còn mở nhưng mọi câu lệnh đều bị chặn: `Unauthorized … Unable to perform authorization of super-user permission: Cannot achieve consistency level LOCAL_QUORUM`. Thử đăng nhập mới cũng lỗi `LOCAL_QUORUM`. Cụm phục hồi đủ 3 `UN`, repair OK. `ALL` đọc ra `cap-test3 = 0.1` (lần ghi 0.9 bị chặn). Kết thúc lúc 20:02:20Z |

**Nguyên nhân**

- Cassandra 4.1 đọc dữ liệu xác thực và phân quyền (`system_auth`, ở đây RF = 3) với `auth_read_consistency_level`. Giá trị mặc định là `LOCAL_QUORUM`.
- Thông tin quyền chỉ được lưu đệm 2 s (`roles_validity`, `permissions_validity`), nên **mỗi câu lệnh** đều phải đọc lại `system_auth` ở mức `LOCAL_QUORUM`.
- Khi chỉ còn 1/3 node, cả việc đăng nhập lẫn kiểm tra quyền đều thất bại. Câu lệnh bị chặn **trước** khi Cassandra xét đến consistency level của dữ liệu.

**Kết luận**

- Trên cụm có bật `PasswordAuthenticator` và `CassandraAuthorizer`, **lớp bảo mật luôn chọn C**. Khi mất 2/3 node, người dùng có đăng nhập không làm được gì, kể cả với `CONSISTENCY ONE`. Mức `ONE` cho dữ liệu (chọn A) chỉ có tác dụng khi lớp xác thực còn đủ quorum.
- Sau mỗi lần thử, cụm tự phục hồi đủ 3 node. `nodetool repair` chạy thành công, và đọc với `CONSISTENCY ALL` cho kết quả nhất quán trên cả 3 bản sao. Không mất dữ liệu.
- Để thấy đúng kịch bản "ONE thành công, QUORUM thất bại", phải đặt `auth_read_consistency_level: LOCAL_ONE` rồi khởi động lại lần lượt từng node. Cấu hình này **chỉ nên dùng cho demo**, vì Cassandra có thể dùng mật khẩu hoặc quyền đã cũ. Nhóm quyết định không thay đổi cấu hình bảo mật.

## Bổ sung tối 19/12/2026

Lúc viết ghi chép này, `kill_kafka_broker.sh` và `kill_streaming_driver.sh` chưa chạy. Cả hai đã chạy và đạt tối 19/12/2026, xem `chaos/chaos_kafka_broker.log`, `chaos/chaos_spark_driver.log` và bảng trong [docs/chaos.md](../../chaos.md).

Kiểm tra ngày 20/12/2026: cụm chỉ có các luật mặc định của kube-prometheus-stack. `prometheus-rules.yaml` và `podmonitors.yaml` của nhóm chưa được `apply`, vì lúc cài chỉ chạy lệnh Helm chứ không chạy `make k8s-monitoring`. Do đó hai bài trên không có cảnh báo nào về broker hay streaming.
