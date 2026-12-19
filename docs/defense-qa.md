# Câu hỏi phản biện thường gặp và gợi ý trả lời

> Phân biệt cơ chế thiết kế với nội dung đã nghiệm thu. Không trình bày bất kỳ thử nghiệm k3s nào là đã chạy khi chưa có log và số đo.

Mỗi thành viên phải trả lời được **tất cả** câu hỏi dưới đây, không chỉ phần của mình.

**1. Vì sao Lambda mà không phải Kappa?**
ALS, KMeans, đồ thị và time series bản chất là batch trên toàn lịch sử. Batch layer còn sửa sai cho speed layer: sự kiện trễ hơn watermark bị speed loại nhưng batch vẫn tính. Kafka giữ 7 ngày nên vẫn phát lại được kiểu Kappa khi cần. Xem ADR-0001.

**2. Exactly-once của nhóm dựa vào đâu? Bỏ một thành phần thì sao?**
Ba điều kiện: nguồn phát lại được (offset Kafka), checkpoint (offset + state, ghi WAL trên HDFS **trước** khi xử lý), sink idempotent (file sink có log, Cassandra upsert theo khoá, Redis ghi đè). Nếu sink không idempotent, ví dụ INSERT tự tăng id, thì một batch chạy lại sau sự cố sẽ ghi hai lần — chỉ còn at-least-once. Bằng chứng: test tích hợp local và bài kill driver trên cụm 3 máy. Driver bị tắt khi micro-batch 1 đã ghi offset nhưng chưa commit; driver mới lên sau 20 s trên máy khác, chạy lại đúng micro-batch đó, đối soát khớp 305/305 khóa (mục 3.4 báo cáo). Bài đó ghi ra Parquet ghi đè theo `batch_id`, chưa thử kill khi đang ghi Cassandra.

**3. Watermark 10 phút nghĩa là gì? Sự kiện trễ 11 phút thì sao?**
Watermark = thời gian sự kiện lớn nhất đã thấy − 10 phút. Cửa sổ có thời điểm kết thúc < watermark sẽ bị chốt và state bị xoá. Sự kiện trễ 11 phút thuộc cửa sổ đã chốt nên bị loại (đếm bằng metric `rows_dropped_by_watermark`) nhưng vẫn nằm trong bronze, và batch layer đêm đó tính lại đúng.

**4. Cassandra là AP hay CP?**
Tuỳ từng truy vấn. RF=3: ghi và đọc QUORUM (2+2 > 3) → luôn đọc thấy bản mới, nhưng bất khả dụng khi mất 2 node (CP). Đọc ONE → vẫn phục vụ khi chỉ còn 1 node nhưng có thể đọc bản cũ (AP). Trên cụm 3 máy có bật xác thực, mất 2/3 node thì ngay cả `ONE` cũng bị từ chối: Cassandra 4.1 đọc `system_auth` ở `LOCAL_QUORUM` để kiểm tra đăng nhập và quyền, nên lớp bảo mật luôn chọn C (`tests/chaos/cassandra_cap.sh`, mục 3.4 báo cáo). Muốn thấy `ONE` vẫn phục vụ phải hạ `auth_read_consistency_level`, nhóm không làm vì nới bảo mật.

**5. Vì sao key Kafka là `user_id`?**
Thứ tự chỉ được đảm bảo trong một partition. Cùng user thì cùng partition nên các sự kiện của một phiên đến đúng thứ tự. Đánh đổi: user hoạt động nhiều có thể làm partition lệch tải, và 6 partition giới hạn song song ở 6 task.

**6. Parquet cho lake nhưng Avro cho Kafka?**
Kafka truyền từng bản ghi nên cần định dạng dòng, gọn, có schema tiến hoá được (Avro). Phân tích đọc vài cột trên hàng triệu dòng nên cần định dạng cột có nén và min/max để bỏ qua dữ liệu (Parquet). Số đo: Parquet bằng 25% dung lượng CSV, quét nhanh hơn 3,1×.

**7. Broadcast join khi nào có hại?**
Khi bảng "nhỏ" không còn nhỏ: driver phải gom rồi gửi bản sao tới mọi executor → tràn bộ nhớ driver/executor và nghẽn mạng. Spark tự broadcast khi bảng < `autoBroadcastJoinThreshold` (mặc định 10 MB). Nhóm chỉ broadcast bảng chiều (sản phẩm, khuyến mãi); join sự kiện × user_features thì dùng bucketing.

**8. Bucketing khác partitioning thế nào?**
Partitioning chia thư mục theo giá trị cột có ít giá trị phân biệt (ngày) → bỏ qua thư mục (pruning). Bucketing băm cột có nhiều giá trị phân biệt (user_key) vào số file cố định → hai bảng cùng bucket join không cần shuffle (plan giảm từ 3 xuống 1 Exchange).

**9. MapReduce chậm hơn Spark vì sao? Sao số local lại ngược?**
MapReduce ghi kết quả trung gian xuống đĩa sau mỗi job, còn Spark giữ trong RAM và tối ưu cả DAG; khác biệt càng lớn với thuật toán lặp (PageRank). Local, dữ liệu nhỏ nên pipe Unix nhanh hơn vì Spark mất vài giây khởi động JVM. Kết quả thật phải đo trên cụm với dữ liệu lớn — đó cũng là một bài học.

**10. Làm sao biết mô hình gợi ý tốt?**
Chia theo thời gian (không chia ngẫu nhiên, để tránh dùng tương lai), đo NDCG@10/Precision@10 và so với baseline "phổ biến nhất" trên cùng tập user. Lần đầu ALS thua baseline, và nhóm tìm ra nguyên nhân là dữ liệu mẫu không có tín hiệu cá nhân hoá (lesson 08).

**11. `user_id` được bảo vệ thế nào?**
Từ silver trở đi chỉ còn `user_key = SHA-256(salt‖user_id)`. Salt nằm trong Secret, bronze/raw chỉ Spark đọc được (HDFS ACL). Kafka dùng SCRAM + ACL; Cassandra có role chỉ đọc cho dashboard; NetworkPolicy chặn truy cập từ namespace lạ.

**12. NameNode chết thì sao?**
HDFS không đọc/ghi được, đây là điểm chết đơn lẻ. Bản triển khai của nhóm có 1 NameNode vì giới hạn RAM. Giải pháp chuẩn là HA với 2 NameNode active/standby và Quorum Journal Nodes (slide 3.3), có nêu trong báo cáo. Metadata (fsimage + edit log) nằm trên PVC nên pod khởi động lại không mất dữ liệu.

**13. Dashboard này là ảnh tĩnh à?**
Không. Mỗi lần làm mới, Grafana truy vấn lại bảng `kpi_minute` trong Cassandra. Số đứng yên vì tập 5.000 sự kiện đã phát hết và stream đã dừng; có sự kiện mới thì Spark cập nhật Cassandra và dashboard đổi theo. Phát lại đúng tập cũ thì số không tăng, vì sự kiện trùng `event_id` hoặc đến sau watermark bị loại. Trên cụm 3 nơi, một micro-batch có state mất từ 164 đến 363 s, nên chưa phải gần thời gian thực. Lúc đó NameNode dùng khoảng 1 core còn Spark chỉ gửi 24–28 KB/s: nhiều khả năng Spark phải chờ từng thao tác file nhỏ trên HDFS qua relay, chứ không thiếu băng thông (mục 3.4 báo cáo).

**14. Tắt một broker Kafka thì sao? Nhóm đã thử chưa?**
Đã thử trên cụm 3 máy: `kill -9` broker 1 khi replayer đang gửi. Sau 9–16 s leader chuyển sang hai broker còn lại, sau 40 s broker 1 quay lại và đủ 3 bản sao. Gửi 5.000, nhận đúng 5.000. Ghi tiếp được vì `min.insync.replicas=2` vẫn thoả khi còn 2 broker; mất thêm một broker nữa thì Kafka từ chối ghi với `acks=all` thay vì nhận rồi có thể mất. Lần thử đầu không tính vì VM `k3s-win2` tự khởi động lại giữa bài, kéo theo cả replayer.
