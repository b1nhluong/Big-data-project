# Kịch bản demo ShopPulse

**Nếu chưa có bằng chứng k3s:** dùng bộ dữ liệu mẫu nhỏ để demo local theo [runbook](runbook.md). Ghi rõ “Spark local, file → Parquet”; không gọi đây là Kafka/HDFS hay minh chứng chịu lỗi. Trình bày riêng số dòng REES46 thật đã đo local và các hạng mục chờ thu trên cụm.

**Nếu đã có bằng chứng trên cụm thử** (hiện có [evidence/cluster-3nodes](evidence/cluster-3nodes/README.md), chạy 18–19/12/2026): mở đúng bundle của lần chạy, trình bày node/pod thật, nguồn CSV và checksum, batch completion, log replay và đếm Kafka/HDFS, bảng KPI theo phút đối chiếu. Chỉ dùng con số nằm trong bundle. Nếu chênh lệch hoặc có sự kiện trễ, nói rõ phạm vi thay vì đánh dấu đạt.

| Phút | Nội dung | Minh chứng |
|---|---|---|
| 0–2 | Bài toán và sơ đồ Lambda đích | Phân biệt phần đã kiểm thử và phần thiết kế. |
| 2–5 | Batch bronze → silver → gold, speed KPI phút | Chọn đúng profile, ghi nguồn dữ liệu và phiên bản đã chạy. |
| 5–8 | DQ, duplicate, event-time và đối soát | So từng khóa; không cộng mọi phiên bản cập nhật. |
| 8–10 | Chịu lỗi, giới hạn và công việc còn thiếu | Bốn bài đã chạy trong [chaos.md](chaos.md) và biểu đồ phục hồi [fig06](figures/fig06_chaos_recovery_k3s_vi.png). Không nêu số liệu tải API hay hiệu năng cụm vì chưa đo. |
