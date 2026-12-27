# Đổi config trong luồng và chạy lại trên cụm 3 máy (27/12/2026)

Giờ trong log là UTC (chạy từ 19:57 ngày 26/12 đến 21:05 UTC, tức rạng sáng 27/12 giờ Việt Nam). Dữ liệu: fixture 5.000 sự kiện REES46.
Mỗi bài Spark dùng lake và checkpoint mới dưới `/shoppulse/config-test`, đọc topic `shoppulse.smoke.events`; không ghi Cassandra, không dùng topic chaos.
Chạy bằng `tests/config/run_config.sh`, đối chiếu từng khóa với silver của batch bằng `tests/config/check_output.py`.

Khác các lần chạy ngày 18–19/12: mọi pod Spark được ghim vào `k3s-win2` (cùng máy với NameNode) và dùng trigger `availableNow`, nên **không so trực tiếp** thời gian với các lần đó.

## Spark

| Thư mục | Config đổi | Thời gian các batch có dữ liệu (s) | Tổng (s) | Loại vì trễ | Lượt xem | Khớp batch |
|---|---|---|---|---|---|---|
| `p64` | Mốc: shuffle 64, 2 executor, 2.500 sự kiện/batch, cửa sổ 1 phút | 275 · 144 | 690 | 0 | 4.894 | 305/305 |
| `p12` | shuffle 64 → 12 | 151 · 58 | 419 | 0 | 4.894 | 305/305 |
| `w5` | cửa sổ 1 → 5 phút (shuffle 12) | 163 · 58 | 421 | 0 | 4.894 | 76/76 (7 cửa sổ) |
| `m1000` | 2.500 → 1.000 sự kiện/batch (shuffle 12) | 151 · 58 · 42 · 40 · 38 | 522 | 0 | 4.894 | 305/305 |
| `e1` | 2 → 1 executor (shuffle 12) | 160 · 63 | 431 | 0 | 4.894 | 305/305 |
| `late-wm10` | 10% sự kiện trễ, 5% trùng; watermark 10 phút; 1.000 sự kiện/batch | 293 · 46 · 39 · 34 · 28 · 26 | 656 | 1 | 4.893 | 304/305 |
| `late-wm2` | Cùng dữ liệu, watermark 2 phút | 147 · 47 · 36 · 35 · 29 · 27 | 501 | 128 | 4.767 | 233/305 |

Thời gian batch tính từ `số dòng / proc/s` trong log driver, làm tròn; bỏ qua batch cuối chỉ có 0–8 dòng. "Tổng" tính từ lúc gửi job, gồm khoảng 2,5–3 phút khởi động.

Bài trễ/trùng gửi 5.222 bản ghi: 222 bản trùng, 504 bản trễ, trong đó 174 bản trễ hơn 600 giây (`replay_late.log`).
Watermark 10 phút chỉ loại 1 bản vì Spark cập nhật watermark sau mỗi micro-batch, không phải sau từng sự kiện. Với watermark 2 phút, 128 bản bị loại gồm 127 lượt xem và 1 lượt thêm giỏ; doanh thu không đổi (21.613,68) vì không có lượt mua nào bị loại. Batch layer vẫn tính đủ các sự kiện này.

## Kafka và HDFS

- `kafka_partitions_retention.txt`: 3 → 6 partition (dữ liệu cũ nằm yên, bản ghi mới chia ra 6 partition), giảm 6 → 3 bị từ chối, `retention.ms` 7 ngày → 1 giờ không cần khởi động lại broker.
- `hdfs_replication.txt`: đổi RF 3 → 2 → 3 trên một file; block còn 2 rồi đủ lại 3 bản sao, `fsck` luôn HEALTHY.

## Giới hạn

- Mỗi cấu hình chạy **một lần**. Batch đầu của `late-wm10` (293 s) chậm gần gấp đôi các bài tương tự dù cùng shuffle 12, nên chênh lệch nhỏ (ví dụ 419 và 431 s) không có ý nghĩa.
- Ảnh trong `screenshots/`: Spark UI chụp trước khi job kết thúc nên có thể thiếu batch cuối.
