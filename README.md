# ShopPulse — Phân tích hành vi khách hàng và gợi ý sản phẩm

Bài tập lớn IT4931, nhóm 5 người. Bản này hợp nhất mã thiết kế đầy đủ với bản vá A+B và giữ lịch sử Git gốc của nhóm. Phần mã khởi đầu có hỗ trợ AI; kết quả nộp phải chỉ rõ nguồn, môi trường và giới hạn.

## Phạm vi và bằng chứng

- Mã triển khai gồm CSV / Kafka, Spark batch và streaming, HDFS, Cassandra / Redis, Trino, API, MLlib / GraphFrames, MapReduce, giám sát và Airflow. Có mã/manifest **không đồng nghĩa** đã chạy thành công trên cụm.
- Kết quả chạy thật trên cụm k3s 3 máy (fixture 5.000 sự kiện, 18–19/12/2026): [bằng chứng](docs/evidence/cluster-3nodes/README.md), [bốn bài chịu lỗi](docs/chaos.md) và mục 3.4 [báo cáo](docs/report/bao-cao.md). Chưa chạy full dataset, Trino, API và ML trên cụm.
- Số liệu nhóm đo bằng CSV REES46 thật trên máy local nằm ở [EDA](docs/eda.md) và hai JSON [CSV/Parquet](benchmarks/results/csv_to_parquet.json), [Silver](benchmarks/results/silver_dq.json). Bằng chứng mẫu tham khảo không thay số liệu nhóm hoặc số đo trên cụm.
- Smoke local mặc định chỉ chạy luồng nhỏ CSV → Parquet → Silver → KPI và hai Spark streaming đọc JSON; không gọi Kafka/HDFS thật. Các pha cụm và phần cần đo riêng ở [runbook](docs/runbook.md).

## Chạy thử an toàn

Chuẩn bị Python 3.11, Java 17 và venv với requirements-dev.txt. Trên Mac có thể đặt JAVA_HOME trỏ tới Homebrew OpenJDK 17.

    make render-smoke PY=.venv/bin/python
    make local-pipeline PY=.venv/bin/python EVENTS=250

Runner tạo scratch mới, in vị trí bằng SHOPPULSE_A_OUTPUT và không chạm CSV, kết quả đã lưu hoặc checkpoint cũ. Không dùng một lake/checkpoint/topic từ phiên khác cho đối soát mới.

## Tài liệu và bàn giao

- [Báo cáo kỹ thuật](docs/report/bao-cao.md), [PDF VI/EN](report_final/) và [runbook](docs/runbook.md).
- [Kế hoạch nhóm](docs/plan.md) và [quyết định kiến trúc](docs/adr/).
- Kiểm local và xem lịch sử/diff trước khi đóng mốc. Không đưa .venv, CSV gốc, Secret, log lộ dữ liệu hay artifact tạm vào bản nộp.
