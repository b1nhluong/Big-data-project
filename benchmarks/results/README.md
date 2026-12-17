# Nguồn số đo

- `csv_to_parquet.json` và `silver_dq.json`: số đã lưu của nhóm trên REES46 thật tháng 10–11/2019, chạy local bằng mã lịch sử. Không ghi đè bằng lượt thử dữ liệu mẫu.
- `bronze_layout.json`: thí nghiệm riêng với dữ liệu thật local ngày 17/11/2019.
- `silver_promo_validation_local.json`: tổng hợp phép chạy local mới với hai ngày sự kiện thật + lịch khuyến mãi mô phỏng để kiểm lỗi ghép toàn sàn.
- `ml_product_graph_graphframes_local.json`: GraphFrames 0.12.2 chạy thật trên fixture tổng hợp local ở bản kiểm tra hiện hành; `ml_product_graph.json` là đo native local lịch sử riêng, không dùng để so hiệu năng hai engine.
- Các JSON còn lại được giữ làm minh họa kỹ thuật local lịch sử; chúng không phải số đo trên cụm hay một lần chạy đồng nhất.
- Kết quả k3s sẽ đi vào bundle riêng theo run ID và checksum. Chưa có bundle k3s tại thời điểm khóa bản chuẩn bị.
