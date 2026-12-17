# Kết quả kỹ thuật local lịch sử

> Các bảng là số đo thử nghiệm lịch sử, có thể khác nhau về ngày chạy và mã nguồn. Phần 4b là ngoại lệ: dùng một ngày REES46 thật nhưng vẫn chạy local. Số đo hai tháng REES46 thật xem các JSON đã lưu và [báo cáo](report/bao-cao.md#33-rees46-thật-local-10112019). Chưa có số k3s; các bảng local không được gọi là kết quả cụm thật.

## 1. Chất lượng dữ liệu (bronze → silver) · tổng hợp local

| Chỉ số | Giá trị |
|---|---|
| Dòng vào | 300900 |
| Dòng ra | 299620 |
| Trùng lặp đã loại (gồm phần chồng lấn lịch sử ∪ stream) | 1262 |
| Theo luật DQ | {'valid': 300882, 'zero_price_purchase': 18} |
| % thiếu brand | 17.31 |
| % danh mục unknown | 31.94 |
| % sự kiện trong khung khuyến mãi | 6.56 |

## 2. Đối soát Lambda (speed vs batch) · tổng hợp local

Khoảng thời gian: 2019-10-01 00:11:00 → 2019-10-06 06:48:00

|  | Batch | Speed | Khớp |
|---|---|---|---|
| Lượt xem | 52600 | 52600 | 100.0% |
| Đơn mua | 2228 | 2228 | 100.0% |
| Doanh thu | 297991.95 | 297991.95 | sai số 0.0% |

## 3. Tối ưu Spark (299,620 dòng, median của 3 lần) · tổng hợp local

| Thí nghiệm | Biến thể | Thời gian (s) | Ghi chú plan |
|---|---|---|---|
| udf | python_udf | 1.331 |  |
| udf | pandas_udf | 0.689 |  |
| udf | native_expr | 0.263 |  |
| join | sort_merge | 1.12 | join=SortMergeJoin, exchanges=3 |
| join | broadcast | 0.496 | join=BroadcastHashJoin, exchanges=2 |
| join | bucketed | 0.537 | join=SortMergeJoin, exchanges=1 |
| multi_join | naive_smj | 0.116 | join=SortMergeJoin, exchanges=5 |
| multi_join | pruned_broadcast | 0.096 | join=BroadcastHashJoin, exchanges=3 |
| multi_join | cbo_reorder | 0.1 | join=BroadcastHashJoin, exchanges=3 |
| pruning | partitioned | 0.156 | partition_filters=True |
| pruning | unpartitioned | 0.2 |  |
| cache | none | 0.684 |  |
| cache | MEMORY_ONLY | 0.383 |  |
| cache | MEMORY_AND_DISK | 0.349 |  |
| cache | DISK_ONLY | 0.343 |  |
| skew | aqe_off | 0.94 |  |
| skew | aqe_skew_join | 0.943 |  |
| skew | manual_salting | 1.116 | join=SortMergeJoin, exchanges=3 |
| aqe | aqe_off | 1.048 |  |
| aqe | aqe_on | 0.266 |  |

Execution plan đầy đủ: `docs/plans/*.txt`.

## 4. Định dạng lưu trữ (299,620 dòng) · tổng hợp local

| Định dạng | MB | so với CSV | Ghi (s) | Quét toàn bộ (s) | Truy vấn 2 cột (s) |
|---|---|---|---|---|---|
| csv | 82.47 | 1.0 | 2.19 | 2.63 | 1.54 |
| json | 146.72 | 1.779 | 1.76 | 3.22 | 1.07 |
| parquet_snappy | 20.32 | 0.246 | 2.88 | 0.84 | 0.47 |
| parquet_gzip | 13.99 | 0.17 | 2.27 | 0.76 | 0.32 |
| orc_zlib | 13.39 | 0.162 | 2.64 | 0.83 | 0.33 |

### 4b. Tối ưu bố cục Parquet trên dữ liệu REES46 thật (6,395,377 dòng, ngày 2019-11-17)

| Biến thể | Codec | MB | so với baseline | Bytes/dòng | Query session (s) | Lookup user (s) |
|---|---|---|---|---|---|---|
| baseline_random | snappy | 567.1 | 1.0 | 88.7 | 1.416 | 0.062 |
| sorted | snappy | 404.1 | 0.713 | 63.2 | 0.656 | 0.043 |
| sorted_binary_id | snappy | 291.7 | 0.514 | 45.6 | 0.583 | 0.035 |
| sorted_zstd | zstd | 242.4 | 0.427 | 37.9 | 0.647 | 0.033 |

## 5. MapReduce vs Spark (cặp sản phẩm xem cùng phiên) · tổng hợp local

|  | MapReduce | Spark |
|---|---|---|
| Thời gian (s) | 3.88 | 10.861 |
| Số cặp | 98700 | 98700 |

Số cặp lệch giữa hai cách: **0**.

## 6. RDD vs DataFrame · tổng hợp local

RDD 4.19 s, DataFrame 1.403 s (nhanh hơn 2.99×), kết quả khớp: True.

## 7. Dự đoán mua (Spark ML Pipeline) · tổng hợp local

| Mô hình | AUC-ROC | AUC-PR | Precision | Recall |
|---|---|---|---|---|
| logreg | 0.9183 | 0.6649 | 0.6214 | 0.9994 |
| gbt | 0.9294 | 0.7382 | 0.623 | 0.9906 |

Mô hình được chọn: **gbt**. Tỉ lệ phiên có mua: 0.2334.

## 8. Gợi ý sản phẩm ALS (k = 10) · tổng hợp local

| Phương pháp | Precision@10 | NDCG@10 | MAP@10 | Recall@10 |
|---|---|---|---|---|
| als | 0.0759 | 0.1247 | 0.0732 | 0.12 |
| als_new_items_only | 0.0944 | 0.162 | 0.1028 | 0.146 |
| popularity_baseline | 0.0786 | 0.1374 | 0.0759 | 0.1317 |

## 9. Phân khúc KMeans · tổng hợp local

Silhouette theo k: {'3': 0.5269, '4': 0.5126, '5': 0.5004, '6': 0.5274, '7': 0.4604} → chọn k = 6.

| cluster | customers | avg_recency_days | avg_frequency | avg_monetary | dominant_rule_segment |
|---|---|---|---|---|---|
| 0 | 900 | 12.9 | 2.31 | 391.1 | loyal |
| 1 | 1357 | 18.0 | 1.0 | 294.74 | cant_lose |
| 2 | 1342 | 17.9 | 1.03 | 45.12 | hibernating |
| 3 | 189 | 3.0 | 8.66 | 1653.59 | champions |
| 4 | 525 | 1.7 | 2.32 | 455.92 | champions |
| 5 | 682 | 2.3 | 1.09 | 106.86 | new_customers |

## 10. Đồ thị sản phẩm · tổng hợp local

4786 đỉnh, 51215 cạnh, engine = native, PageRank 11.535 s.

## 11. Chuỗi thời gian · tổng hợp local

WAPE backtest 7 ngày: Holt+mùa vụ 0.7166, naive mùa vụ 0.9689; số ngày bất thường: 14.

## 12. Thống kê · tổng hợp local

Chi-square khung giờ × mua: χ² = 3.981, p = 0.2635 → không đủ bằng chứng bác bỏ H0.

Tương quan Spearman với nhãn mua: {'n_views': 0.3505, 'n_carts': 0.6358, 'n_products': 0.3581, 'duration_s': 0.3776, 'avg_view_price': 0.0689}
