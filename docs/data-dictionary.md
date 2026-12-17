# Từ điển dữ liệu

Sinh từ schema Parquet thực tế của lake (kiểu theo Arrow/Parquet). Cột `hour_0..23` của heatmap được lược bớt.

## silver.events

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_id` | string | SHA-1 của (thời gian|loại|sản phẩm|user|phiên) — khoá khử trùng |
| `event_ts` | timestamp[ns] | Thời điểm sự kiện (UTC) |
| `event_hour` | int32 | Giờ 0–23 |
| `event_dow` | int32 | Thứ: 1=CN … 7=T7 |
| `event_type` | string | view / cart / remove_from_cart / purchase |
| `product_id` | int64 | Mã sản phẩm |
| `category_id` | int64 | Mã danh mục |
| `category_code` | string | Danh mục gốc, ví dụ electronics.smartphone |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `cat_l2` | string | Danh mục cấp 2 |
| `cat_l3` | string | Danh mục cấp 3 |
| `brand` | string | Thương hiệu (chữ thường) |
| `price` | double | Giá (USD) |
| `price_bucket` | string | Khoảng giá |
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `user_session` | string | Mã phiên gốc |
| `promo_campaign_id` | int32 | Chiến dịch khuyến mãi đang chạy |
| `discount_pct` | int32 | % giảm |
| `source` | string | history / stream |
| `event_date` | string | Ngày (partition) |

## silver.dim_product

| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_id` | int64 | Mã sản phẩm |
| `category_id` | int64 | Mã danh mục |
| `category_code` | string | Danh mục gốc, ví dụ electronics.smartphone |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `cat_l2` | string | Danh mục cấp 2 |
| `cat_l3` | string | Danh mục cấp 3 |
| `brand` | string | Thương hiệu (chữ thường) |
| `last_price` | double |  |
| `first_seen` | timestamp[ns] |  |
| `last_seen` | timestamp[ns] |  |
| `median_price` | double |  |
| `n_events` | int64 |  |

## silver.dim_user

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `first_seen` | timestamp[ns] |  |
| `user_idx` | int64 |  |

## silver.dim_promotion

| Cột | Kiểu | Mô tả |
|---|---|---|
| `campaign_id` | int32 |  |
| `name` | string |  |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `start_ts` | timestamp[ns] |  |
| `end_ts` | timestamp[ns] |  |
| `discount_pct` | int32 | % giảm |

## gold.daily_kpis

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `views` | int64 | Số lượt xem |
| `carts` | int64 | Số lượt thêm giỏ |
| `removes` | int64 |  |
| `purchases` | int64 | Số lượt mua |
| `revenue` | double | Doanh thu |
| `buyers` | int64 |  |
| `orders` | int64 | Số đơn (phiên có mua, xấp xỉ) |
| `visitors` | int64 |  |
| `cart_rate` | double | carts / views |
| `conversion_rate` | double | purchases / views |
| `aov` | double | Giá trị trung bình đơn |
| `event_date` | string | Ngày (partition) |

## gold.funnel_matrix

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `view` | int64 |  |
| `cart` | int64 |  |
| `remove_from_cart` | int64 |  |
| `purchase` | int64 |  |
| `view_to_cart` | double |  |
| `cart_to_purchase` | double |  |
| `view_to_purchase` | double |  |

## gold.funnel_long

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `stage` | string |  |
| `events` | int64 |  |

## gold.hourly_heatmap

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_dow` | int32 | Thứ: 1=CN … 7=T7 |
| `0` | int64 |  |
| `1` | int64 |  |

## gold.promo_effect

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `on_promo` | bool |  |
| `views` | int64 | Số lượt xem |
| `carts` | int64 | Số lượt thêm giỏ |
| `removes` | int64 |  |
| `purchases` | int64 | Số lượt mua |
| `revenue` | double | Doanh thu |
| `buyers` | int64 |  |
| `orders` | int64 | Số đơn (phiên có mua, xấp xỉ) |
| `visitors` | int64 |  |
| `cart_rate` | double | carts / views |
| `conversion_rate` | double | purchases / views |
| `aov` | double | Giá trị trung bình đơn |

## gold.revenue_trend

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_date` | date32[day] | Ngày (partition) |
| `revenue` | double | Doanh thu |
| `purchases` | int64 | Số lượt mua |
| `revenue_cumulative` | double |  |
| `revenue_ma7` | double |  |
| `revenue_prev_day` | double |  |
| `dod_growth` | double |  |

## gold.sessions

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `session_seq` | int64 |  |
| `session_start` | timestamp[ns] |  |
| `session_end` | timestamp[ns] |  |
| `n_events` | int64 |  |
| `n_views` | int64 |  |
| `n_carts` | int64 |  |
| `n_purchases` | int64 |  |
| `revenue` | double | Doanh thu |
| `n_products` | int64 |  |
| `avg_gap_s` | double |  |
| `entry_cat_l1` | string |  |
| `duration_s` | int64 |  |
| `converted` | bool |  |
| `cart_abandoned` | bool |  |
| `session_key` | string |  |
| `session_date` | string |  |

## gold.customer_rfm

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `last_purchase` | timestamp[ns] |  |
| `frequency` | int64 | Số phiên có mua |
| `monetary` | double | Tổng chi tiêu |
| `recency_days` | int32 | Số ngày từ lần mua cuối |
| `r_score` | int32 |  |
| `f_score` | int32 |  |
| `m_score` | int32 |  |
| `rfm_code` | string |  |
| `segment` | string | Phân khúc RFM theo luật |

## gold.user_features

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `u_events` | int64 |  |
| `u_views` | int64 |  |
| `u_carts` | int64 |  |
| `u_purchases` | int64 |  |
| `u_products` | int64 |  |
| `u_avg_view_price` | double |  |
| `u_active_days` | int64 |  |
| `u_first_seen` | timestamp[ns] |  |
| `u_last_seen` | timestamp[ns] |  |
| `u_fav_cat` | string |  |
| `u_sessions` | int64 |  |
| `u_avg_session_s` | double |  |
| `u_abandoned_carts` | int64 |  |
| `u_conversion` | double |  |

## gold.product_daily

| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_id` | int64 | Mã sản phẩm |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `brand` | string | Thương hiệu (chữ thường) |
| `views` | int64 | Số lượt xem |
| `carts` | int64 | Số lượt thêm giỏ |
| `purchases` | int64 | Số lượt mua |
| `revenue` | double | Doanh thu |
| `event_date` | string | Ngày (partition) |

## gold.top_products

| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_id` | int64 | Mã sản phẩm |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `brand` | string | Thương hiệu (chữ thường) |
| `views` | int64 | Số lượt xem |
| `carts` | int64 | Số lượt thêm giỏ |
| `purchases` | int64 | Số lượt mua |
| `revenue` | double | Doanh thu |
| `event_date` | date32[day] | Ngày (partition) |
| `rank` | int32 |  |
| `revenue_share` | double |  |

## gold.brand_concentration

| Cột | Kiểu | Mô tả |
|---|---|---|
| `brand` | string | Thương hiệu (chữ thường) |
| `n_products` | int64 |  |
| `revenue` | double | Doanh thu |
| `gini` | double | Hệ số Gini doanh thu giữa các sản phẩm của brand |
| `median_product_revenue` | double |  |

## gold.coview_pairs

| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_a` | int64 |  |
| `product_b` | int64 |  |
| `sessions` | int64 | Số phiên chứa cặp sản phẩm |

## gold.session_features

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_session` | string | Mã phiên gốc |
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `n_views` | double |  |
| `n_carts` | double |  |
| `n_removes` | double |  |
| `n_products` | double |  |
| `start_ts` | timestamp[ns] |  |
| `last_ts` | timestamp[ns] |  |
| `avg_view_price` | double |  |
| `max_price` | double |  |
| `entry_cat` | string |  |
| `label` | int32 | 1 nếu phiên có mua |
| `duration_s` | double |  |
| `hour` | double |  |
| `dow` | double |  |
| `session_date` | string |  |

## gold.recommendations

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_idx` | int32 |  |
| `rank` | int32 |  |
| `product_id` | int64 | Mã sản phẩm |
| `score` | float |  |
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |

## gold.customer_clusters

| Cột | Kiểu | Mô tả |
|---|---|---|
| `user_key` | string | SHA-256(salt‖user_id) — ẩn danh |
| `recency_days` | int32 | Số ngày từ lần mua cuối |
| `frequency` | int64 | Số phiên có mua |
| `monetary` | double | Tổng chi tiêu |
| `segment` | string | Phân khúc RFM theo luật |
| `cluster` | int32 | Cụm KMeans |

## gold.product_pagerank

| Cột | Kiểu | Mô tả |
|---|---|---|
| `id` | int64 |  |
| `pagerank` | double | Điểm PageRank trong đồ thị xem-cùng-phiên |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `brand` | string | Thương hiệu (chữ thường) |

## gold.also_viewed

| Cột | Kiểu | Mô tả |
|---|---|---|
| `product_id` | int64 | Mã sản phẩm |
| `rank` | int32 |  |
| `other_product_id` | int64 |  |
| `weight` | int64 |  |

## gold.revenue_timeseries

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `ds` | date32[day] |  |
| `revenue` | double | Doanh thu |
| `purchases` | int64 | Số lượt mua |
| `revenue_ma7` | double |  |
| `mu14` | double |  |
| `sd14` | double |  |
| `zscore` | double | Độ lệch so với 14 ngày trước |
| `is_anomaly` | bool |  |

## gold.revenue_forecast

| Cột | Kiểu | Mô tả |
|---|---|---|
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `ds` | date32[day] |  |
| `yhat` | double | Giá trị dự báo |
| `kind` | string |  |

## gold.reconciliation

| Cột | Kiểu | Mô tả |
|---|---|---|
| `day` | date32[day] |  |
| `cat_l1` | string | Danh mục cấp 1 (unknown nếu thiếu) |
| `b_views` | int64 |  |
| `b_purchases` | int64 |  |
| `b_revenue` | double |  |
| `s_views` | int64 |  |
| `s_purchases` | int64 |  |
| `s_revenue` | double |  |
| `diff_views` | int64 |  |
| `diff_purchases` | int64 |  |
| `abs_diff_revenue` | double |  |
| `rel_diff_revenue` | double |  |
| `checked_at` | timestamp[ns] |  |
