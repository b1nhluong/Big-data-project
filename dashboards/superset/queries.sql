-- [TV4] Truy vấn cho dashboard Superset (kết nối Trino). Mỗi truy vấn = 1 dataset/biểu đồ,
-- trả lời một câu hỏi kinh doanh trong docs/report/bao-cao.md (mục 1.2).

-- Q1 + Lambda: KPI theo ngày × danh mục (batch đến hôm qua + realtime hôm nay)
SELECT day, cat_l1, views, purchases, revenue, layer FROM hive.shoppulse.kpi_daily_lambda;

-- Q2: phễu chuyển đổi (dạng dài cho biểu đồ funnel)
SELECT cat_l1, stage, events FROM hive.shoppulse.funnel_long;

-- Q7a: phân khúc RFM
SELECT segment, count(*) AS customers, round(avg(monetary), 2) AS avg_monetary
FROM hive.shoppulse.customer_rfm GROUP BY segment ORDER BY customers DESC;

-- Q7b: heatmap đơn hàng theo thứ × giờ (đã pivot sẵn ở gold)
SELECT * FROM hive.shoppulse.hourly_heatmap ORDER BY event_dow;

-- Q7c: hiệu quả khuyến mãi
SELECT cat_l1, on_promo, conversion_rate, aov FROM hive.shoppulse.promo_effect ORDER BY cat_l1, on_promo;

-- Q8: doanh thu thực tế + dự báo + ngày bất thường
SELECT t.cat_l1, t.ds, t.revenue, t.revenue_ma7, t.is_anomaly, f.yhat
FROM hive.shoppulse.revenue_timeseries t
LEFT JOIN hive.shoppulse.revenue_forecast f ON f.cat_l1 = t.cat_l1 AND f.ds = t.ds AND f.kind = 'backtest'
UNION ALL
SELECT cat_l1, ds, NULL, NULL, NULL, yhat FROM hive.shoppulse.revenue_forecast WHERE kind = 'forecast';

-- Lambda: độ lệch speed vs batch theo ngày
SELECT * FROM hive.shoppulse.reconciliation_daily ORDER BY day DESC;

-- Top sản phẩm theo PageRank trong đồ thị xem-cùng-phiên
SELECT id AS product_id, cat_l1, brand, round(pagerank, 3) AS pagerank
FROM hive.shoppulse.product_pagerank ORDER BY pagerank DESC LIMIT 20;

-- Mức tập trung doanh thu của thương hiệu (Gini)
SELECT brand, n_products, revenue, gini FROM hive.shoppulse.brand_concentration ORDER BY revenue DESC LIMIT 20;
