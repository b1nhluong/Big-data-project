-- [TV1] View Lambda hợp nhất: batch view (chính xác, đến ngày batch cuối) + realtime view
-- (Cassandra, các ngày sau đó). Dashboard chỉ cần truy vấn MỘT view này.
CREATE OR REPLACE VIEW hive.shoppulse.kpi_daily_lambda AS
WITH last_batch AS (
  SELECT max(event_date) AS d FROM hive.shoppulse.daily_kpis
)
SELECT k.event_date AS day, k.cat_l1, k.views, k.carts, k.purchases, k.revenue, 'batch' AS layer
FROM hive.shoppulse.daily_kpis k CROSS JOIN last_batch b
WHERE k.event_date <= b.d AND k.cat_l1 <> 'all'
UNION ALL
SELECT m.day, m.cat_l1, sum(m.views), sum(m.carts), sum(m.purchases), sum(m.revenue), 'speed' AS layer
FROM cassandra.shoppulse.kpi_minute m CROSS JOIN last_batch b
WHERE m.day > b.d
GROUP BY m.day, m.cat_l1;

-- Độ lệch speed vs batch theo ngày (từ job đối soát)
CREATE OR REPLACE VIEW hive.shoppulse.reconciliation_daily AS
SELECT day,
       sum(b_revenue) AS batch_revenue, sum(s_revenue) AS speed_revenue,
       round(100 * abs(sum(s_revenue) - sum(b_revenue)) / nullif(sum(b_revenue), 0), 4) AS revenue_error_pct,
       sum(b_views) AS batch_views, sum(s_views) AS speed_views
FROM hive.shoppulse.reconciliation
GROUP BY day;

-- Top sản phẩm kèm thông tin danh mục/brand — truy vấn liên nguồn không cần ETL
CREATE OR REPLACE VIEW hive.shoppulse.top_products_enriched AS
SELECT t.event_date, t.cat_l1, t.rank, t.product_id, p.brand, t.revenue, t.revenue_share
FROM hive.shoppulse.top_products t
JOIN hive.shoppulse.dim_product p ON p.product_id = t.product_id;
