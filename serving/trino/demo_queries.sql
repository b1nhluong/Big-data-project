-- [TV1] Truy vấn demo khi bảo vệ (slide 4.6 — Presto/Trino)

-- 1) Partition pruning: so sánh "Physical input" giữa 2 truy vấn
EXPLAIN ANALYZE SELECT count(*) FROM hive.shoppulse.events WHERE event_date = DATE '2019-11-15';
EXPLAIN ANALYZE SELECT count(*) FROM hive.shoppulse.events WHERE event_ts >= TIMESTAMP '2019-11-15 00:00:00'
                                                         AND event_ts <  TIMESTAMP '2019-11-16 00:00:00';

-- 2) Truy vấn liên nguồn HDFS (Hive) × Cassandra trong 1 câu SQL
SELECT r.segment, count(*) AS users, avg(c.purchase_prob) AS avg_live_prob
FROM cassandra.shoppulse.live_sessions c
JOIN hive.shoppulse.customer_rfm r ON r.user_key = c.user_key
GROUP BY r.segment ORDER BY users DESC;

-- 3) View Lambda cho dashboard
SELECT * FROM hive.shoppulse.kpi_daily_lambda WHERE day >= current_date - INTERVAL '7' DAY ORDER BY day, cat_l1;
