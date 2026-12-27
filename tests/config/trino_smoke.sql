-- Bảng ngoài trỏ vào dữ liệu smoke đã có trên HDFS (chỉ đọc, không sửa file nào)
CREATE SCHEMA IF NOT EXISTS hive.smoke;
CREATE TABLE IF NOT EXISTS hive.smoke.events (
  event_id varchar, event_ts timestamp(3), event_type varchar, product_id bigint,
  cat_l1 varchar, brand varchar, price double, event_date date
) WITH (external_location = 'hdfs://hdfs-namenode.storage.svc.cluster.local:8020/shoppulse/lake-smoke/silver/events',
        format = 'PARQUET', partitioned_by = ARRAY['event_date']);
CALL hive.system.sync_partition_metadata('smoke', 'events', 'FULL');
CREATE TABLE IF NOT EXISTS hive.smoke.dim_product (
  product_id bigint, cat_l1 varchar, brand varchar
) WITH (external_location = 'hdfs://hdfs-namenode.storage.svc.cluster.local:8020/shoppulse/lake-smoke/silver/dim_product',
        format = 'PARQUET');
