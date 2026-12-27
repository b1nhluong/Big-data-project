# ShopPulse: Báo cáo kỹ thuật IT4931 (2026.1)

## 1. Bài toán và phạm vi

**Thành viên nhóm:** Nguyễn Hoàng Gia Minh (20235532) · Lương Thanh Bình (20235480) · Trịnh Hoàng Anh (20235476) · Nguyễn Hoàng Long (20235524) · Nguyễn Thành Vinh (20235576) · **Giảng viên:** TS. Trần Việt Trung · **Trạng thái:** đã chạy trên cụm k3s 3 máy với fixture 5.000 sự kiện: đối soát Batch–Stream, serving qua Cassandra và Grafana, bốn bài chịu lỗi (mục 3.4); chưa chạy full dataset trên k3s.

ShopPulse xử lý luồng sự kiện xem (`view`), thêm giỏ (`cart`) và mua hàng (`purchase`) của một sàn thương mại điện tử. **Speed layer** tính KPI theo từng phút; **Batch layer** làm sạch, tổng hợp dữ liệu lịch sử và chuẩn bị dữ liệu cho phân tích/ML. Câu hỏi kiểm chứng cốt lõi ở vòng đầu tiên là: **trên cùng một tập sự kiện đầu vào, Batch layer và Speed layer có khớp chính xác trên từng tumbling window 1 phút (UTC) sau khi áp dụng chung luật Data Quality (DQ) và deduplication hay không?** Các bài toán gợi ý sản phẩm (ALS), cảnh báo bỏ giỏ, phát hiện bot và dự báo chuỗi thời gian thuộc phạm vi mở rộng và cần bằng chứng đo đạc riêng.

| Đặc trưng (5V) | Phạm vi và hệ quả kiến trúc |
|---|---|
| Volume | Hai tháng dữ liệu REES46 thật đã đo local gồm 109.950.743 dòng ở tầng Bronze. Chọn Apache Spark và định dạng Parquet; dùng HDFS khi triển khai phân tán. |
| Velocity | Replay dữ liệu lịch sử theo tốc độ điều khiển được. Tham số tua nhanh `--speed 60` là cấu hình phát lại, không phải throughput đã đo của cụm. |
| Variety | CSV, JSON trên Kafka, Parquet trong data lake; lịch khuyến mãi (`dim_promotion`) là dữ liệu do nhóm tự sinh, không có sẵn trong REES46. |
| Veracity | EDA mẫu 1% của hai tháng dữ liệu thật cho thấy 32,23% bản ghi thiếu `category_code` và 13,92% thiếu `brand`. Dữ liệu synthetic và dữ liệu thật có phân bố khác nhau rõ rệt. |
| Value | Tính KPI `views`, `carts`, `purchases` và `revenue`; các mô-đun recommendation, alerting và segmentation chưa được dùng để khẳng định tác động kinh doanh thực tế. |

REES46 là tập dữ liệu lịch sử của một sàn thương mại điện tử nước ngoài. Tỷ trọng sự kiện `purchase` trên tổng số event không phải là tỷ lệ chuyển đổi (conversion rate) theo người dùng hay theo session. Hồ sơ nộp không công khai `user_id` gốc, Secret hay thông tin đăng nhập cụm.

## 2. Kiến trúc và thiết kế

**Luồng đối chứng (reference flow):** từ cùng một tệp CSV nhỏ, nhánh Batch chạy `Spark batch → Bronze/Silver/Gold`; nhánh Speed chạy `Replayer → Kafka → Spark Structured Streaming → Bronze + KPI phút`. Tốc độ gửi của Replayer có thể tua nhanh, nhưng `event_time` gốc và `event_id` được giữ nguyên. Phép đối soát so khớp trực tiếp theo khóa `(ngày UTC, danh mục, phút)` trên cùng tập sự kiện hợp lệ, không so KPI ngày với KPI phút.

| Thành phần | Vai trò | Trạng thái minh chứng |
|---|---|---|
| Spark Batch + Structured Streaming | Nạp CSV → Parquet, lọc DQ, tổng hợp Gold; ghi `bronze_sink` (append) và `kpi_minute` (update + watermark) | Đã test local; lượt smoke 5.000 sự kiện qua Kafka/HDFS trên cụm k3s 3 máy khớp 305/305 khóa phút, kể cả khi driver bị xóa giữa micro-batch (mục 3.4). Chưa chạy full dataset trên cụm. |
| Kafka + HDFS trên k3s | Message queue có thể replay, lưu checkpoint và data lake phân tán | Đã chạy thật trên cụm 3 máy: Kafka topic `RF=3` bật SCRAM, HDFS `RF=3` trên 3 DataNode, chịu mất 1/3 DataNode với 0 missing block và mất 1/3 broker với 0 bản ghi mất hay trùng (mục 3.4). |
| Serving layer, NoSQL và Dashboard | Cassandra, Redis, Trino, Grafana và FastAPI | Cassandra 3 node (`RF=3`) đã nhận KPI từ stream, tổng số liệu trùng khớp 100% với smoke; Grafana kết nối và đọc trực tiếp Cassandra; `trending` ghi Cassandra và Redis, khớp 1.050/1.050 dòng (mục 3.4). Trino và FastAPI chưa nghiệm thu trên cụm. |
| Phân tích nâng cao (ML / Graph) | Spark MLlib, GraphFrames, thống kê và time series | Đã có mã nguồn và số đo minh họa trên máy local; chưa chạy lại trên dữ liệu thật của cụm. |

Các ADR trong `docs/adr/` giải trình quyết định chọn kiến trúc Lambda, Kubernetes, Cassandra, HDFS, file format và phiên bản Spark. Các thành phần mở rộng có mặt trong mã nguồn không đồng nghĩa đã được bật chạy đồng thời trên cụm.

```{=latex}
\clearpage
```

![Kiến trúc Lambda đích của ShopPulse. Lượt smoke 5.000 sự kiện trên k3s 3 máy ở mục 3.4; full dataset và các thành phần mở rộng khác chưa đo.](latex/figures/fig_architecture_vi.pdf){width=159mm #fig:lambda}

![Luồng thiết kế Data Lake gồm Bronze, Silver và Gold. Các dịch vụ serving mở rộng là phạm vi thiết kế, chưa nghiệm thu end-to-end trên cụm.](latex/figures/fig_datalake_vi.pdf){width=159mm #fig:datalake}

## 3. Hiện thực, kiểm thử và kết quả

### 3.1 Quy trình tái lập (Reproducibility)

Môi trường yêu cầu Python 3.11 (đồng nhất giữa driver và worker) cùng Java 17. Chạy theo hướng dẫn tại `docs/runbook.md` trong thư mục nộp mà không cần tải thêm mã ngoài repo. Mỗi lượt thử nghiệm cần ghi nhận rõ commit SHA hoặc SHA-256 snapshot, image ID/digest, phiên bản Helm chart, profile chạy, SHA-256 tệp dữ liệu đầu vào, khoảng thời gian UTC và cấu hình cụm. Không dùng chung thư mục output, data lake cũ hay checkpoint giữa các lần đối soát khác nhau.

Các kỹ thuật Spark trong yêu cầu môn học đều có mã nguồn và minh chứng tương ứng: window function, `pivot`/`unpivot` trong các job Gold; pandas UDF/UDAF cho chuẩn hóa schema nghiệp vụ và tính chỉ số Gini; join strategy, bucketing, caching và AQE trong benchmark và physical execution plan; các output mode và watermark trong test Structured Streaming; MLlib, GraphFrames và time series trong `ml/`. Các execution plan và benchmark local chỉ kiểm chứng logic và hành vi kỹ thuật, không thay thế cho số đo hiệu năng trên cụm k3s.

### 3.2 Kết quả thử nghiệm local trên dữ liệu synthetic (số đo kỹ thuật, không ngoại suy)

| Hạng mục thử nghiệm local (dữ liệu synthetic lịch sử) | Kết quả |
|---|---|
| Data Quality (Bronze → Silver) | 300.900 → 299.620 dòng; loại 1.262 bản ghi trùng (`duplicates`), cách ly 18 bản ghi `purchase` có giá 0 vào `events_quarantine`. |
| Đối soát tổng (Batch vs Speed) | Cả hai nhánh cùng ra 52.600 `views`, 2.228 `purchases` và doanh thu 297.991,95. Kết quả tổng cục bộ không chứng minh khớp từng phút hay chịu lỗi cụm. |
| Tối ưu Spark (Join strategy) | Broadcast join mất 0,496 s so với sort-merge join 1,120 s (chỉ đúng với tập dữ liệu, phiên bản và cấu hình máy thử). |
| MLlib (Propensity & ALS) | GBT đạt AUC-ROC 0,9294; ALS lọc mặt hàng chưa xem (`als_new_items_only`) đạt NDCG@10 0,1620 so với baseline phổ biến 0,1374. Đây là kết quả trên dữ liệu synthetic, không đại diện cho chất lượng gợi ý trên REES46 thật. |

Nguồn: `docs/results.md` và các tệp JSON trong `benchmarks/results/`; các lượt đo lịch sử có thể khác thời điểm chạy. Runner local luôn xuất ra thư mục scratch riêng để không ghi đè các tệp kết quả đã lưu.

**Kiểm chứng GraphFrames trên dữ liệu synthetic local.** Một lượt chạy CLI với Java 17, Spark 3.5.7 và GraphFrames 0.12.2 trên 15.000 sự kiện gốc (`seed=42`; 15.045 bản ghi sau khi bơm trùng, 14.948 bản ghi Silver). Từ 4.002 cặp `co-view` ở tầng Gold, lọc ngưỡng trọng số `>= 3` còn 451 đỉnh và 2.231 cạnh vô hướng. Chạy bằng engine GraphFrames thật trên JVM (không dùng native fallback): tìm được 1 connected component, 2 community (lớn nhất 440 đỉnh) và 2.878 bản ghi láng giềng (`neighbors`). PageRank mất 3,739 s; bước ghi community và đếm connected components gộp mất 4,563 s (không tách thành hai timer riêng). Đây là bài functional smoke test, không đánh giá độ chính xác gợi ý hay hiệu năng cụm. Bằng chứng: [JSON GraphFrames local](../../benchmarks/results/ml_product_graph_graphframes_local.json).

### 3.3 Kết quả chạy local trên dữ liệu REES46 thật (tháng 10–11/2019)

| Số đo đã lưu trên máy local của nhóm | Kết quả |
|---|---|
| Bronze (CSV → Parquet) | 109.950.743 dòng, 61 ngày; thời gian ghi (`write_seconds`) 129,756 s. |
| Silver (DQ + Dedup + Enrich) | 109.819.993 dòng; loại 130.750 bản ghi trùng (0,1189% đầu vào). Thời gian ghi (`write_seconds`) 388,206 s; dựng bảng dimension (`dims_seconds`) 620,052 s (tổng hai timer không phải wall-clock time toàn job). |
| EDA (mẫu 1%) | 1.100.979 dòng; 94,89% `view`, 3,59% `cart`, 1,51% `purchase`. |
| Parquet layout (thí nghiệm local riêng) | 6.395.377 dòng ngày 17/11/2019: giảm từ 567,1 MB (`unsorted`, Snappy) xuống 242,4 MB (`sorted`, string ID, Zstd), tiết kiệm 57,3% dung lượng trong thử nghiệm này. |

Nguồn: [số đo Bronze](../../benchmarks/results/csv_to_parquet.json), [số đo Silver](../../benchmarks/results/silver_dq.json) và [EDA](../eda.md). Đây là các số đo local lịch sử trên dữ liệu thật, không phải lượt chạy lại toàn bộ bản nộp; không sử dụng tỷ lệ khớp khuyến mãi cũ để suy luận nghiệp vụ.

![EDA mẫu 1% trên máy local: 1.100.979 dòng từ 109.950.743 sự kiện REES46 tháng 10–11/2019. Tỷ trọng sự kiện purchase không phải conversion rate.](../figures/fig01_eda_real_rees46_vi.pdf){width=159mm #fig:eda}

**Tối ưu Parquet layout.** Trên tập dữ liệu ngày 17/11/2019, biến thể dùng binary ID kết hợp Snappy cho thời gian `session query` nhanh nhất (0,583 s); biến thể `sorted` + string ID + Zstd cho dung lượng nhỏ nhất (242,4 MB, `session query` 0,647 s). Thời gian truy vấn lấy giá trị nhanh nhất trong 3 lần đo local và không ngoại suy sang HDFS. Báo cáo chỉ công bố dung lượng và thời gian tổng hợp.

![So sánh Parquet layout và thời gian truy vấn trên 6.395.377 sự kiện REES46 thật (đo local). Session query và point lookup dùng hai trục thời gian riêng.](../figures/fig02_bronze_layout_real_rees46_vi.pdf){width=159mm #fig:parquet}

**Kiểm chứng bản vá Silver join khuyến mãi (local, tách khỏi số đo lịch sử):** chạy `python -m batch.silver --dates 2019-10-10,2019-11-11` trên dữ liệu Bronze REES46 thật của 2 ngày kết hợp lịch khuyến mãi toàn sàn (`cat_l1='all'`) mô phỏng. Đầu vào 3.293.467 dòng → đầu ra 3.290.252 dòng Silver (khử 3.215 bản trùng theo `event_id`). Số bản ghi đủ điều kiện hưởng khuyến mãi nhưng bị bỏ sót trước bản vá giảm từ 1.064 → 0 (ngày 10/10) và 1.669 → 0 (ngày 11/11), trong khi tổng số dòng Silver từng ngày giữ nguyên. Phép thử này xác nhận đúng logic join, không đo hiệu quả khuyến mãi thực tế. Nguồn: [bảng tổng hợp Silver đã loại bỏ PII](../../benchmarks/results/silver_promo_validation_local.json).

![Kiểm chứng sửa lỗi join lịch khuyến mãi toàn sàn trên 2 ngày dữ liệu REES46 thật (đo local, lịch khuyến mãi mô phỏng có kiểm soát).](../figures/fig03_silver_promo_fix_real_rees46_vi.pdf){width=159mm #fig:silver}

```{=latex}
\clearpage
```

### 3.4 Cụm k3s 3 máy: kết quả chạy smoke và serving (12/2026)

Phần này ghi nhận kết quả chạy thực tế trên cụm 3 máy vật lý với **fixture nhỏ gồm 5.000 sự kiện REES46 thật**. Lượt chạy nhằm kiểm chứng pipeline end-to-end, cơ chế replication và khả năng chịu lỗi; **không phải benchmark hiệu năng** và không thay thế cho lượt chạy full dataset trên cụm. Mọi mốc thời gian trong log đều theo UTC. Toàn bộ bằng chứng lưu tại [docs/evidence/cluster-3nodes](../evidence/cluster-3nodes/README.md).

| Hạng mục | Cấu hình và giá trị ghi nhận |
|---|---|
| Nodes | k3s v1.37.4+k3s1, containerd 2.3.8, Ubuntu 24.04.5 trong VM Multipass. `k3s-mac` làm control-plane (`arm64`, QEMU); `k3s-win1` và `k3s-win2` làm agent (`amd64`, VirtualBox). |
| Mạng (Network) | Ba máy đặt ở ba mạng khác nhau, kết nối qua Tailscale. Do không thiết lập được kết nối P2P trực tiếp, lưu lượng đi qua DERP relay với độ trễ Mac↔win1 ~250 ms và Mac↔win2 ~50–160 ms. |
| Helm chart & Image | Strimzi 0.50.1, Spark Operator 2.6.1, kube-prometheus-stack 96.8.1. Ba image `shoppulse/{hadoop:3.4.1, spark:1.0-ab, replayer:1.0-ab}` được build cục bộ trên từng node đúng kiến trúc CPU (không qua registry); digest bản `arm64` lưu tại `cluster/images_arm64.txt`. |
| Lưu trữ phân tán | Kafka 3 broker (KRaft), topic 6 partition `RF=3`, bật SCRAM-SHA-512. HDFS 1 NameNode + 3 DataNode (`RF=3`). Cassandra 4.1 gồm 3 node, keyspace `shoppulse` cấu hình `dc1:3`. |
| Fixture đầu vào | 5.000 dòng đầu của `2019-Nov.csv` (645 KB, SHA-256 `587963f9…19356f9e`), khung thời gian `00:00:00` đến `00:31:48 UTC` ngày 01/11/2019. Cả Batch và Replayer dùng chung tệp này. |

![Vị trí pod thực tế trên cụm k3s 3 máy trong lúc chạy Case 2, trích từ `kubectl get pods -o wide`. Mỗi máy giữ đúng một bản sao Kafka, HDFS và Cassandra.](latex/figures/fig_cluster3_vi.pdf){width=159mm #fig:cluster3}

**Case 1 — Smoke A+B, đối soát từng phút, rồi thử dữ liệu trùng và trễ.** Chạy cô lập hoàn toàn trên topic `shoppulse.smoke.events`, lake `/shoppulse/lake-smoke` và checkpoint `/shoppulse/checkpoints-smoke`.

| Bước | Kết quả thực tế |
|---|---|
| Batch Bronze → Silver | Hai SparkApplication (`csv-to-parquet-smoke`, `silver-smoke`) đều `COMPLETED`. `hdfs fsck /shoppulse/lake-smoke`: `HEALTHY`, 130 file, 120 block, RF trung bình `3,0`, 0 under-replicated block, 0 missing block. |
| Replay vào Kafka | Gửi đủ 5.000 bản ghi trong 32,7 s (153,1 events/s), `delivery_errors=0`, `event_time_mode=original`, không bơm trùng hay trễ. |
| Đối soát Batch–Stream | **305/305 khóa `(day, cat_l1, window_start)` khớp chính xác 100%**, 0 khóa thiếu, 0 khóa thừa. Cả hai nhánh cùng ghi nhận 4.894 `views`, 52 `carts`, 54 `purchases`, doanh thu `21.613,68` trên toàn khung `00:00–00:31 UTC` (tính cả cửa sổ cuối). |
| Bơm thêm trùng và trễ | Gửi 5.222 bản ghi trong 46,3 s, `delivery_errors=0`: 222 bản trùng và 504 bản trễ (trễ nhất 898 s, 174 bản trễ hơn 600 s). |
| Đối soát, watermark 10 phút | **304/305 khóa khớp.** Loại 1 bản vì trễ, thiếu đúng 1 lượt xem (4.893/4.894). `carts`, `purchases` và doanh thu `21.613,68` không đổi. |
| Đối soát, watermark 2 phút | 233/305 khóa khớp. Loại 128 bản vì trễ, gồm 127 lượt xem và 1 lượt thêm giỏ; doanh thu không đổi vì không mất lượt mua nào. |

Ba dòng cuối thuộc loạt thử ngày 27/12/2026 trên cùng fixture, với lake và checkpoint mới cho mỗi lượt, shuffle 12, tối đa 1.000 sự kiện mỗi micro-batch và mọi pod Spark đặt trên `k3s-win2`; mỗi cấu hình chạy một lần. Khử trùng theo `event_id` nên 222 bản gửi lại không làm số nào bị cộng đôi. Có 174 bản trễ hơn 600 s nhưng watermark 10 phút chỉ loại 1 bản, vì Spark cập nhật watermark sau mỗi micro-batch chứ không sau từng sự kiện. Watermark ngắn giữ ít state hơn nhưng bỏ nhiều sự kiện hơn. Batch layer không áp watermark nên vẫn đếm đủ 4.894 `views`: đây là lý do kiến trúc giữ cả hai nhánh. Số liệu gốc: `docs/evidence/cluster-3nodes/config/`.

**Case 2 — Serving layer với Cassandra.** Cả 3 node Cassandra đạt trạng thái `UN` (`Owns 100.0%`), phân bố mỗi máy 1 node. Nhóm stream `serving` đọc từ `shoppulse.events` và ghi KPI trực tiếp vào Cassandra. Replayer gửi 5.000 sự kiện trong 33,4 s với `delivery_errors=0`; checkpoint `kpi_minute` commit đủ 5.000 offset. Truy vấn bảng `shoppulse.kpi_minute` trực tiếp trên `cassandra-2` (node đặt tại Mac) trả về 305 khóa, 4.894 `views`, 52 `carts`, 54 `purchases` và doanh thu `21.613,68` — **trùng khớp tuyệt đối với Case 1**.

**Hiển thị Dashboard (8C).** Grafana cài plugin Cassandra, kết nối bằng tài khoản chỉ đọc `dashboard_reader` ở mức consistency `ONE` và báo `Connected`. Dashboard kinh doanh (`dashboards/grafana/realtime-business.json`) đọc trực tiếp bảng `kpi_minute`: tổng lượt xem, thêm giỏ, mua, doanh thu, diễn biến từng phút và bảng tổng hợp theo nhóm hàng. Ảnh được chụp tối 19/12/2026, **sau khi tắt rồi bật lại cả 3 máy và không replay lại**: bốn số tổng vẫn đúng bằng kết quả Case 1 và Case 2, tức dữ liệu Cassandra còn nguyên trên đĩa sau khi dừng toàn cụm. Ảnh gốc nằm trong `monitoring/`, gồm cả ảnh kiểm tra datasource `grafana_datasource_connected.png`.

![Dashboard kinh doanh trên Grafana, đọc trực tiếp bảng `kpi_minute` từ Cassandra trên cụm 3 máy. Dữ liệu là fixture 5.000 sự kiện, `00:00–00:31 UTC` ngày 01/11/2019; `unknown` là sự kiện thiếu `category_code`.](latex/figures/fig_dashboard_k3s.pdf){width=159mm #fig:dashboard}

**Tính thời gian thực của dashboard.** Mỗi lần làm mới, Grafana truy vấn lại Cassandra chứ không dùng số lưu sẵn; số trong Hình 7 đứng yên vì fixture đã phát hết và stream đã dừng. Khi có sự kiện mới, độ trễ phụ thuộc vào micro-batch của Spark. Stream `kpi_minute` đặt trigger 10 s, nhưng ở Case 1 hai micro-batch ghi nhận được mất 154,5 s (không có sự kiện) và 295,4 s (4.357 sự kiện); trong bài kill driver, micro-batch đầu tiên mất 327,3 s cho 2.498 sự kiện. Ở Case 1, stream `bronze_sink` không giữ state xử lý 89–109 sự kiện/s, tức phần chậm nằm ở stream có state. Số đo Prometheus trong bài kill driver cho thấy thêm: khi stream chạy, CPU của NameNode tăng từ khoảng 0,09 lên 0,95–1,03 core, trong khi toàn bộ pod Spark chỉ gửi ra mạng trung bình 24–28 KB/s. Kết quả này phù hợp với việc Spark ghi rất nhiều file state nhỏ và phải chờ từng thao tác HDFS qua DERP relay, hơn là thiếu băng thông; nhóm chưa làm thí nghiệm tách riêng hai nguyên nhân. Vì vậy cụm này chưa đạt mức cập nhật gần thời gian thực; nhóm chưa đo lại khi 3 máy chung một mạng LAN.

**Sản phẩm đang hot (`trending`).** Job chấm điểm mỗi sản phẩm theo `view` 1, `cart` 3, `purchase` 5, `remove_from_cart` −1 trên cửa sổ trượt 10 phút, bước 1 phút. Job dùng `append` mode nên chỉ xếp hạng cửa sổ đã đóng, ghi top 50 của mọi cửa sổ vào Cassandra và cửa sổ mới nhất vào Redis. Lượt chạy ngày 28/12/2026 đọc 5.000 sự kiện từ Kafka và hoàn tất sau 445 s, tính cả thời gian khởi động. Kết quả tính lại độc lập từ CSV gốc **khớp 1.050/1.050 dòng** (21 cửa sổ × 50 sản phẩm), không thiếu, không thừa; 50 sản phẩm trong Redis trùng với cửa sổ cuối. Năm sản phẩm đứng đầu cửa sổ `00:11–00:21 UTC`:

| Hạng | `product_id` | Xem | Thêm giỏ | Mua | Điểm |
|---|---|---|---|---|---|
| 1 | 1801881 | 10 | 7 | 6 | 61 |
| 2 | 1004856 | 16 | 2 | 1 | 27 |
| 3 | 4804295 | 14 | 3 | 0 | 23 |
| 4 | 1004873 | 10 | 2 | 1 | 21 |
| 5 | 1005105 | 12 | 1 | 1 | 20 |

Spark ghi điểm và lượt xem; số lần thêm giỏ và mua trong bảng được đếm từ CSV gốc để giải thích điểm. Sự kiện cuối ở `00:31:48`, trừ watermark 10 phút, nên cửa sổ đóng gần nhất kết thúc lúc `00:21`: bảng xếp hạng luôn đi sau sự kiện mới nhất khoảng 10 phút. Chín cửa sổ đầu chưa đủ 10 phút dữ liệu vì fixture bắt đầu lúc `00:00`. Lượt này dùng shuffle 12, 2 executor, mọi pod Spark trên `k3s-win2`, nạp `trending.py` qua ConfigMap vì image `1.0-ab` chưa build lại, và không có sự kiện trễ. Số liệu gốc: `docs/evidence/cluster-3nodes/trending/`.

**Trạng thái cụm và tài nguyên.** Sau khi bật lại, 3 node đều `Ready`; Kafka, Cassandra và HDFS DataNode mỗi loại có đúng một pod trên mỗi máy. Giao diện NameNode cho thấy cả 3 DataNode đang hoạt động và mỗi máy giữ 1.110 block, đúng với `RF=3`. Prometheus ghi nhận CPU toàn cụm 18,1% và RAM 32,9% lúc không có job Spark nào chạy; đây là mức nền, không phải tải khi xử lý.

![Tài nguyên cụm theo namespace do Prometheus thu thập, 15 phút đầu sau khi bật lại, không có job Spark đang chạy.](latex/figures/fig_resources_k3s.pdf){width=159mm #fig:resources}

![Cụm sau khi bật lại cả 3 máy. (a) `kubectl get nodes` và các pod Kafka, storage kèm node đang chạy. (b) Giao diện HDFS NameNode: 3 DataNode hoạt động, mỗi máy 1.110 block.](latex/figures/fig_cluster_ui_k3s.pdf){width=159mm #fig:clusterui}

```{=latex}
\Needspace{16\baselineskip}
```

**Case 3 — Kiểm thử chịu lỗi (Chaos testing).**

| Kịch bản | Quan sát thực tế | Kết luận |
|---|---|---|
| Tắt 1/3 HDFS DataNode (`scale 3 → 2`) | `Live datanodes (2)`, có 1.110 under-replicated block nhưng **0 missing block**; `fsck` thư mục Silver báo `HEALTHY`; đọc `silver/events` (413 KB) bình thường. Khi scale lại 3: NameNode nhận đủ 3 DataNode sau 48 s; kiểm tra lại 90 s sau đó, còn 0 under-replicated block. | **Đạt.** Thời gian phát hiện node chết không đo chính xác được do script bị treo (xem bảng sự cố); log giữ lại mốc `Last contact`. |
| Tắt 2/3 node Cassandra (`scale 3 → 1`, `RF=3`) | Lần 1 dùng `nodetool stopdaemon`: Kubernetes tự restart container ngay nên chỉ 1 node xuống `DN`, không đạt điều kiện thử. Lần 2: đăng nhập `cqlsh` mới bị từ chối với lỗi `Cannot achieve consistency level LOCAL_QUORUM`. Lần 3 mở phiên `cqlsh` trước khi tắt node: mọi câu lệnh, kể cả `CONSISTENCY ONE`, đều bị chặn ở bước phân quyền với cùng lỗi `LOCAL_QUORUM`. Sau cả 3 lần, cụm phục hồi đủ 3 `UN`, `nodetool repair` chạy xong và đọc mức `ALL` trả đúng giá trị `0,1` đã ghi `QUORUM` lúc đủ node. | **Khác kỳ vọng ban đầu ("ONE thành công").** Cassandra 4.1 đọc `system_auth` theo `auth_read_consistency_level` mặc định `LOCAL_QUORUM` với cache quyền chỉ 2 s, nên khi mất quorum lớp xác thực chọn tính nhất quán (C trong CAP) cho mọi user đăng nhập. Nhóm không hạ tham số này để tránh nới lỏng bảo mật. |
| Giết 1/3 broker Kafka (`kill -9`) khi replayer đang gửi | Tắt broker 1 sau khi đã ghi 1.024 bản ghi. Trong khoảng 9–16 s, leader chuyển sang hai broker còn lại và cả 6 partition chỉ còn 2 bản sao đồng bộ. Sau 40 s, broker 1 chạy lại và mọi partition đủ 3 bản sao. Replayer gửi xong 5.000 sự kiện trong 129,1 s với `delivery_errors=0`; end-offset tăng đúng 5.000. | **Đạt.** 0 mất, 0 trùng: topic có đúng 5.000 bản ghi và chính các bản ghi này được bài Spark bên dưới đối soát khớp 305/305 khóa. Không có cảnh báo nào về broker vì bộ luật cảnh báo của nhóm chưa được cài lên cụm. |
| Xóa cưỡng bức driver Spark `kpi-minute` giữa micro-batch | Tắt lúc đã có `offsets/1` nhưng chưa có `commits/1`; log ghi nhận job ghi dữ liệu bị hủy giữa chừng. Spark Operator tạo driver mới sau 20 s, chuyển từ `k3s-win2` sang `k3s-win1`. Driver mới đọc checkpoint trên HDFS và chạy lại micro-batch 1. Script thấy commit sau 463 s, gồm khoảng 96 s từ lúc tắt tới khi truy vấn chạy lại và 363 s xử lý micro-batch. Hai driver xử lý 2.498 + 2.496 + 6 = 5.000 sự kiện. | **Đạt.** Đối soát khớp 305/305 khóa, doanh thu `21.613,68` ở cả hai nhánh. Bài này ghi ra Parquet trên HDFS, chưa thử với sink Cassandra. |

Hai bài Kafka và Spark dùng topic riêng `shoppulse.chaos.events` cùng lake và checkpoint riêng, không đụng dữ liệu Case 1 và Case 2. Bài Kafka phát chậm hơn Case 1 (`--speed 15` thay vì `60`) để việc gửi còn kéo dài qua lúc broker chết. Thời gian phục hồi lấy theo chu kỳ kiểm tra của script, sai số vài giây với mốc 20 s và 40 s.

![Diễn biến phục hồi, vẽ từ log và số đo Prometheus. (a) Sau khi broker 1 chết, leader chuyển đi và cả 6 partition tạm còn 2 bản sao. (b) Micro-batch 1 bị hủy cùng driver 1 và được driver 2 chạy lại trọn vẹn. (c) NameNode dùng khoảng 1 core suốt thời gian stream chạy.](../figures/fig06_chaos_recovery_k3s_vi.pdf){width=159mm #fig:recovery}

**Tài nguyên khi có tải.** Trong lúc stream chạy, `k3s-win2` dùng trung bình 79% CPU, `k3s-win1` 28% và `k3s-mac` 7%. Tải lệch vì `k3s-win2` giữ NameNode cùng phần lớn pod Spark: driver và một executor trước sự cố, cả hai executor sau sự cố. Ba node Cassandra chỉ tăng ít (tổng 1,0 lên 1,2–1,3 core) vì bài này ghi ra HDFS. Số liệu gốc: `chaos/prometheus_chaos_window.json`.

![Cụm trong đợt thử ngày 19/12/2026 (giờ UTC). (a) CPU và RAM theo namespace: bài Kafka lúc 16:46, driver Spark bị tắt lúc 17:00 nên đường `compute` sụt rồi tăng lại, đối soát từ 17:10. (b) Spark UI của driver mới: hai executor hoạt động, 136 task hoàn thành, 0 task lỗi; cột Add Time theo giờ Việt Nam.](latex/figures/fig_chaos_k3s.pdf){width=159mm #fig:chaos}

```{=latex}
\Needspace{14\baselineskip}
```

**Các sự cố vận hành thực tế đã gặp và cách xử lý.**

| Sự cố | Nguyên nhân gốc | Cách xử lý |
|---|---|---|
| VM `k3s-win2` chậm bất thường (load 15, `sy` 63–72%, 25–38 runnable task trên 4 vCPU) | VirtualBox chạy chồng lên Hyper-V (`HypervisorPresent: True`) | Tắt `hypervisorlaunchtype` và Memory Integrity trên máy host rồi khởi động lại; xóa saved state lệch cấu hình (`VERR_SSM_LOAD_CONFIG_MISMATCH`) bằng `VBoxManage discardstate`. |
| Spark Operator controller bị `OOMKilled` | Limit 256 MiB không đủ khi submit đồng thời 2 SparkApplication streaming | Nâng tài nguyên lên `512Mi` request / `1Gi` limit trong tệp values của Spark Operator. |
| Streaming SparkApplication lỗi `Label with key spark-role is not allowed` | Manifest khai báo tay nhãn `spark-role` vốn là reserved label của Spark 3.5 | Xóa `spark-role` khỏi 7 manifest stream và template Airflow; Spark tự gắn nhãn này nên PodMonitor và script chaos vẫn lọc bình thường. |
| Job `hdfs-init` thất bại | Lệnh `hdfs dfs -setfacl` chỉ nhận 1 đường dẫn mỗi lần gọi | Đổi sang vòng lặp `for` cho từng thư mục `lake` và `lake-smoke`. |
| Image `shoppulse/*` bị xóa, pod báo `ErrImagePull` | Ổ đĩa VM Mac chạm ngưỡng 86%, k3s garbage-collect các image chưa dùng | Import lại và gắn nhãn `pinned` của containerd cho `shoppulse/*` trên cả 3 node; dọn build cache và ảnh Docker trùng (ổ giảm xuống 64%). |
| Grafana restart 8 lần; `kube-state-metrics` báo `TLS handshake timeout` | Liveness probe ngắt Grafana lúc đang tải plugin qua relay; gọi API server qua relay bị timeout | Cố định 2 pod lên node control-plane và tăng `initialDelaySeconds` lên `240` (override lúc cài Helm, không sửa values trong repo). |
| `make k8s-storage` chạm timeout 15 phút | Mỗi node Cassandra mất ~12 phút để pull image và join cụm qua relay | Chạy lại target (có tính idempotent) để hoàn tất Postgres và job khởi tạo schema. |
| `kill_datanode.sh` treo vô hạn; `cassandra_cap.sh` không giữ được node tắt | Vòng `until` dùng `grep -q` dưới `set -o pipefail` sinh lỗi SIGPIPE; `nodetool stopdaemon` bị K8s khởi động lại container ngay | Viết lại cả 2 script bám sát các bước đã chạy tay; bản viết lại đã kiểm `bash -n` nhưng chưa chạy lại end-to-end trên cụm. |
| `trending` xếp hạng sai cửa sổ (phát hiện khi rà lại code) | Code chọn cửa sổ có giờ kết thúc lớn nhất, tức cửa sổ vừa mở, chưa đủ 10 phút dữ liệu | Chuyển sang `append` mode và chỉ xếp hạng cửa sổ đã đóng; lượt chạy trên cụm khớp 1.050/1.050 dòng. |
| Bài tắt broker Kafka lần 1 chỉ nhận 2.708/5.000 sự kiện | VM `k3s-win2` tự khởi động lại 42 s sau khi tắt broker 1, kéo theo broker 2 và cả pod replayer đang chạy trên máy này. Broker 1 trước đó đã phục hồi sau 18 s. Chưa tìm ra lý do VM khởi động lại. | Không tính lần này là đạt hay trượt. Script được sửa để đặt replayer cùng máy với broker 0 và báo "không kết luận" nếu có node hoặc broker khác rớt; lần 2 chạy sạch. |

**Giới hạn của đợt chạy cụm.** Fixture chỉ gồm 5.000 sự kiện (32 phút) và truyền qua Tailscale DERP relay nên không dùng để đánh giá throughput hay latency. Mỗi bài chịu lỗi chỉ thử một loại sự cố trên fixture nhỏ; bài Kafka và bài Spark mới đạt một lần, chưa lặp lại. Tám luật cảnh báo và ba PodMonitor của nhóm (`infra/k8s/monitoring/`) chưa được cài lên cụm, nên chưa kiểm chứng được cảnh báo, metric riêng của Kafka và consumer lag. Full dataset 110 triệu dòng, RPO/RTO khi mất dữ liệu hoặc mất cả cụm và diễn tập restore backup đều chưa thực hiện. Nhóm mới lưu image digest cho node `arm64`; các image `amd64` build riêng trên 2 máy Windows chưa ghi lại digest. Các bản vá trên được kiểm chứng trong VM khi chạy rồi đồng bộ lại vào mã nộp.

**Hạn chế đã biết của bản nộp.** Ba điểm sau không làm thay đổi kết quả đối soát 305/305:

- Nhóm đặt `shuffle_partitions = 64` làm mức chung cho profile `k8s`, nhắm khoảng 128 MB mỗi partition khi Batch xử lý dữ liệu lớn. Job streaming dùng chung profile nên các số đo ngày 18–19/12 ứng với mức 64; giá trị 12 trong manifest lúc đó không có hiệu lực và đã được sửa lại cho khớp. Mức 64 cao so với fixture 5.000 sự kiện: khi thử riêng ngày 27/12, giảm từ 64 xuống 12 rút tổng thời gian từ 690 s còn 419 s, cả hai đều khớp 305/305 khóa (mỗi mức chạy một lần). Hướng cải tiến: tách hẳn cấu hình cho streaming và đo lặp lại.
- Điểm `trending` chưa giới hạn theo từng khách: ở bảng trên, một khách đóng góp 47 trong 61 điểm của sản phẩm đứng đầu. Hướng sửa: đặt trần điểm cho mỗi khách trong một cửa sổ.
- Bản ghi JSON hỏng bị loại khỏi KPI, nhưng Bronze không giữ chuỗi gốc để điều tra. Hướng sửa: chuyển các bản ghi này sang một topic riêng (dead-letter).

## 4. Bài học kinh nghiệm

Mười một bài học dưới đây trình bày theo đúng cấu trúc 4 mục của giảng viên. Các [ghi chú chi tiết](../lessons/) lưu ngữ cảnh và thí nghiệm lịch sử; phạm vi kết luận của từng bài học tuân thủ đúng phân loại bằng chứng ở mục 3.

### Bài học 1. Thu nhận dữ liệu (Data Ingestion)

#### Problem Description

Cả Batch layer và Speed layer đều nhận sự kiện REES46, nhưng Kafka offset không tồn tại trong file CSV lịch sử. Cơ chế retry, bản ghi trùng có sẵn trong nguồn và sự kiện đến trễ/lệch thứ tự có thể làm sai lệch KPI. EDA 2 tháng dữ liệu thật còn cho thấy tỷ lệ thiếu `category_code`/`brand` cao và phân bố dữ liệu thật khác hẳn dữ liệu synthetic. Lịch khuyến mãi được nhóm sinh riêng, không phải trường gốc của REES46.

#### Approaches Tried

- So sánh cả 9 cột CSV giúp không cần tạo khóa mới nhưng tốn chi phí so chuỗi và dễ lệch nếu số thực (`price`) hoặc timestamp bị serialize khác định dạng.
- Sinh UUID ngẫu nhiên hoặc dùng Kafka offset chỉ truy vết được từng lần gửi, không nối được cùng một sự kiện giữa nhánh Batch và nhánh Stream.
- JSON linh hoạt khi chạy smoke; Avro cung cấp schema chặt và hỗ trợ schema evolution. Hai định dạng này cần kiểm thử riêng, không mặc nhiên thay thế nhau.

#### Final Solution

Cả hai nhánh tính cùng một `event_id` tất định (`SHA-1`) từ timestamp UTC gốc, `event_type`, `product_id`, `user_id` và `user_session`. Tham số `--speed` chỉ thay đổi nhịp phát theo monotonic clock, còn `event_time` gốc trên Kafka được giữ nguyên. Nhánh Batch chuyển CSV sang Parquet phân vùng theo ngày; luồng smoke Kafka dùng JSON với schema tường minh; producer kiểm tra `delivery_errors` và số message còn pending khi đóng. Đường nạp khuyến mãi qua JDBC từ PostgreSQL tách riêng, không bắt buộc trong pha smoke đầu tiên.

**Minh chứng:** unit/integration test local kiểm tra khóa `event_id`, nhịp phát và KPI theo phút/danh mục. Lượt synthetic local lịch sử xử lý 300.900 dòng Bronze → 299.620 dòng Silver; lượt REES46 thật đo local nằm ở mục 3.3. Trên cụm k3s 3 máy (mục 3.4), Replayer gửi đủ 5.000 sự kiện với `delivery_errors=0` và checkpoint ghi nhận đủ 5.000 offset trên 6 partition; chưa đo với full dataset.

#### Key Takeaways

Một `event_id` tất định là hợp đồng dữ liệu cốt lõi giữa Batch và Stream. Khóa băm theo độ phân giải giây không phân biệt được hai tương tác thật trùng mọi trường trong cùng một giây khi nguồn gốc không có ID riêng. Cần ghi rõ giới hạn này và kiểm chứng độc lập ba mốc: gửi (producer), nhận (offset) và lưu trữ (sink), không chỉ dựa vào biến đếm `sent`.

### Bài học 2. Xử lý dữ liệu với Spark

#### Problem Description

Các bài toán RFM và tìm cặp sản phẩm xem cùng phiên (`co-view pairs`) đòi hỏi nhiều window function, aggregation và multi-way join. Window toàn cục dễ dồn toàn bộ dữ liệu về 1 partition; self-join trực tiếp trên bảng sự kiện làm bùng nổ số cặp trung gian. Khi join 3 bảng, chọn sai thứ tự hoặc chiến lược join làm tăng mạnh shuffle và áp lực bộ nhớ (memory pressure).

#### Approaches Tried

- Dùng `ntile` toàn cục cho kết quả xếp hạng chính xác nhưng giảm mạnh mức độ song song; chuyển sang `approxQuantile` tránh gom toàn bộ dữ liệu về 1 partition.
- Self-join dễ kiểm tra đúng/sai trên tập nhỏ; dùng higher-order functions trên mảng sản phẩm gom theo session tránh nhân chéo từng bản ghi.
- Giữ sort-merge join cố định làm baseline; tách riêng tác động của lọc sớm + broadcast join khỏi CBO/AQE thay vì bật mọi cờ cùng lúc rồi suy đoán nguyên nhân.

#### Final Solution

Sử dụng keyed window cho tái dựng session và tính đặc trưng khách hàng, `approxQuantile` cho ngưỡng RFM, `pivot`/`unpivot` cho ma trận phễu và pandas UDAF cho hệ số Gini. Catalyst/CBO dựa trên thống kê bảng; AQE tự động gộp partition nhỏ và tối ưu skew join lúc chạy. Toàn bộ physical plan được lưu trong `docs/plans/`.

**Minh chứng (synthetic local lịch sử):** trên 299.620 dòng, 3 biến thể multi-way join lần lượt đạt 0,116 s / 5 Exchange (naive), 0,096 s / 3 Exchange (lọc sớm + broadcast) và 0,100 s / 3 Exchange (CBO). Số đo tương đương và shuffle bytes trên cụm k3s chưa thực hiện.

#### Key Takeaways

Luôn kiểm tra đồng thời kết quả đầu ra và physical plan. Ít Exchange hơn không đồng nghĩa chạy nhanh hơn nếu mất partition pruning, bị memory pressure hoặc thay đổi cấu hình executor. Cần ghi rõ cardinality, data skew và thông số máy khi báo cáo kết quả benchmark.

### Bài học 3. Xử lý luồng (Stream Processing)

#### Problem Description

Tính cửa sổ theo processing time (giờ nhận) thay vì event time (giờ sự kiện) sẽ làm méo cửa sổ thời gian khi replay tăng tốc. Xử lý sự kiện đến trễ cần giới hạn kích thước state; ngoài ra, restart giữa chừng có thể chạy lại micro-batch và làm sai kết quả nếu sink không đảm bảo idempotent.

#### Approaches Tried

- Giữ state không giới hạn giúp không bỏ sót sự kiện trễ nhưng gây tràn bộ nhớ khi chạy dài hạn.
- Đặt watermark quá ngắn giúp nhẹ state nhưng loại bỏ nhiều sự kiện hợp lệ (buộc Batch layer phải bù lại nhiều hơn).
- Dùng `complete` output mode cho mọi job giúp dễ đọc nhưng làm tăng mạnh lượng dữ liệu ghi mỗi batch; cần chọn output mode khớp với hợp đồng cập nhật của từng bảng đích.

#### Final Solution

`bronze_sink` dùng `append` mode kết hợp checkpoint HDFS; `kpi_minute` dùng `update` mode với watermark 10 phút và `dropDuplicatesWithinWatermark(event_id)`; `trending` dùng `append` mode để chỉ phát cửa sổ đã đóng; `category_summary` dùng `complete` mode cho bảng tổng hợp lũy kế minh họa (không thay thế cho KPI phút có khử trùng). Khi đọc sink Parquet ở pha smoke, chỉ lấy phiên bản `batch_id` mới nhất cho từng khóa. Các job stateful session (`applyInPandasWithState`) và timeout theo event time là nhánh mở rộng có ranh giới nghiệm thu riêng.

**Minh chứng:** fixture local kiểm chứng cả ca sự kiện đến trễ trong hạn watermark lẫn ca quá hạn watermark và đối chiếu từng cửa sổ. Trên cụm k3s 3 máy (mục 3.4), lượt smoke 5.000 sự kiện khớp 305/305 khóa phút, kể cả sau khi driver bị xóa cưỡng bức giữa micro-batch; khi bơm thêm 222 bản trùng và 504 bản trễ, watermark 10 phút cho 304/305 khóa khớp; `trending` khớp 1.050/1.050 dòng. Full dataset và job `sessions` chưa đo trên cụm.

#### Key Takeaways

Cần tách bạch rõ `event time`, `ingest time` và `processing time`. Đo độ trễ vận hành phải dựa trên đồng hồ nhận/xử lý tương ứng, tuyệt đối không lấy giờ hiện tại trừ watermark dữ liệu lịch sử rồi gọi là độ trễ mạng. Chỉ khẳng định `exactly-once` trong đúng phạm vi sink và kịch bản khôi phục đã kiểm thử.

### Bài học 4. Lưu trữ dữ liệu (Data Storage)

#### Problem Description

CSV và JSON thuận tiện khi kiểm tra nhanh nhưng phải đọc nhiều byte thừa khi truy vấn chỉ cần vài cột. Streaming liên tục dễ phát sinh vấn đề small files; trong khi đó, Parquet layout (thứ tự sắp xếp, kiểu biểu diễn ID, codec nén) ảnh hưởng trực tiếp tới dung lượng lưu trữ và tốc độ scan.

#### Approaches Tried

- CSV/JSON dễ đọc bằng mắt nhưng không hỗ trợ column pruning và predicate pushdown hiệu quả.
- Parquet + Snappy là baseline cân bằng giữa CPU và dung lượng; ORC + Zlib hoặc Parquet + Gzip nén sâu hơn nhưng cần cân nhắc thời gian giải nén khi truy vấn.
- Sắp xếp dữ liệu theo session/thời gian, dùng binary ID và nén Zstd giúp giảm mạnh kích thước file nhưng không mặc nhiên nhanh hơn cho mọi loại truy vấn.

#### Final Solution

Tổ chức Data Lake theo kiến trúc Medallion (`bronze`/`silver`/`gold`) trên HDFS, partition bảng sự kiện theo `event_date`, kiểm soát số file nhỏ và chỉ chạy compaction trên các phân vùng đã đóng. Không ghi đè file đang nằm dưới sink hoặc checkpoint của job streaming đang chạy.

**Minh chứng:** trên benchmark synthetic local, CSV chiếm 82,47 MB trong khi Parquet Snappy chỉ còn 20,32 MB. Trên 6.395.377 dòng REES46 thật ngày 17/11/2019 (local), dung lượng giảm từ 567,1 MB (`unsorted`, Snappy) xuống 291,7 MB (`sorted`, binary ID, Snappy) và 242,4 MB (`sorted`, string ID, Zstd). Trên cụm k3s 3 máy (mục 3.4), HDFS `RF=3` (thư mục `/shoppulse/lake-smoke` có 120 block, `fsck HEALTHY`; toàn HDFS có 1.110 block trên mỗi DataNode, mất 1/3 DataNode vẫn 0 missing block) và Cassandra `RF=3` đã được kiểm chứng ở mức 5.000 sự kiện; hiệu năng HDFS trên full dataset và tốc độ federated query qua Trino chưa đo.

#### Key Takeaways

Chọn định dạng lưu trữ và layout theo đúng truy vấn đích; đo riêng dung lượng, tốc độ ghi, column scan và point lookup. Không ngoại suy mức giảm −57,3% của một ngày dữ liệu local sang toàn bộ tập dữ liệu hay sang môi trường HDFS phân tán.

### Bài học 5. Tích hợp hệ thống (System Integration)

#### Problem Description

Hệ thống tích hợp nhiều runtime, connector và dịch vụ khác nhau. Trên local, worker PySpark có thể gọi nhầm Python interpreter khác với driver gây lỗi phiên bản; ở tầng API, một backend bị chậm có thể kéo sập toàn bộ chuỗi request nếu không có cơ chế cách ly lỗi.

#### Approaches Tried

- Hard-code địa chỉ IP hoặc tải connector JAR lúc pod khởi động (`--packages`) rất dễ lệch phiên bản và gãy khi mạng chập chờn.
- Đặt timeout cho từng request chỉ giới hạn thời gian chờ lẻ tẻ, không ngăn được hàng loạt request mới tiếp tục đổ vào backend đang lỗi.
- Dùng profile cấu hình tách biệt (`local`/`k8s`), nhúng sẵn JAR vào Docker image và áp dụng circuit breaker giúp cô lập sự cố, nhưng vẫn phải kiểm chứng tích hợp thực tế từng dịch vụ.

#### Final Solution

Khóa thống nhất Python 3.11 cho cả driver/worker và Java 17; tách toàn bộ endpoint/storage theo profile `local` và `k8s` (`conf/shoppulse.yaml`); build sẵn các connector JAR vào image Spark và ghim chặt phiên bản Helm chart. Ở tầng API, thiết kế cơ chế fail-fast khi circuit breaker mở kèm fallback giới hạn (không đánh đồng dữ liệu fallback với dữ liệu realtime mới nhất).

**Minh chứng:** runner local khóa chuẩn Python interpreter; test API local kiểm tra xử lý lỗi ở mức mô-đun. Trên cụm k3s 3 máy (mục 3.4), đã có log vận hành thực tế cho CoreDNS service discovery, các Helm chart (Strimzi 0.50.1, Spark Operator 2.6.1, kube-prometheus-stack 96.8.1), tích hợp end-to-end Spark–Kafka SCRAM–HDFS–Cassandra và Grafana; FastAPI/load balancing và Trino trên cụm chưa đo.

#### Key Takeaways

Khi gỡ lỗi tích hợp, cần khoanh vùng lần lượt theo tầng: `runtime/interpreter → connector/JAR → DNS/Secret → quyền đọc/ghi`. Khi dịch vụ rơi vào chế độ fallback, phải ghi rõ trạng thái suy giảm chất lượng dữ liệu thay vì coi là hệ thống hoàn toàn sẵn sàng (high availability).

### Bài học 6. Tối ưu hiệu năng (Performance Optimization)

#### Problem Description

Không có một cấu hình join hay cache nào tối ưu cho mọi workload. Python UDF chịu overhead tuần tự hóa lớn giữa JVM và Python; shuffle thừa, data skew và cache bừa bãi dễ làm chậm job và gây OOM.

#### Approaches Tried

- So sánh trực tiếp Python UDF, pandas UDF (Arrow) và native Spark SQL expression trên cùng một logic nghiệp vụ.
- So sánh `sort-merge join`, `broadcast join` cho bảng chiều nhỏ và `bucketed join` hai phía thay vì broadcast mọi bảng.
- So sánh bật/tắt AQE; chỉ cache các DataFrame thực sự được tái sử dụng nhiều lần. Kỹ thuật salting giúp rải đều hot key nhưng có thể làm nhân bản dữ liệu đầu vào.

#### Final Solution

Module `batch/optimization.py` đo có hệ thống từng biến thể theo nhiều lần lặp và xuất kèm execution plan. Ưu tiên dùng native expression khi không mất ngữ nghĩa; chỉ broadcast các bảng dimension đủ nhỏ; tận dụng partition pruning theo `event_date` thay vì full scan.

**Minh chứng (synthetic local lịch sử):** Python UDF 1,331 s, pandas UDF 0,689 s, native expression 0,263 s. Sort-merge join 1,120 s / 3 Exchange, broadcast join 0,496 s / 2 Exchange, bucketed join 0,537 s / 1 Exchange. Bật AQE rút thời gian từ 1,048 s xuống 0,266 s trong cấu hình thử; không suy rộng các con số này cho cụm k3s.

#### Key Takeaways

Luôn báo cáo giá trị trung vị (median), số lần lặp, trạng thái warm/cold và xác nhận output khớp hoàn toàn trước khi kết luận tối ưu nhanh hơn. Phân tích bottleneck dựa trên execution plan, shuffle bytes và data skew thay vì chỉ nhìn tổng thời gian chạy.

### Bài học 7. Giám sát và gỡ lỗi (Monitoring & Debugging)

#### Problem Description

Producer báo gửi đủ bản ghi không đồng nghĩa consumer đã xử lý xong. Một pod Spark có thể ở trạng thái `Running` trong khi vẫn chưa đọc tới offset cuối; tương tự, watermark của dữ liệu lịch sử khi replay có thể thấp hơn thời gian thực nhiều năm dù hoàn toàn không có lỗi mạng.

#### Approaches Tried

- Xem log thủ công và mở Spark UI hữu ích lúc debug nhanh nhưng bị mất lịch sử ngay khi pod bị xóa hoặc restart.
- Console sink phù hợp kiểm tra vài chục dòng nhưng không dùng được để lưu trữ bằng chứng đối soát.
- Streaming listener, Prometheus/Grafana và structured logging giảm thao tác thủ công nhưng đòi hỏi kiểm chứng cấu hình scraping, liveness probe, chi phí tài nguyên và phân quyền truy cập.

#### Final Solution

Theo dõi đầy đủ `numInputRows`, `processedRowsPerSecond`, số dòng bị loại do quá watermark, thời gian mỗi micro-batch, end-offset của từng partition Kafka và trạng thái thư mục `offsets/`–`commits/` trong checkpoint. Tách riêng độ trễ vận hành (ingest → process) với tiến độ event-time (watermark). Bộ bằng chứng thu thập cần kèm phiên bản, dải thời gian nguồn, số đếm và đã loại bỏ thông tin nhạy cảm.

**Minh chứng:** hệ thống có sẵn StreamingQueryListener/metrics và cấu hình dashboard. Trên cụm 3 máy đã triển khai `kube-prometheus-stack` và Grafana đọc trực tiếp KPI từ Cassandra (mục 3.4); quá trình gỡ lỗi thực tế dựa trên `kubectl describe`, driver logs và checkpoint trên HDFS. Số đo Prometheus theo từng pod chỉ ra phần tăng tải của tầng lưu trữ nằm ở NameNode chứ không ở Cassandra, điều mà biểu đồ theo namespace không cho thấy. Bộ luật cảnh báo và PodMonitor của nhóm chưa cài lên cụm, nên chưa có cảnh báo hay chuỗi consumer lag thật; log cũng chưa được thu tập trung qua Loki/Promtail.

#### Key Takeaways

Luôn gắn kết bằng chứng bằng timestamp và run ID; phân tách rõ sự cố thuộc tầng nguồn, ingestion, xử lý hay sink trước khi chỉnh cấu hình. Không dùng riêng log `sent` của producer hay một ảnh chụp dashboard làm bằng chứng cho toàn bộ pipeline.

### Bài học 8. Mở rộng quy mô (Scaling)

#### Problem Description

Cấu hình chạy trên 1 máy không phản ánh được chi phí mạng, PVC và ResourceQuota khi triển khai nhiều node. Chạy đồng thời Batch và Streaming có thể tranh chấp CPU/RAM, dẫn đến pod bị `Pending` hoặc `OOMKilled`.

#### Approaches Tried

- Scale-up (mở rộng dọc trên 1 máy) dễ kiểm soát nhưng bị giới hạn cứng bởi phần cứng đơn lẻ và không chứng minh được pod placement hay chịu lỗi đa máy.
- Cấp phát executor tĩnh giúp tạo baseline ổn định; dynamic allocation và HPA chỉ đánh giá được khi có tải thực tế.
- Phân tách rõ strong scaling (giữ nguyên dữ liệu, tăng executor) và weak scaling (tăng dữ liệu tỷ lệ thuận với tài nguyên).

#### Final Solution

Triển khai theo từng pha có kiểm soát: chạy xong Batch nhỏ, đợi pod hoàn tất và giải phóng quota rồi mới bật nhóm Streaming của smoke. Ghi nhận rõ `requests`/`limits` thực tế, `allocatable` từng node, vị trí pod, dung lượng PVC và điểm nghẽn (ví dụ độ trễ DERP relay). Khi đo strong/weak scaling cần giữ cố định phiên bản mã và đối chiếu đồng thời thời gian, throughput và độ khớp kết quả.

**Minh chứng:** các số đo Parquet layout ở mục 3.3 là kết quả local, không phải đường cong scaling. ResourceQuota của namespace `compute` là giới hạn admission, không phải mức dùng thật. Mức dùng thật khi chạy một stream (mục 3.4) cho thấy điểm nghẽn là vị trí pod: `k3s-win2` dùng 79% CPU còn `k3s-mac` chỉ 7%, nên thêm executor mà không rải pod đều hơn chưa chắc nhanh hơn. HPA, throughput tối đa và đường cong scaling trên cụm đều chưa đo.

#### Key Takeaways

Phân biệt rõ ba mức tài nguyên: yêu cầu (`requests`), giới hạn (`limits`) và thực dùng (`usage`). Chỉ thay đổi một biến số mỗi lần đo; không suy rộng hiệu năng từ fixture smoke 5.000 dòng hay từ thí nghiệm tối ưu dung lượng trên 1 ngày dữ liệu local.

### Bài học 9. Chất lượng dữ liệu và kiểm thử (Data Quality & Testing)

#### Problem Description

Batch và Stream có thể áp dụng sai khác các luật lọc `purchase` giá 0, `event_type` lạ, thiếu ID hoặc timestamp hỏng. Nếu chỉ đối soát tổng số dòng theo ngày, hai sai lệch ngược dấu ở hai phút khác nhau có thể tự triệt tiêu thành 100%. Ngoài ra, việc chạy test đè lên thư mục dữ liệu có thể làm nhiễm bẩn các benchmark đã lưu.

#### Approaches Tried

- Nhân bản luật kiểm tra ở hai nơi ban đầu viết nhanh nhưng rất dễ lệch khi bảo trì; kiểm tra thủ công bằng notebook khó tái lập.
- Unit test khóa logic schema/DQ; integration test trên file kiểm tra workflow và event-time; kiểm chứng trên cụm phải bổ sung kiểm offset, restart checkpoint và đọc lại sink thật.
- Áp dụng cổng đối soát theo từng khóa `(day, cat_l1, window_start)` thay vì chỉ so tổng hoặc tự ý cắt bớt window mà không ghi rõ phạm vi.

#### Final Solution

Dùng chung module `shoppulse/quality.py` cho cả Batch và Stream, đưa bản ghi lỗi DQ sang `events_quarantine`, khử trùng bằng `event_id` và lưu đầy đủ bộ đếm `input`/`output`/`rejected`. Mọi bài test chạy trong thư mục scratch tách biệt với lake và benchmark lịch sử. Với bản vá khuyến mãi wildcard, kiểm tra đồng thời số dòng và cả hai cột `promo_campaign_id`, `discount_pct`.

**Minh chứng:** bản vá Silver đã kiểm chứng local trên 3.293.467 dòng REES46 thật của 2 ngày với lịch khuyến mãi mô phỏng, giảm số bản ghi bị sót từ 2.733 → 0 trong khi tổng dòng Silver từng ngày giữ nguyên. Trên cụm k3s 3 máy (mục 3.4), cổng đối soát từng phút đã bắt được ngay ca tắt stream sớm (84,09%) và xác nhận khớp 305/305 khóa (100%) sau khi resume từ checkpoint.

#### Key Takeaways

Một bài test chỉ chứng minh đúng cho tập dữ liệu, môi trường và điều kiện nó kiểm tra. Báo cáo kỹ thuật cần chỉ rõ nguồn bằng chứng của từng hạng mục, không ghi "đạt" cho những phần thiếu log hoặc output xác nhận.

### Bài học 10. Bảo mật và quản trị (Security & Governance)

#### Problem Description

Dữ liệu hành vi chứa định danh người dùng (`user_id`) và phiên (`user_session`); mật khẩu, token và thông tin truy cập cụm có nguy cơ lộ khi thu gom log. Chạy trong mạng riêng (Tailscale/VPC) không thay thế được cơ chế xác thực và phân quyền giữa các dịch vụ.

#### Approaches Tried

- Giữ nguyên `user_id` gốc đi qua mọi tầng giúp dễ truy vấn nhưng mở rộng bề mặt rủi ro lộ dữ liệu cá nhân (PII).
- Kerberos và mTLS tăng cường bảo mật mạnh hơn nhưng nằm ngoài phạm vi triển khai đợt này; không gọi mạng riêng ảo là mã hóa tầng ứng dụng.
- Tách tài khoản theo nguyên tắc tối thiểu quyền (least privilege), quản lý mật khẩu qua Kubernetes Secret và chỉ công bố dữ liệu tổng hợp giúp giảm rủi ro, nhưng vẫn cần kiểm thử ca bị từ chối quyền.

#### Final Solution

Giới hạn dữ liệu thô (`raw`, `bronze`) chỉ cho Spark truy cập; từ tầng Silver trở đi thay `user_id` bằng `user_key = SHA-256(salt || user_id)`. Đây là kỹ thuật **pseudonymization (giả danh hóa)**, không phải bảo đảm ẩn danh tuyệt đối (anonymity). Tách riêng danh tính producer/consumer, áp dụng Kafka SCRAM + ACL, phân tách role ghi/đọc trên Cassandra (`shoppulse_writer`, `dashboard_reader`) và tuyệt đối không commit Secret vào Git. Bộ bằng chứng công khai đã loại bỏ mật khẩu và không chứa `user_id` thô.

**Minh chứng:** logic băm, cấu hình bảo mật và kiểm thử API đã kiểm local; trên cụm k3s 3 máy (mục 3.4) đã vận hành thực tế xác thực Kafka SCRAM và Cassandra (`PasswordAuthenticator`, tách role `shoppulse_writer`/`dashboard_reader`), còn các bài test từ chối quyền truy cập (denied-access test), audit log toàn luồng và kiểm chứng hiệu lực `NetworkPolicy` trên k3s cần tiếp tục kiểm thử.

#### Key Takeaways

Kiểm thử phân quyền phải bao gồm cả ca được phép (allow) và ca bị từ chối (deny) trên cụm thử nghiệm. Cần nêu rõ chính sách lưu giữ và phạm vi chia sẻ dữ liệu; việc băm một cột định danh không tự động đồng nghĩa với tuân thủ pháp lý hay ẩn danh hoàn toàn.

### Bài học 11. Chịu lỗi và phục hồi (Fault Tolerance & Recovery)

#### Problem Description

Kafka broker, Spark driver hoặc DataNode/Cassandra node có thể ngắt kết nối đột ngột trong lúc đang ghi dữ liệu. Replication giúp hệ thống sống sót qua lỗi phần cứng nhưng không khôi phục được dữ liệu bị xóa nhầm; bản thân checkpoint cũng không ngăn được ghi trùng nếu sink không idempotent.

#### Approaches Tried

- Chỉ dựa vào replication không tạo được điểm khôi phục độc lập khi xảy ra lỗi thao tác hoặc hỏng metadata.
- Vận hành song song hai cụm đầy đủ tăng độ sẵn sàng nhưng vượt xa tài nguyên và chi phí quản trị của nhóm.
- Kết hợp nguồn có thể replay (Kafka), checkpoint trên HDFS, sink idempotent và cơ chế backup/snapshot gọn nhẹ là hướng thiết kế phù hợp; tuy nhiên RPO/RTO phải được đo thực tế chứ không suy diễn từ file cấu hình.

#### Final Solution

Xác định rõ ranh giới khôi phục ở cả ba khâu: producer (`acks=all`, idempotence), Spark Structured Streaming (checkpoint offset + state) và sink (Cassandra upsert theo khóa chính; HDFS Parquet ghi đè theo `batch_id`). Khi thử sự cố, cần ghi lại mốc lỗi, quá trình khôi phục tiến độ, kiểm đếm bản ghi thiếu/trùng và thời điểm hệ thống ổn định trở lại. Chạy tách biệt pha smoke baseline với các kịch bản chaos.

**Minh chứng:** integration test local đã kiểm chứng restart không phát sinh bản ghi trùng ở sink. Trên cụm k3s 3 máy (mục 3.4): tắt 1/3 HDFS DataNode cho 0 missing block và vẫn đọc `silver/events` bình thường; job `kpi-minute` khởi động lại từ checkpoint giữa micro-batch sau khi driver bị xóa cưỡng bức, rồi đối soát khớp 305/305 khóa (driver mới sau 20 s); giết 1/3 broker Kafka lúc đang gửi không làm mất hay trùng bản ghi nào trong 5.000 sự kiện (đủ 3 bản sao sau 40 s); tắt 2/3 node Cassandra khiến lớp xác thực từ chối mọi câu lệnh (kể cả `ONE`), và `nodetool repair` đưa 3 bản sao về cùng giá trị sau khi phục hồi. Diễn tập khôi phục backup và đo RPO/RTO khi mất dữ liệu hoặc mất cả cụm chưa thực hiện.

#### Key Takeaways

Phân biệt rõ bài test restart ở mức logic với bằng chứng chịu lỗi đa máy thực tế. Cần công bố cả lỗi phát hiện được lẫn số bản ghi thiếu/trùng; không đánh đồng replication với backup và không khẳng định "không mất dữ liệu" trước khi kiểm chứng trực tiếp tại sink đích.

## Nguồn tham khảo và phân công

- Đề bài và cấu trúc báo cáo: [hướng dẫn bài tập lớn của giảng viên](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing#guidelines-for-milestone-project).
- Bộ dữ liệu: [REES46 eCommerce behavior](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store). Kho mã nguồn của nhóm: [Big-data-project](https://github.com/b1nhluong/Big-data-project).
- Tài liệu thiết kế: *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark* (Armbrust et al., SIGMOD 2018); *Collaborative Filtering for Implicit Feedback Datasets* (Hu, Koren & Volinsky, ICDM 2008).
- Thành viên nhóm: Nguyễn Hoàng Gia Minh (20235532), Lương Thanh Bình (20235480), Trịnh Hoàng Anh (20235476), Nguyễn Hoàng Long (20235524), Nguyễn Thành Vinh (20235576). Phân công chính: hạ tầng & ingestion, Batch layer, Speed layer, ML/phân tích dữ liệu, Serving & kiểm thử.

## Phụ lục. Kết quả thực nghiệm trên dữ liệu synthetic (local)

![So sánh tối ưu Spark và định dạng lưu trữ trên 299.620 dòng synthetic local: [tối ưu](../../benchmarks/results/optimization.json) lấy median của 3 lần chạy, [định dạng](../../benchmarks/results/format_benchmark.json) đo 1 lượt mỗi định dạng.](../figures/fig04_spark_optimization_sample300k_vi.pdf){width=159mm #fig:spark}

```{=latex}
\clearpage
```

### Dự đoán mua hàng, gợi ý ALS và GraphFrames

![Hai bài toán MLlib chạy trên tập synthetic khoảng 300.000 sự kiện; bài kiểm chứng chức năng GraphFrames 0.12.2 dùng tập riêng 15.000 sự kiện gốc. Tất cả đều đo local trên dữ liệu synthetic.](../figures/fig05_ml_and_graphframes_sample_vi.pdf){width=159mm #fig:ml}

Nguồn: [dự đoán mua hàng](../../benchmarks/results/ml_propensity.json), [gợi ý ALS](../../benchmarks/results/ml_als.json), [kiểm chứng GraphFrames](../../benchmarks/results/ml_product_graph_graphframes_local.json).
