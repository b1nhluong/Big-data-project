# ShopPulse: báo cáo kỹ thuật IT4931 (2026.1)

## 1. Bài toán và phạm vi

**Thành viên nhóm:** Nguyễn Hoàng Gia Minh (20235532) · Lương Thanh Bình (20235480) · Trịnh Hoàng Anh (20235476) · Nguyễn Hoàng Long (20235524) · Nguyễn Thành Vinh (20235576) · **Giảng viên:** TS. Trần Việt Trung · **Trạng thái:** đã có lượt smoke trên cụm k3s 3 máy (mục 3.4); dữ liệu đầy đủ trên k3s chưa đo.

ShopPulse xử lý sự kiện xem, thêm giỏ và mua của sàn thương mại điện tử. Tầng nhanh cung cấp KPI theo phút; tầng batch làm sạch, tổng hợp dài hạn và chuẩn bị dữ liệu phân tích. Câu hỏi chính của lần kiểm chứng đầu là: **cùng một tập sự kiện, batch và stream có khớp theo từng cửa sổ một phút UTC sau khi áp cùng quy tắc chất lượng và khử trùng không?** Các bài toán gợi ý sản phẩm, cảnh báo bỏ giỏ, bot và dự báo thuộc thiết kế mở rộng; mỗi kết luận cần bằng chứng riêng.

| Đặc trưng | Phạm vi và hệ quả |
|---|---|
| Volume | Hai tháng REES46 đã đo tại máy local có 109.950.743 dòng bronze. Chọn Spark và Parquet; HDFS cho triển khai phân tán. |
| Velocity | Phát lại lịch sử theo nhịp có điều khiển. Tua ×60 là tham số phát, không phải thông lượng đã đo. |
| Variety | CSV, JSON Kafka, Parquet trong data lake; lịch khuyến mãi là dữ liệu nhóm sinh, không có trong REES46. |
| Veracity | EDA mẫu 1% của hai tháng thật: 32,23% thiếu danh mục, 13,92% thiếu brand. Dữ liệu tổng hợp và thật khác phân bố. |
| Value | KPI xem, thêm giỏ, mua, doanh thu; kết quả gợi ý, cảnh báo và phân khúc chưa được dùng để khẳng định tác động kinh doanh. |

REES46 là dữ liệu lịch sử của một sàn ngoài Việt Nam. Tỷ lệ sự kiện mua không phải tỷ lệ khách hoặc phiên chuyển đổi. Không công khai bản ghi định danh, Secret, hay thông tin truy cập cụm trong hồ sơ nộp.

## 2. Kiến trúc và thiết kế

**Luồng đối chứng:** cùng một CSV nhỏ → Spark batch → bronze/silver/gold; Kafka nhận phát lại CSV → Spark Structured Streaming → bronze và KPI phút. Đồng hồ gửi có thể tua nhanh; event-time và event ID giữ nguyên. Kết quả được đối chiếu theo tập sự kiện và khóa (ngày UTC, danh mục, phút) chứ không so KPI ngày với KPI phút.

| Thành phần | Vai trò | Trạng thái minh chứng |
|---|---|---|
| Spark batch + Structured Streaming | CSV → Parquet, DQ, tổng hợp ngày; bronze append, KPI phút update và watermark | Kiểm thử local; smoke 5.000 sự kiện qua Kafka/HDFS trên k3s 3 máy khớp 305/305 khóa phút (mục 3.4). Chưa đo dữ liệu đầy đủ. |
| Kafka + HDFS trên k3s | Nguồn có thể phát lại, checkpoint, lớp dữ liệu phân tán | Đã chạy trên cụm 3 máy: topic RF 3, HDFS RF 3 trên 3 DataNode, chịu mất 1 DataNode với 0 block mất (mục 3.4). |
| Tầng phục vụ, NoSQL và hiển thị | Cassandra/Redis, Trino, dashboard/API | Cassandra 3 node RF 3 nhận KPI từ stream, tổng khớp smoke; Grafana đọc trực tiếp Cassandra (mục 3.4). Trino và API chưa nghiệm thu trên cụm. |
| Phân tích nâng cao | MLlib, GraphFrames, thống kê, chuỗi thời gian | Có mã và số đo minh họa local; chưa có kết quả tái chạy trên dữ liệu thật của cấu hình nộp. |

Các ADR trong `docs/adr/` ghi lý do chọn Lambda, Kubernetes, Cassandra, HDFS, định dạng và Spark. Sơ đồ luồng thiết kế nằm trong README; các thành phần mở rộng không đồng nghĩa đã chạy cùng nhau.

```{=latex}
\clearpage
```

![Kiến trúc Lambda đích của ShopPulse. Smoke 5.000 sự kiện trên k3s 3 máy ở mục 3.4; dữ liệu đầy đủ và các mở rộng khác chưa đo.](latex/figures/fig_architecture_vi.pdf){width=159mm #fig:lambda}

![Luồng thiết kế Bronze, Silver và Gold. Tầng phục vụ mở rộng là phạm vi thiết kế, chưa được nghiệm thu đầu-cuối trên cụm.](latex/figures/fig_datalake_vi.pdf){width=159mm #fig:datalake}

## 3. Hiện thực, kiểm tra và kết quả

### 3.1 Cách tái lập

Chuẩn bị Python 3.11 cho cả driver lẫn worker và Java 17. Chạy theo `docs/runbook.md` trong thư mục nộp; không cần tải mã từ kho khác. Mỗi lần thử cần đóng dấu phiên bản mã hoặc SHA-256 snapshot, image ID/digest, phiên bản chart, profile, SHA-256 dữ liệu, khoảng thời gian UTC và môi trường cụm. Không dùng chung thư mục output, lake cũ hay checkpoint để suy luận kết quả đối chứng mới.

Các kỹ thuật Spark được gắn với bằng chứng riêng: window/pivot/unpivot ở các job gold; pandas UDF/UDAF ở schema nghiệp vụ và Gini; join/bucketing/cache/AQE ở benchmark và execution plan; các output mode/watermark qua test streaming; MLlib, GraphFrames và time series qua các module `ml/`. Có mã hoặc plan local không thay cho số đo trên k3s.

### 3.2 Dữ liệu tổng hợp, local (số đo kỹ thuật, không ngoại suy)

| Kết quả minh họa local từ lượt thử tổng hợp lịch sử | Giá trị |
|---|---|
| DQ bronze → silver | 300.900 → 299.620 dòng; 1.262 bản trùng bị loại, 18 bản ghi đơn mua giá 0 bị cách ly. |
| Đối soát tổng theo khoảng thử | Batch và speed đều có 52.600 lượt xem, 2.228 sự kiện mua và doanh thu 297.991,95. Không suy ra khớp mọi phút hoặc chịu được sự cố cụm. |
| Tối ưu Spark | Ví dụ broadcast join 0,496 s so với sort-merge 1,12 s; chỉ đúng cho dữ liệu, phiên bản và cấu hình lượt đo. |
| Phân tích nâng cao | GBT AUC-ROC 0,9294; NDCG@10 ALS chỉ đề xuất mặt hàng mới 0,1620 so với baseline 0,1374. Đây là dữ liệu tổng hợp; không phải hiệu năng gợi ý trên REES46 thật. |

Nguồn: `docs/results.md` và các tệp JSON thử nghiệm trong `benchmarks/results/`; các lượt đo lịch sử không nhất thiết chạy cùng ngày hay cùng phiên bản. Không ghi đè bằng chứng thật khi chạy local sample.

**Kiểm chứng GraphFrames mới trên dữ liệu tổng hợp local.** Một lượt CLI Java 17, Spark 3.5.7 và GraphFrames 0.12.2 dùng 15.000 sự kiện gốc (seed 42; 15.045 bản ghi sau thêm trùng, 14.948 Silver). Từ 4.002 cặp Gold, ngưỡng trọng số 3 còn 451 đỉnh và 2.231 cạnh vô hướng. Chạy GraphFrames thực, không dùng native fallback: 1 thành phần liên thông, 2 cộng đồng (lớn nhất 440 đỉnh), 2.878 dòng hàng xóm. PageRank 3,739 s; 4,563 s cho phần ghi cộng đồng và đếm thành phần liên thông gộp, không phải hai timer riêng. Đây là smoke chức năng, không đánh giá chất lượng gợi ý hay hiệu năng cụm. Chứng cứ: [JSON GraphFrames local](../../benchmarks/results/ml_product_graph_graphframes_local.json).

### 3.3 REES46 thật, local (10–11/2019)

| Số đo đã lưu từ máy local của nhóm | Giá trị |
|---|---|
| Bronze CSV → Parquet | 109.950.743 dòng, 61 ngày; bộ đếm thời gian ghi 129,756 s. |
| Silver | 109.819.993 dòng; 130.750 bản trùng bị loại (0,1189% đầu vào). Bộ đếm ghi 388,206 s; dựng dimension 620,052 s. Tổng hai timer không phải thời gian toàn tác vụ. |
| EDA mẫu 1% | 1.100.979 dòng; 94,89% xem, 3,59% thêm giỏ, 1,51% sự kiện mua. |
| Bố cục Parquet, thí nghiệm local riêng | 6.395.377 dòng ngày 17/11/2019: từ 567,1 MB (Snappy, không sắp xếp) xuống 242,4 MB (sắp xếp, ID dạng chuỗi, Zstd), giảm 57,3% cho lượt thử này. |

Nguồn: [số đo Bronze](../../benchmarks/results/csv_to_parquet.json), [số đo Silver](../../benchmarks/results/silver_dq.json) và [EDA](../eda.md). Đây là số đo local lịch sử, không phải lượt chạy lại toàn bộ mã nộp. Không dùng tỷ lệ khớp lịch khuyến mãi cũ để kết luận.

![EDA mẫu 1% trên máy local: 1.100.979 dòng từ 109.950.743 sự kiện REES46 tháng 10–11/2019. Tỷ trọng sự kiện mua không phải tỷ lệ chuyển đổi.](../figures/fig01_eda_real_rees46_vi.pdf){width=159mm #fig:eda}

**Bố cục Parquet.** Trên riêng ngày 17/11/2019, chỉ một biến thể Snappy dùng ID nhị phân. Biến thể đó có truy vấn phiên nhanh nhất (0,583 s); biến thể Zstd có sắp xếp, giữ ID dạng chuỗi, nhỏ nhất (242,4 MB, truy vấn phiên 0,647 s). Thời gian truy vấn lấy lượt nhanh nhất trong ba lượt đo local, không ngoại suy lên HDFS. Báo cáo chỉ công bố dung lượng và thời gian tổng hợp.

![Bố cục và truy vấn Parquet trên 6.395.377 sự kiện REES46 thật, đo local. Truy vấn phiên và tra cứu điểm dùng thang thời gian riêng.](../figures/fig02_bronze_layout_real_rees46_vi.pdf){width=159mm #fig:parquet}

**Kiểm tra sửa Silver, local, tách khỏi số đo lịch sử:** chạy `python -m batch.silver --dates 2019-10-10,2019-11-11` trên bronze REES46 thật của hai ngày với lịch khuyến mãi toàn sàn mô phỏng. 3.293.467 dòng vào → 3.290.252 dòng Silver; khử 3.215 dòng trùng theo khóa. Dòng đáng lẽ được gắn khuyến mãi nhưng bị bỏ sót giảm 1.064 → 0 ngày 10/10 và 1.669 → 0 ngày 11/11, số dòng Silver theo từng ngày giữ nguyên trong phép so trước/sau. Kết quả này kiểm logic join, không phải tỷ lệ khuyến mãi thật. Nguồn: [bảng tổng hợp Silver không có ID cá nhân](../../benchmarks/results/silver_promo_validation_local.json).

![Kiểm chứng sửa ghép lịch khuyến mãi toàn sàn: sự kiện REES46 thật, lịch mô phỏng có kiểm soát, đo local trên hai ngày.](../figures/fig03_silver_promo_fix_real_rees46_vi.pdf){width=159mm #fig:silver}

```{=latex}
\clearpage
```

### 3.4 Cụm k3s 3 máy: kết quả smoke (12/2026)

Phần này là lượt chạy thật trên cụm 3 máy, dùng **fixture nhỏ 5.000 sự kiện REES46**. Nó kiểm chứng đường dữ liệu, sao chép và chịu lỗi; **không phải số đo hiệu năng** và không thay cho chạy dữ liệu đầy đủ trên k3s. Giờ ghi theo UTC. Toàn bộ log nằm trong [docs/evidence/cluster-3nodes](../evidence/cluster-3nodes/README.md).

| Hạng mục | Giá trị đã ghi |
|---|---|
| Node | k3s v1.37.4+k3s1, containerd 2.3.8, Ubuntu 24.04.5 trong VM Multipass. `k3s-mac` là control-plane (arm64, qemu); `k3s-win1` và `k3s-win2` là agent (amd64, VirtualBox). |
| Mạng | Ba máy ở ba nơi, nối qua Tailscale. Không lập được kết nối thẳng nên đi qua relay DERP: Mac↔win1 khoảng 250 ms, Mac↔win2 khoảng 50–160 ms. |
| Chart, image | Strimzi 0.50.1, Spark Operator 2.6.1, kube-prometheus-stack 96.8.1. Image `shoppulse/{hadoop:3.4.1, spark:1.0-ab, replayer:1.0-ab}` build tại từng node, không qua registry; image ID arm64 lưu trong `cluster/images_arm64.txt`. |
| Lưu trữ | Kafka 3 broker, topic 6 partition RF 3, xác thực SCRAM. HDFS 1 NameNode + 3 DataNode, RF 3. Cassandra 4.1, 3 node, keyspace `shoppulse` RF `dc1:3`. |
| Fixture | 5.000 dòng đầu của `2019-Nov.csv`, 645 KB, SHA-256 `587963f9…19356f9e`, sự kiện từ 00:00:00 đến 00:31:48 ngày 01/11/2019. Batch và replay dùng chung tệp này. |

![Vị trí thật của các thành phần trên cụm k3s 3 máy lúc chạy Case 2, lấy từ `kubectl get pods -o wide`. Mỗi máy giữ một bản sao Kafka, HDFS và Cassandra.](latex/figures/fig_cluster3_vi.pdf){width=159mm #fig:cluster3}

**Case 1, smoke A+B và đối soát từng phút.** Chạy tách riêng: topic `shoppulse.smoke.events`, lake `/shoppulse/lake-smoke`, checkpoint `/shoppulse/checkpoints-smoke`.

| Bước | Kết quả |
|---|---|
| Batch Bronze → Silver | Hai SparkApplication `COMPLETED`. `fsck /shoppulse/lake-smoke`: HEALTHY, 130 tệp, 120 block, hệ số sao chép trung bình 3,0, 0 thiếu bản sao, 0 mất. |
| Replay vào Kafka | 5.000 bản ghi trong 32,7 s (153,1 sự kiện/s), `delivery_errors` 0, không bơm trùng hay trễ. |
| Đối soát batch–stream | **305/305 khóa (ngày, danh mục, phút) khớp chính xác**, 0 thiếu, 0 thừa. Hai phía cùng có 4.894 lượt xem, 52 thêm giỏ, 54 sự kiện mua, doanh thu 21.613,68; khoảng 00:00–00:31, tính cả cửa sổ cuối. |
| Lần đối soát đầu | Chỉ 37/44 khóa khớp (84,09%), dải dừng ở 00:04. Nguyên nhân: stream `kpi-minute` bị tắt khi micro-batch 2 đã ghi `offsets/2` (đủ 5.000 offset trên 6 partition) nhưng chưa có `commits/2`, vì mỗi micro-batch có trạng thái phải ghi nhiều tệp nhỏ lên HDFS qua relay. Bật lại stream, Spark chạy lại đúng micro-batch 2 với cùng dải offset, rồi đối soát đạt 100%. Đây là một lần khởi động lại có kiểm soát, không phải thử kill driver. |

**Case 2, tầng phục vụ Cassandra.** Ba node Cassandra `UN`, mỗi máy một node. Stream bản serving đọc `shoppulse.events` và ghi KPI vào Cassandra. Replay 5.000 bản ghi trong 33,4 s, `delivery_errors` 0. Checkpoint `kpi_minute` đã commit đủ 5.000 offset. Đọc bảng `kpi_minute` qua `cassandra-2` (node trên Mac): 305 khóa, 4.894 lượt xem, 52 thêm giỏ, 54 sự kiện mua, doanh thu 21.613,68, **trùng hoàn toàn với Case 1**.

**Hiển thị (8C).** Grafana dùng plugin Cassandra với tài khoản chỉ đọc `dashboard_reader`, consistency `ONE`. Kiểm tra datasource: Connected. Panel lượt xem theo phút của danh mục `computers` đủ 32 điểm từ 00:00 đến 00:31 UTC, khớp với mẫu truy vấn `cqlsh`. Ảnh gốc: `monitoring/grafana_datasource_connected.png`, `monitoring/grafana_kpi_minute.png`.

![Grafana đọc trực tiếp bảng `kpi_minute` trong Cassandra trên cụm. (a) Lượt xem theo phút của danh mục computers, 32 điểm; trục giờ theo trình duyệt (UTC+7), tức 00:00–00:31 UTC. (b) Datasource dùng tài khoản chỉ đọc `dashboard_reader`, consistency ONE, kiểm tra kết nối: Connected.](latex/figures/fig_grafana_k3s.pdf){width=150mm #fig:grafana}

**Case 3, chịu lỗi.**

| Kịch bản | Quan sát | Kết luận |
|---|---|---|
| Tắt 1/3 DataNode HDFS (scale 3 → 2) | `Live datanodes (2)`, 1.110 block thiếu bản sao nhưng **0 block mất**; `fsck` silver HEALTHY; đọc `silver/events` (413 KB) bình thường. Scale lại 3: đủ 3 DataNode sau 48 s; sau 90 s, 0 thiếu bản sao. | Đạt. Thời gian NameNode phát hiện node chết không đo được vì script treo (xem dưới); log chỉ có mốc "last contact". |
| Tắt 2/3 node Cassandra (scale 3 → 1), RF 3 | Lần 1 dùng `nodetool stopdaemon`: container khởi động lại ngay, chỉ 1 node `DN`, không chứng minh được gì. Lần 2: đăng nhập mới bị từ chối, `Cannot achieve consistency level LOCAL_QUORUM`. Lần 3 mở phiên trước khi tắt node: mọi câu lệnh, kể cả `CONSISTENCY ONE`, bị chặn ở bước kiểm tra quyền với cùng lỗi `LOCAL_QUORUM`. Cả ba lần cụm trở lại 3 `UN`, `nodetool repair` thành công, đọc `ALL` trả đúng giá trị đã ghi `QUORUM` lúc đủ node (0,1). | Khác kỳ vọng ban đầu "ONE thành công". Cassandra 4.1 đọc `system_auth` ở `auth_read_consistency_level` mặc định `LOCAL_QUORUM`, cache quyền chỉ 2 s, nên khi mất quorum thì lớp xác thực chọn C cho mọi người dùng có đăng nhập. Nhóm không hạ mức này vì nó nới bảo mật. |
| Tắt broker Kafka, kill driver stream | Chưa chạy. | Không kết luận. |

**Sự cố vận hành đã gặp và cách xử lý.**

| Sự cố | Nguyên nhân | Xử lý |
|---|---|---|
| win2 cực chậm: tải 15, `sy` 63–72%, 25–38 tiến trình chờ 4 vCPU | VirtualBox chạy chồng lên Hyper-V (`HypervisorPresent: True`) | Tắt `hypervisorlaunchtype` và Memory Integrity trên máy đó, khởi động lại; VM không lên được vì trạng thái lưu cũ lệch cấu hình (`VERR_SSM_LOAD_CONFIG_MISMATCH`), xử lý bằng `VBoxManage discardstate`. |
| Spark Operator controller `OOMKilled` | Giới hạn 256 MiB không đủ khi submit hai stream cùng lúc | Nâng lên 512 MiB request / 1 GiB limit (`spark-operator-values.yaml`). |
| SparkApplication stream lỗi `Label with key spark-role is not allowed` | Manifest tự khai báo nhãn `spark-role`, nhãn Spark dành riêng | Bỏ nhãn này khỏi 7 manifest stream và template Airflow; Spark tự gắn nên PodMonitor và script chaos vẫn lọc được. |
| Job `hdfs-init` lỗi | `hdfs dfs -setfacl` chỉ nhận một đường dẫn | Lặp từng thư mục `lake` và `lake-smoke`. |
| Image `shoppulse/*` bị xóa, pod `ErrImagePull` | Ổ VM Mac lên 86%, k3s tự dọn image không dùng | Nạp lại, gắn nhãn pinned của containerd cho `shoppulse/*` trên cả 3 node, dọn build cache và bản Docker trùng (ổ còn 64%). |
| Grafana bị khởi động lại 8 lần; `kube-state-metrics` lỗi `TLS handshake timeout` | Liveness probe giết Grafana khi còn đang tải plugin qua relay; gọi API server qua relay hết giờ | Đặt hai pod lên node control-plane và tăng `initialDelaySeconds` lên 240 (ghi đè lúc cài, không đổi values trong repo). |
| `make k8s-storage` hết 15 phút chờ | Cassandra tải image và gia nhập cụm qua relay mất khoảng 12 phút mỗi node | Chạy lại lệnh (idempotent) để đợi nốt Postgres và job schema. |
| `kill_datanode.sh` treo; `cassandra_cap.sh` không tắt được node | Vòng `until` dùng `grep -q` dưới `pipefail` lặp mãi do SIGPIPE; `stopdaemon` bị Kubernetes khởi động lại | Viết lại hai script theo đúng cách đã chạy tay; bản mới chưa chạy lại nguyên vẹn trên cụm. |

**Giới hạn.** Fixture chỉ 5.000 sự kiện và 32 phút dữ liệu, mạng qua relay, nên không suy ra thông lượng hay độ trễ. Chưa chạy dữ liệu đầy đủ, chưa thử broker Kafka và driver, chưa đo RPO/RTO và chưa khôi phục thử bản sao lưu. Chỉ ghi image ID của node arm64; image amd64 build riêng trên từng máy Windows chưa lưu digest. Các sửa lỗi trên được áp lúc chạy trong VM, sau đó chép lại vào mã nộp.

## 4. Bài học kinh nghiệm

Bên dưới là 11 bài học của nhóm theo cấu trúc của giảng viên. Các [ghi chú chi tiết](../lessons/) lưu tình huống và thí nghiệm lịch sử. Các kết luận vận hành ở đây chỉ dùng bằng chứng đã phân loại ở mục 3.

### Bài học 1. Thu nhận dữ liệu

#### Problem Description

Hai đường batch và stream cùng nhận sự kiện REES46, nhưng offset Kafka không có mặt trong CSV. Retry, bản ghi thực sự lặp và sự kiện đến sai thứ tự có thể làm phồng KPI. EDA hai tháng thật đo local còn thấy thiếu danh mục, thiếu thương hiệu và sự khác nhau giữa phân bố dữ liệu thật và mẫu. Lịch khuyến mãi được sinh riêng; không coi đây là trường gốc của REES46.

#### Approaches Tried

- So cả chín cột CSV tránh thêm khóa nhưng tốn phép so chuỗi và không ổn định nếu giá hay thời gian được tuần tự hóa khác nhau.
- UUID ngẫu nhiên và Kafka offset giúp truy vết từng lần giao nhưng không nối được bản ghi tương đương ở batch.
- JSON linh hoạt lúc thử; Avro có lược đồ để kiểm tương thích kiểu/schema. Cần kiểm thử cả hai trước khi coi chúng thay thế lẫn nhau.

#### Final Solution

Hai đường tính cùng `event_id` từ timestamp UTC gốc, loại sự kiện, sản phẩm, người dùng và phiên. `--speed` chỉ thay lịch gửi theo đồng hồ đơn điệu; đường Kafka giữ nguyên event-time. CSV → Parquet phân ngày; luồng smoke Kafka dùng JSON với schema tường minh. Producer kiểm lỗi giao và bản tin còn pending. JDBC cho lịch khuyến mãi là một đường nạp riêng, không bắt buộc trong smoke lần đầu.

**Minh chứng:** test local kiểm khóa, nhịp phát và KPI theo phút/danh mục. Ở lượt tổng hợp lịch sử, bronze 300.900 → silver 299.620 dòng. Lượt REES46 thật chạy local có số riêng ở mục 3.3. Trên k3s 3 máy (mục 3.4), replay 5.000 sự kiện với 0 lỗi gửi và checkpoint ghi đủ 5.000 offset trên 6 partition; chưa đo với dữ liệu đầy đủ.

#### Key Takeaways

ID ổn định là hợp đồng giữa batch và stream. ID dựa trên giây không phân biệt hai hành vi thật trùng mọi trường trong cùng giây khi nguồn không có ID riêng. Ghi rõ giới hạn này; đối chiếu bằng chứng gửi, nhận và ghi riêng, không dùng riêng số `sent`.

### Bài học 2. Xử lý dữ liệu với Spark

#### Problem Description

RFM và tạo cặp đồng xem yêu cầu cửa sổ, tổng hợp và nhiều phép join. Window toàn cục có thể dồn dữ liệu về một partition; self-join dữ liệu sự kiện dễ gây nở số cặp. Với ba bảng, chọn sai thứ tự hoặc chiến lược join làm tăng shuffle và áp lực bộ nhớ.

#### Approaches Tried

- Xếp hạng `ntile` toàn cục chính xác nhưng ít song song. Ngưỡng phân vị xấp xỉ giảm nhu cầu gom toàn bộ dữ liệu.
- Self-join phù hợp để kiểm đúng trên mẫu nhỏ. Hàm bậc cao trên mảng sản phẩm theo phiên tránh ghép toàn bộ cặp bản ghi.
- Sort-merge cố định là mốc đối chứng. So lọc sớm/broadcast với CBO/AQE thay vì bật mọi tùy chọn rồi suy nguyên nhân.

#### Final Solution

Dùng window phân theo khóa cho phiên/khách hàng, `approxQuantile` cho ngưỡng RFM, pivot/unpivot cho phễu, và pandas UDAF cho Gini. Catalyst/CBO dùng thống kê bảng; AQE gộp partition nhỏ và có thể đổi kế hoạch lúc chạy. Các plan lưu trong `docs/plans/`.

**Minh chứng tổng hợp local lịch sử:** trên 299.620 dòng, join ba bảng lần lượt 0,116 s / 5 Exchange (naive), 0,096 s / 3 (lọc và broadcast), 0,100 s / 3 (CBO). Kiểm nghiệm trên k3s và số shuffle bytes chưa có.

#### Key Takeaways

Kiểm đủ cả kết quả và physical plan. Ít Exchange không tự bảo đảm tốc độ nếu mất pruning, sát bộ nhớ hoặc khác cấu hình executor. Ghi cardinality, độ lệch khóa và máy khi công bố số đo.

### Bài học 3. Xử lý luồng

#### Problem Description

Xử lý theo giờ nhận thay vì giờ sự kiện làm lệch cửa sổ khi replay đổi tốc độ. Luồng đến muộn cần giới hạn state; replay hoặc khởi động lại có thể lặp micro-batch và ghi đè kết quả không đúng phiên bản.

#### Approaches Tried

- Giữ state vô hạn nhận được nhiều sự kiện trễ nhưng không phù hợp đường dài hạn.
- Watermark rất ngắn làm giảm state nhưng loại nhiều bản ghi hợp lệ cần bù ở batch.
- Dùng complete cho mọi job đơn giản hóa đọc nhưng tăng lượng ghi. Chọn output mode theo loại kết quả.

#### Final Solution

`bronze_sink` dùng append với checkpoint, `kpi_minute` dùng update với watermark 10 phút và khử trùng theo ID, còn `category_summary` dùng complete cho tổng hợp tích lũy minh họa và không khử trùng như KPI phút. Với Parquet, chọn phiên bản update cuối cùng theo khóa. Các job phiên có state và timeout event-time là nhánh riêng; mã nguồn không thay cho kiểm chứng vận hành.

**Minh chứng:** fixture local kiểm một sự kiện nằm trong watermark và một sự kiện quá hạn, đồng thời kiểm chính xác cửa sổ. Trên k3s 3 máy (mục 3.4), smoke 5.000 sự kiện khớp 305/305 khóa phút kể cả sau khi khởi động lại từ checkpoint giữa micro-batch; thử kill driver, dữ liệu đầy đủ và các job trạng thái mở rộng chưa đo.

#### Key Takeaways

Tách event time, ingest time và processing time. Đo trễ end-to-end bằng đồng hồ nhận/xử lý tương ứng, không lấy hiện tại trừ watermark lịch sử rồi diễn giải là độ trễ mạng. Chỉ nói exactly-once cho ranh giới sink/khôi phục đã kiểm.

### Bài học 4. Lưu trữ dữ liệu

#### Problem Description

CSV và JSON thuận tiện trao đổi nhưng đọc nhiều byte thừa khi chỉ cần vài cột. Dữ liệu stream sinh file nhỏ; bố cục file, kiểu khóa và độ lặp chuỗi ảnh hưởng phí lưu trữ và scan.

#### Approaches Tried

- CSV/JSON dễ debug, kém thuận tiện khi cần column pruning.
- Parquet Snappy là mốc cân bằng CPU/dung lượng; ORC Zlib hoặc Parquet Gzip có thể nén sâu hơn nhưng cần so chi phí truy vấn.
- Sắp xếp theo phiên/thời gian, ID nhị phân và Zstd có thể giảm kích thước; không giả định nhanh hơn cho mọi truy vấn.

#### Final Solution

Thiết kế lake bronze/silver/gold trên HDFS, dùng partition theo ngày cho bảng sự kiện, giới hạn file nhỏ và cân nhắc compaction sau khi đóng dữ liệu. Không thay file dưới sink/checkpoint đang hoạt động. File thử nghiệm không đại diện chính sách retention của toàn lake.

**Minh chứng:** một benchmark tổng hợp local có CSV 82,47 MB và Parquet Snappy 20,32 MB. Thử riêng trên 6.395.377 dòng REES46 thật local ngày 17/11/2019 cho 567,1 MB Snappy không sắp xếp, 291,7 MB dạng sorted binary Snappy và 242,4 MB dạng sắp xếp Zstd, giữ ID dạng chuỗi. Trên k3s 3 máy (mục 3.4), HDFS RF 3 (120 block, `fsck` HEALTHY, mất 1/3 DataNode còn 0 block mất) và Cassandra RF 3 đã kiểm chứng ở cỡ 5.000 sự kiện; hiệu năng HDFS dữ liệu đầy đủ và tốc độ truy vấn liên nguồn Trino chưa đo.

#### Key Takeaways

Chọn định dạng theo workload. Đo dung lượng, thời gian ghi, quét cột và lookup riêng; không sao chép tỷ lệ −57,3% từ một ngày sang cả bộ dữ liệu hoặc từ local sang HDFS.

### Bài học 5. Tích hợp hệ thống

#### Problem Description

Pipeline có nhiều runtime, connector và endpoint. Worker Python có thể lấy interpreter khác driver, nên lệnh thử local thất bại dù cài đủ gói; một backend chậm có thể kéo dài hàng loạt yêu cầu API.

#### Approaches Tried

- Hard-code địa chỉ hoặc tải connector lúc pod khởi động dễ lệch môi trường, khó tái lập khi mạng không ổn định.
- Dùng timeout cho từng request giới hạn một lần chờ nhưng không chặn được nhiều request tiếp tục tới backend đang lỗi.
- Profile cấu hình, image băm định danh và circuit breaker giúp cô lập trách nhiệm; vẫn cần kiểm thực từng dịch vụ.

#### Final Solution

Chốt Python 3.11 của driver/worker và Java 17 cho local. Dùng profile local/k8s tách endpoint và storage; loader Kafka, Spark Operator và HDFS phải được thử với phiên bản chart/image thực. API có hướng fail-fast khi breaker mở và fallback giới hạn, không giả định dữ liệu fallback tương đương dữ liệu mới nhất.

**Minh chứng:** launcher local khóa cả hai Python; test API local kiểm xử lý lỗi ở mức mô-đun. Trên k3s 3 máy (mục 3.4) đã có log thực cho CoreDNS, chart Strimzi/Spark Operator/kube-prometheus-stack, kết nối Spark–Kafka SCRAM–HDFS–Cassandra và Grafana; API/cân bằng tải và Trino trên cụm vẫn chưa đo.

#### Key Takeaways

Chẩn đoán integration theo lớp: interpreter → connector/JAR → DNS/Secret → phép đọc/ghi. Khi fallback, ghi rõ nội dung bị giảm chất lượng, không gọi là độ sẵn sàng toàn hệ.

### Bài học 6. Tối ưu hiệu năng

#### Problem Description

Không có một cấu hình join/cache phù hợp mọi workload. UDF Python gây overhead; shuffle, skew và cache không cần thiết tăng thời gian và bộ nhớ.

#### Approaches Tried

- So Python UDF, pandas UDF và biểu thức native trên cùng logic.
- So sort-merge, broadcast bảng nhỏ và bucketing hai phía; không broadcast mọi bảng một cách mặc định.
- So AQE với baseline tắt; chỉ cache tập được đọc lặp. Salting làm phân tán khóa nóng nhưng cũng có thể nhân dữ liệu.

#### Final Solution

`batch/optimization.py` đo nhiều biến thể và lưu plan, ghi số lần lặp. Native expression được ưu tiên nếu không mất ngữ nghĩa; broadcast chỉ khi bảng chiều đủ nhỏ; dùng partition pruning theo ngày thay vì tải toàn bộ.

**Minh chứng tổng hợp local lịch sử:** Python UDF 1,331 s, pandas UDF 0,689 s, native 0,263 s. Sort-merge 1,120 s / 3 Exchange, broadcast 0,496 s / 2, bucketed 0,537 s / 1. AQE 1,048 → 0,266 s ở cấu hình thử; không gán số này cho tốc độ cụm.

#### Key Takeaways

Ghi median, số lần lặp, warm/cold và kiểm output đồng nhất trước khi nói nhanh hơn. Phân tích bottleneck qua plan, bytes shuffle và skew, không chỉ một chỉ số thời gian.

### Bài học 7. Giám sát và gỡ lỗi

#### Problem Description

Producer gửi đủ không chứng minh consumer xử lý đủ. Pod có thể Running mà chưa đọc tới offset cuối; watermark lịch sử khi replay có thể thấp hơn giờ hiện tại nhiều năm mà không có lỗi mạng.

#### Approaches Tried

- Log và Spark UI thủ công hữu ích để debug thử nghiệm nhưng thiếu lịch sử khi pod khởi động lại.
- Console sink tốt khi đọc vài bản ghi, không phù hợp làm đường lưu chứng cứ.
- Listener/Prometheus/Grafana và log cấu trúc giảm thao tác tay nhưng cần kiểm scraping, độ tin cậy, chi phí và quyền truy cập.

#### Final Solution

Theo dõi input/processed rows, số hàng trễ, thời gian micro-batch, cuối mỗi partition Kafka và checkpoint. Ghép giờ ingest với mốc xử lý để tính độ trễ vận hành; dùng watermark để đọc tiến độ event-time riêng. Bundle cần có logs phiên bản, nguồn/event range, số lượng và metric được khử thông tin nhạy cảm.

**Minh chứng:** có mã listener/metrics và cấu hình dashboard. Trên cụm 3 máy đã cài kube-prometheus-stack và Grafana đọc KPI trực tiếp từ Cassandra (mục 3.4); việc gỡ lỗi dựa vào `kubectl describe`, log driver và checkpoint HDFS. Chưa có trace log tập trung, ngưỡng cảnh báo đã hiệu chỉnh hoặc chuỗi lag trên cụm thật.

#### Key Takeaways

Liên kết bằng timestamp và run ID; hãy phân loại sự cố nguồn, tiêu thụ, xử lý hay sink trước khi đổi config. Đừng coi log gửi hoặc screenshot dashboard là proof toàn luồng.

### Bài học 8. Mở rộng quy mô

#### Problem Description

Cấu hình chạy một máy không dự đoán được chi phí giao tiếp, PVC và quota khi chạy nhiều node. Batch và streaming đồng thời có thể tranh RAM/CPU, làm pod bị từ chối hoặc dừng.

#### Approaches Tried

- Mở rộng dọc dễ kiểm soát nhưng giới hạn một máy, không chứng minh placement hay chịu lỗi.
- Cấp executor tĩnh tạo mốc so sánh; dynamic allocation và HPA cần số liệu tải mới đánh giá được.
- Tách strong scaling (tập cố định, thêm executor) và weak scaling (dữ liệu tăng cùng tài nguyên).

#### Final Solution

Chạy batch nhỏ trước, đợi pod kết thúc và quota giải phóng rồi chạy hai streaming job của smoke. Ghi requests/limits thực, allocatable từng node, placement, dung lượng PVC và bottleneck. Đo strong/weak scaling bằng cùng phiên bản mã, so thời gian, thông lượng và sai lệch kết quả.

**Minh chứng:** số đo bố cục Parquet mục 3.3 là local, không phải đường cong mở rộng. Quota dự kiến là mô tả admission, không phải CPU hoặc RAM đã sử dụng trên k3s. HPA, throughput và đường cong scaling đều chưa đo.

#### Key Takeaways

Phân biệt tài nguyên yêu cầu, được cấp và thực dùng. Thay đổi một yếu tố mỗi lần; không suy rộng hiệu năng từ fixture smoke nhỏ hoặc cải thiện dung lượng một ngày.

### Bài học 9. Chất lượng dữ liệu và kiểm thử

#### Problem Description

Batch và stream có thể lọc đơn mua giá 0, kiểu sự kiện, ID thiếu hoặc timestamp lỗi khác nhau. So tổng số dòng có thể che hai lỗi bù nhau. Bản thử cũng có thể lẫn vào số đo thật nếu dùng chung thư mục báo cáo.

#### Approaches Tried

- Viết luật hai nơi nhanh lúc đầu nhưng dễ lệch; thao tác notebook thủ công khó lặp.
- Unit test khóa logic schema/DQ; integration file kiểm workflow và event-time; kiểm cụm phải bổ sung offset, restart và kết quả sink.
- Dùng đối soát từng khóa, không lấy chỉ số tổng hoặc cắt cửa sổ mà không ghi phạm vi.

#### Final Solution

Dùng các quy tắc DQ chung, cách ly hàng không hợp lệ ở Silver, khử trùng theo ID và giữ số đếm input/output/rejected. Chạy test trong scratch tách khỏi lake/benchmark lịch sử. Với khuyến mãi, so số dòng và cả hai trường `promo_campaign_id` / `discount_pct` khi thử wildcard.

**Minh chứng:** Silver mới được kiểm local trên 3.293.467 dòng thật của hai ngày và lịch mô phỏng, bỏ sót 2.733 → 0 với cùng số dòng Silver trong đối chiếu trước/sau. File-only tests không thay thế Kafka/HDFS hay kiểm thất bại cụm.

#### Key Takeaways

Một test chỉ kết luận cho dữ liệu, môi trường và tiêu chí nó kiểm. Bản nộp cần bảng nguồn bằng chứng rõ ràng, không điền “pass” cho hạng mục thiếu log/đầu ra.

### Bài học 10. Bảo mật và quản trị

#### Problem Description

Dữ liệu hành vi có ID người dùng và phiên; token, mật khẩu, định danh và cấu hình cụm có thể lộ khi gom logs. Mạng riêng không thay cho kiểm quyền giữa các dịch vụ.

#### Approaches Tried

- Đưa ID gốc qua mọi tầng dễ phục vụ truy vấn nhưng làm phạm vi truy cập rộng.
- Kerberos/mTLS có thể tăng bảo vệ nhưng chưa được nghiệm thu trong nhánh này; không gọi mạng riêng là mã hóa ứng dụng.
- Tách quyền theo vai trò, secret ngoài mã, và chỉ chia sẻ số tổng hợp giảm lộ dữ liệu nhưng vẫn cần test quyền tối thiểu.

#### Final Solution

Giữ dữ liệu thô trong phạm vi hạn chế; dùng khóa băm có salt ở Silver. Đây là giả danh hóa, không phải bảo đảm ẩn danh. Dùng danh tính producer/consumer tách biệt, ACL Kafka/role NoSQL và cơ chế Secret, không commit bí mật. Khi thu chứng cứ, chỉ giữ cấu hình đã che và log không có ID thô; cung cấp quyền truy cập theo đối tượng.

**Minh chứng:** mã băm, điểm cấu hình và kiểm thử API local; trên k3s 3 máy (mục 3.4) đã vận hành xác thực Kafka SCRAM và Cassandra (`PasswordAuthenticator`, vai trò `shoppulse_writer`/`dashboard_reader`), còn việc kiểm ca phủ định quyền truy cập, audit log toàn luồng và chính sách mạng trên k3s vẫn cần kiểm.

#### Key Takeaways

Kiểm quyền bằng ca được phép và bị từ chối trên cụm được ủy quyền. Ghi thời hạn lưu và điều kiện chia sẻ; không suy ra tuân thủ hay ẩn danh từ việc băm một cột.

### Bài học 11. Chịu lỗi và phục hồi

#### Problem Description

Broker, driver hay node có thể ngừng trong lúc gửi/ghi. Replication bảo vệ trước một số lỗi thiết bị nhưng không phục hồi dữ liệu đã xóa nhầm; checkpoint tự nó cũng không chống ghi trùng ở sink.

#### Approaches Tried

- Chỉ nhân bản không cung cấp điểm khôi phục độc lập khi xóa hoặc hỏng metadata.
- Hai cụm đầy đủ đem lại phương án dự phòng tốt hơn nhưng tốn máy và tăng độ phức tạp.
- Kết hợp replay, checkpoint, idempotent sink và sao lưu nhỏ gọn là hướng thiết kế; RPO/RTO phải đo chứ không suy từ cấu hình.

#### Final Solution

Lập ranh giới phục hồi cho producer, offset/state Spark và sink. Đo thời điểm lỗi, nhận lại tiến độ, check dữ liệu thiếu/trùng và thời điểm ổn định. Backup/snapshot cần khôi phục thử; smoke baseline và ca lỗi chạy tách riêng, chỉ khi đã được phép trên cụm thử.

**Minh chứng:** test file/local chạy lại và kiểm không phát sinh bản ghi không mong đợi ở sink đã được thử. Trên cụm 3 máy (mục 3.4): mất 1/3 DataNode cho 0 block mất và đọc vẫn chạy; stream `kpi-minute` khởi động lại từ checkpoint giữa micro-batch rồi đối soát 305/305 khóa; mất 2/3 node Cassandra thì lớp xác thực từ chối mọi câu lệnh, kể cả `ONE`, và repair đưa ba bản sao về cùng giá trị. Thử broker Kafka, kill driver, phục hồi backup và các số RPO/RTO trên cụm chưa đo.

#### Key Takeaways

Phân biệt test restart logic với chứng cứ chịu lỗi đa node. Báo cáo cả lỗi phát hiện được và số bản vắng/trùng; không gọi replication là bản sao lưu, hay “không mất dữ liệu” khi chưa kiểm lại sink.

## Nguồn, phân công và xác nhận trước nộp

- Đề và cấu trúc báo cáo: [hướng dẫn của giảng viên](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing#guidelines-for-milestone-project).
- Dữ liệu: [REES46 eCommerce behavior](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store). Mã của nhóm: [Big-data-project](https://github.com/b1nhluong/Big-data-project).
- Thiết kế: bài báo *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark* (Armbrust và cộng sự, SIGMOD 2018); *Collaborative Filtering for Implicit Feedback Datasets* (Hu, Koren và Volinsky, ICDM 2008).
- Thành viên: Nguyễn Hoàng Gia Minh (20235532), Lương Thanh Bình (20235480), Trịnh Hoàng Anh (20235476), Nguyễn Hoàng Long (20235524), Nguyễn Thành Vinh (20235576). Các mảng công việc: nền tảng/ingestion, batch, stream, ML/phân tích, serving/kiểm thử.
- Mã phát triển từ bản khởi đầu có hỗ trợ AI. Nhóm chịu trách nhiệm kiểm mã, số liệu và tác giả; báo cáo phân biệt số đo tham khảo, dữ liệu của nhóm và phần chưa kiểm chứng.

## Phụ lục. Thực nghiệm tổng hợp

![Spark và định dạng trên 299.620 dòng tổng hợp local: [tối ưu](../../benchmarks/results/optimization.json) lấy trung vị ba lượt, [định dạng](../../benchmarks/results/format_benchmark.json) đo một lượt mỗi loại.](../figures/fig04_spark_optimization_sample300k_vi.pdf){width=159mm #fig:spark}

```{=latex}
\clearpage
```

### Dự đoán, gợi ý và GraphFrames

![Hai bài toán ML dùng nguồn mẫu khoảng 300.000 sự kiện. Kiểm chứng chức năng GraphFrames 0.12.2 dùng bộ khác gồm 15.000 sự kiện gốc. Tất cả đo local trên dữ liệu tổng hợp.](../figures/fig05_ml_and_graphframes_sample_vi.pdf){width=159mm #fig:ml}

Nguồn: [dự đoán mua](../../benchmarks/results/ml_propensity.json), [gợi ý ALS](../../benchmarks/results/ml_als.json), [kiểm chứng GraphFrames](../../benchmarks/results/ml_product_graph_graphframes_local.json).
