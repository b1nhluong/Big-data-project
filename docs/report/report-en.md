# ShopPulse: technical report (IT4931 / IT4043E)

## 1. Problem and scope

**Team:** Nguyen Hoang Gia Minh (20235532) · Luong Thanh Binh (20235480) · Trinh Hoang Anh (20235476) · Nguyen Hoang Long (20235524) · Nguyen Thanh Vinh (20235576). **Instructor:** Dr. Viet-Trung Tran. **Status:** run on a three-machine k3s cluster with a 5,000-event fixture: batch–stream reconciliation, serving through Cassandra and Grafana, and four fault tests (Section 3.3); full-data k3s run pending.

ShopPulse processes e-commerce view, cart and purchase events. The speed layer produces per-minute KPIs, while the batch layer cleans and aggregates historical data. The first acceptance question is whether batch and streaming agree on one shared input for each UTC minute and category, using the same quality rules and deduplication. Recommendations, abandoned-cart alerts, bot detection and forecasting are extensions and require separate evidence.

The historical REES46 dataset is from one marketplace. Two months account for 109,950,743 bronze records in the team's local run. Volume calls for Spark and compressed columnar data; variable replay speed motivates a queue; CSV, JSON and Parquet serve distinct roles; missing categories, duplicate records and late inputs motivate quality rules. Purchase-event share is not user or session conversion. The promotion schedule is synthetic, not supplied by REES46.

## 2. Architecture and design

The reference flow uses the same small source CSV for a Spark batch path and a Kafka replay path. Batch writes bronze, silver and gold; Structured Streaming writes bronze and minute-level KPIs. Replay pacing changes while the original event time and event ID remain unchanged. A fair comparison joins on UTC minute and category and reads only the newest update per key.

| Component | Role and evidence status |
|---|---|
| Spark batch and Structured Streaming | Local evidence covers file input, Parquet and streaming fixtures. A 5,000-event Kafka-to-HDFS smoke on the three-machine k3s cluster matched 305/305 minute keys, also after the driver was deleted mid-micro-batch (Section 3.3); full data pending. |
| Kafka, HDFS, k3s | Run on three machines: RF 3 topics with SCRAM, HDFS RF 3 on 3 DataNodes, losing 1 DataNode gave 0 missing blocks and losing 1 broker lost or duplicated 0 records (Section 3.3). |
| Serving, NoSQL and visualization | A 3-node RF 3 Cassandra received stream KPIs whose totals match the smoke; Grafana reads Cassandra directly; `trending` writes Cassandra and Redis and matches 1,050/1,050 rows (Section 3.3). Trino and the API are not yet validated on the cluster. |
| Advanced analytics | MLlib, GraphFrames, statistics and time-series modules have local examples. No result from a real-cluster run of the submission has been collected. |

```{=latex}
\clearpage
```

![ShopPulse target Lambda architecture. A 5,000-event smoke on three-machine k3s is in Section 3.3; full data and other extensions remain pending.](latex/figures/fig_architecture_en.pdf){width=159mm #fig:lambda}

![Bronze, Silver and Gold data lake design. Extended serving is a design scope, not an end-to-end cluster result.](latex/figures/fig_datalake_en.pdf){width=159mm #fig:datalake}

## 3. Implementation and results

Run from the submission tree following `docs/runbook.md`. Use Python 3.11 for driver and workers and Java 17. Record the source commit or snapshot checksum, input checksum and UTC range, image digests, chart versions and environment. Use isolated fixture, topic, data lake and checkpoint paths as directed. The code addresses window functions, pivot/unpivot, user-defined aggregations, joins and query plans in the Spark modules; local plans do not replace real-cluster measurements.

### 3.1 Synthetic local evidence

| Historical local synthetic run | Result |
|---|---|
| Bronze → Silver | 300,900 → 299,620 records; 1,262 duplicates removed; 18 zero-price purchases quarantined. |
| Aggregate comparison | 52,600 views and 2,228 purchase records in each path; revenue 297,991.95. Not a guarantee of equality in every minute or under cluster failures. |
| Example performance and ML | Broadcast join 0.496 s vs 1.12 s sort-merge in one benchmark. GBT AUC-ROC 0.9294; unseen-items-only ALS NDCG@10 0.1620 vs popularity 0.1374. These values must not be reported as REES46 or cluster evidence. |

The tables in `docs/results.md` and associated JSON artifacts describe historical trials and can differ in date and runtime.

**New GraphFrames verification on local synthetic data.** An actual Java 17 / Spark 3.5.7 / GraphFrames 0.12.2 CLI run used 15,000 source events (seed 42; 15,045 records with duplicates, 14,948 Silver records). Of 4,002 Gold co-view pairs, a weight threshold of 3 yielded 451 vertices and 2,231 undirected edges. The actual GraphFrames engine, without native fallback, produced 1 connected component, 2 communities (largest 440 vertices) and 2,878 neighbor rows. PageRank took 3.739 s; 4.563 s covers the combined community write and connected-component count, not separate measurements. This is a functional smoke, not an accuracy or cluster performance benchmark. Evidence: [local GraphFrames JSON](../../benchmarks/results/ml_product_graph_graphframes_local.json).

### 3.2 Real REES46 evidence from one local machine

| Real-data scope | Result |
|---|---|
| October–November 2019, 61 days | Bronze 109,950,743 records, 129.756 s write timer. Silver 109,819,993 records, 130,750 duplicates removed (0.1189%); 388.206 s write timer and 620.052 s dimension timer, not full wall time. |
| 1% EDA sample | 1,100,979 records. View 94.89%, cart 3.59%, purchase events 1.51%. |
| Separate Parquet layout experiment, 17 November | 6,395,377 records; 567.1 MB (unsorted Snappy) to 242.4 MB (sorted Zstd with string IDs), a 57.3% reduction for this trial. |

Sources: [Bronze measurements](../../benchmarks/results/csv_to_parquet.json), [Silver measurements](../../benchmarks/results/silver_dq.json) and [EDA](../eda.md). These are historical local measurements, not a full rerun of the submission code. Do not use the legacy marketplace-wide promotion match rate as evidence.

![Local EDA on a 1% sample: 1,100,979 records from 109,950,743 real REES46 events in October–November 2019. Purchase-event share is not a conversion rate.](../figures/fig01_eda_real_rees46_en.pdf){width=159mm #fig:eda}

**Parquet layout.** In the 17 November 2019 trial only one Snappy variant used binary IDs. It gave the fastest session query (0.583 s); sorted Zstd, with string IDs, gave the smallest footprint (242.4 MB, session query 0.647 s). Query times are the fastest of three local repeats, not HDFS estimates. The report publishes aggregate sizes and times only.

![Parquet layout and queries on 6,395,377 real REES46 events from a local experiment. Session queries and point lookups use separate time scales.](../figures/fig02_bronze_layout_real_rees46_en.pdf){width=159mm #fig:parquet}

**New local Silver verification, separate from historical figures:** `python -m batch.silver --dates 2019-10-10,2019-11-11` ran on two real REES46 bronze days with a synthetic marketplace-wide promotion dimension. 3,293,467 rows in → 3,290,252 Silver rows, with 3,215 duplicate keys removed. Previously missed eligible records fell from 1,064 to 0 and from 1,669 to 0, with unchanged per-day Silver row counts between the two versions. This checks join logic, not actual promotion effectiveness. Source: [de-identified Silver aggregate](../../benchmarks/results/silver_promo_validation_local.json).

![Marketplace-wide promotion join verification, measured locally over two days of real REES46 events using a controlled synthetic schedule.](../figures/fig03_silver_promo_fix_real_rees46_en.pdf){width=159mm #fig:silver}

```{=latex}
\clearpage
```

### 3.3 Three-machine k3s cluster: smoke results (December 2026)

This is a real run on a three-machine cluster using a **small fixture of 5,000 REES46 events**. It verifies the data path, replication and fault handling. It is **not a performance measurement** and does not replace a full-data k3s run. Times are UTC. All logs are in [docs/evidence/cluster-3nodes](../evidence/cluster-3nodes/README.md).

| Item | Recorded value |
|---|---|
| Nodes | k3s v1.37.4+k3s1, containerd 2.3.8, Ubuntu 24.04.5 in Multipass VMs. `k3s-mac` is the control plane (arm64, qemu); `k3s-win1` and `k3s-win2` are agents (amd64, VirtualBox). |
| Network | Three machines in three locations, joined by Tailscale. No direct path could be established, so traffic used DERP relays: Mac↔win1 about 250 ms, Mac↔win2 about 50–160 ms. |
| Charts, images | Strimzi 0.50.1, Spark Operator 2.6.1, kube-prometheus-stack 96.8.1. Images `shoppulse/{hadoop:3.4.1, spark:1.0-ab, replayer:1.0-ab}` were built on each node without a registry; arm64 image IDs are in `cluster/images_arm64.txt`. |
| Storage | Kafka with 3 brokers, 6-partition topics at RF 3, SCRAM authentication. HDFS with 1 NameNode and 3 DataNodes, RF 3. Cassandra 4.1 with 3 nodes, keyspace `shoppulse` at RF `dc1:3`. |
| Fixture | First 5,000 rows of `2019-Nov.csv`, 645 KB, SHA-256 `587963f9…19356f9e`, events from 00:00:00 to 00:31:48 on 1 November 2019. Batch and replay read the same file. |

![Measured placement of components on the three-machine k3s cluster during Case 2, from `kubectl get pods -o wide`. Each machine holds one Kafka, HDFS and Cassandra replica.](latex/figures/fig_cluster3_en.pdf){width=159mm #fig:cluster3}

**Case 1: A+B smoke, per-minute reconciliation, then duplicate and late data.** The run is fully isolated. It uses the topic `shoppulse.smoke.events`, the lake `/shoppulse/lake-smoke` and the checkpoints `/shoppulse/checkpoints-smoke`.

| Step | Result |
|---|---|
| Batch Bronze → Silver | Both SparkApplications `COMPLETED`. `fsck /shoppulse/lake-smoke`: HEALTHY, 130 files, 120 blocks, average replication 3.0, 0 under-replicated, 0 missing. |
| Kafka replay | 5,000 records in 32.7 s (153.1 events/s), `delivery_errors` 0, no injected duplicates or delays. |
| Batch–stream reconciliation | **305/305 (day, category, minute) keys match exactly**, 0 missing, 0 extra. Both sides report 4,894 views, 52 carts, 54 purchase events and revenue 21,613.68 over 00:00–00:31, last window included. |
| Added duplicates and delays | 5,222 records sent in 46.3 s, `delivery_errors` 0: 222 duplicates and 504 late records (up to 898 s late, 174 of them more than 600 s). |
| Reconciliation, 10-minute watermark | **304/305 keys match.** One late record dropped, so exactly one view is missing (4,893/4,894). Carts, purchases and revenue 21,613.68 are unchanged. |
| Reconciliation, 2-minute watermark | 233/305 keys match. 128 late records dropped: 127 views and 1 cart. Revenue is unchanged because no purchase was lost. |

The last three rows come from tests on 27 December 2026 with the same fixture, a new lake and checkpoint for each run, 12 shuffle partitions, at most 1,000 events per micro-batch and all Spark pods on `k3s-win2`; each configuration ran once. Deduplication by `event_id` means the 222 repeated records are never counted twice. Although 174 records arrived more than 600 s late, the 10-minute watermark dropped only one, because Spark advances the watermark after each micro-batch rather than after each event. A shorter watermark keeps less state but drops more events. The batch layer applies no watermark and still counts all 4,894 views, which is why the architecture keeps both paths. Source data: `docs/evidence/cluster-3nodes/config/`.

**Case 2: Cassandra serving layer.** Three Cassandra nodes `UN`, one per machine. The serving streams read `shoppulse.events` and write KPIs to Cassandra. Replay sent 5,000 records in 33.4 s with `delivery_errors` 0, and the `kpi_minute` checkpoint committed all 5,000 offsets. Reading `kpi_minute` through `cassandra-2` (the node on the Mac) gives 305 keys, 4,894 views, 52 carts, 54 purchase events and revenue 21,613.68, **identical to Case 1**.

**Visualization (8C).** Grafana uses the Cassandra plugin with the read-only account `dashboard_reader` at consistency `ONE`; the datasource test reports Connected. The business dashboard (`dashboards/grafana/realtime-business.json`) reads `kpi_minute` directly and shows total views, carts, purchases and revenue, per-minute series and a per-category table. The screenshot was taken on the evening of 19 December 2026, **after all three machines had been shut down and restarted, with no new replay**: the four totals still equal those of Case 1 and Case 2, so the Cassandra data survived a full cluster stop. Original screenshots are in `monitoring/`, including the datasource test `grafana_datasource_connected.png`.

![Business dashboard in Grafana, reading the Cassandra `kpi_minute` table directly on the three-machine cluster (labels in Vietnamese). Top row: total views, carts, purchases, revenue. Middle: views and revenue per minute by category. Bottom: carts and purchases per minute for electronics, and totals by category. Data: the 5,000-event fixture, 00:00–00:31 UTC on 1 November 2019; `unknown` means a missing `category_code`.](latex/figures/fig_dashboard_k3s.pdf){width=159mm #fig:dashboard}

**How live the dashboard is.** Each refresh queries Cassandra again; nothing is precomputed in Grafana. The numbers in Figure 7 are steady because the fixture has been fully replayed and the streams are stopped. With new events, freshness depends on Spark micro-batches. The `kpi_minute` trigger is 10 s, but two micro-batches recorded in Case 1 took 154.5 s (no events) and 295.4 s (4,357 events); in the driver-kill test the first micro-batch took 327.3 s for 2,498 events. In Case 1 the stateless `bronze_sink` stream processed 89–109 events/s, so the slow part is the stateful stream. Prometheus data from the driver-kill test adds detail: while the stream ran, NameNode CPU rose from about 0.09 to 0.95–1.03 cores, yet all Spark pods together sent only 24–28 KB/s on average. This fits Spark writing many small state files and waiting for each HDFS operation over the DERP relays, rather than a lack of bandwidth; the team has not run an experiment that separates the two causes. This cluster therefore did not reach near-real-time updates, and the team has not repeated the measurement with all three machines on one LAN.

**Trending products (`trending`).** The job scores each product with `view` 1, `cart` 3, `purchase` 5 and `remove_from_cart` −1 over a 10-minute window sliding every minute. It uses append mode, so only closed windows are ranked; the top 50 of every window go to Cassandra and the newest window to Redis. The run on 28 December 2026 read 5,000 events from Kafka and finished in 445 s, startup included. An independent recomputation from the source CSV **matches 1,050/1,050 rows** (21 windows × 50 products), none missing or extra, and the 50 products in Redis equal the last window. Top five products of the window 00:11–00:21 UTC:

| Rank | `product_id` | Views | Carts | Purchases | Score |
|---|---|---|---|---|---|
| 1 | 1801881 | 10 | 7 | 6 | 61 |
| 2 | 1004856 | 16 | 2 | 1 | 27 |
| 3 | 4804295 | 14 | 3 | 0 | 23 |
| 4 | 1004873 | 10 | 2 | 1 | 21 |
| 5 | 1005105 | 12 | 1 | 1 | 20 |

Spark writes the score and views; the cart and purchase counts in the table come from the source CSV to explain the score. The last event is at 00:31:48; subtracting the 10-minute watermark, the most recently closed window ends at 00:21, so the ranking always trails the newest event by about 10 minutes. The first nine windows hold less than 10 minutes of data because the fixture starts at 00:00. This run used 12 shuffle partitions, 2 executors and all Spark pods on `k3s-win2`, loaded `trending.py` through a ConfigMap because image `1.0-ab` had not been rebuilt, and contained no late events. Source data: `docs/evidence/cluster-3nodes/trending/`.

**Cluster state and resources.** After the restart all 3 nodes are `Ready`, and Kafka, Cassandra and the HDFS DataNodes each have exactly one pod per machine. The NameNode UI shows 3 DataNodes in service with 1,110 blocks each, consistent with RF 3. Prometheus reports 18.1% cluster CPU and 32.9% memory with no Spark job running; this is the idle baseline, not processing load.

![Cluster resources by namespace, collected by Prometheus in the first 15 minutes after the restart, with no Spark job running.](latex/figures/fig_resources_k3s.pdf){width=159mm #fig:resources}

![The cluster after restarting all three machines. (a) `kubectl get nodes` and the Kafka and storage pods with their nodes. (b) HDFS NameNode UI: 3 DataNodes in service, 1,110 blocks each.](latex/figures/fig_cluster_ui_k3s.pdf){width=159mm #fig:clusterui}

```{=latex}
\Needspace{16\baselineskip}
```

**Case 3: fault tolerance.**

| Scenario | Observation | Conclusion |
|---|---|---|
| Stop 1/3 HDFS DataNode (scale 3 → 2) | `Live datanodes (2)`, 1,110 under-replicated blocks but **0 missing**; `fsck` of silver HEALTHY; reading `silver/events` (413 KB) works. Scaling back to 3: all DataNodes live after 48 s; a check 90 s later showed 0 under-replicated. | Passed. Detection time was not measured because the script hung (see below); the log only has the "last contact" time. |
| Stop 2/3 Cassandra nodes (scale 3 → 1), RF 3 | Attempt 1 used `nodetool stopdaemon`: the container restarted at once, only 1 node went `DN`, proving nothing. Attempt 2: new logins were refused with `Cannot achieve consistency level LOCAL_QUORUM`. Attempt 3 opened a session first: every statement, including `CONSISTENCY ONE`, was rejected during authorization with the same `LOCAL_QUORUM` error. Each time the cluster returned to 3 `UN`, `nodetool repair` succeeded, and an `ALL` read returned the value written at `QUORUM` while all nodes were up (0.1). | Differs from the original "ONE succeeds" expectation. Cassandra 4.1 reads `system_auth` at `auth_read_consistency_level`, `LOCAL_QUORUM` by default, and caches permissions for only 2 s, so without quorum the auth layer chooses C for every authenticated user. The team did not lower this setting because it weakens security. |
| Kill 1/3 Kafka brokers (`kill -9`) while the replayer is sending | Broker 1 was killed after 1,024 records. Within about 9–16 s leadership moved to the other two brokers and all 6 partitions were down to 2 in-sync replicas. After 40 s broker 1 was running and every partition had 3 replicas again. The replayer finished all 5,000 events in 129.1 s with `delivery_errors` 0, and the end offsets grew by exactly 5,000. | Passed: 0 lost, 0 duplicated. The topic holds exactly 5,000 records, and the Spark test below reconciled those same records on 305/305 keys. No broker alert fired because the team's alert rules were not installed on the cluster. |
| Force-delete the `kpi-minute` Spark driver mid-micro-batch | Killed when `offsets/1` existed but `commits/1` did not; the log shows the write job being aborted. Spark Operator started a new driver after 20 s, on `k3s-win1` instead of `k3s-win2`. It read the HDFS checkpoint and re-ran micro-batch 1. The script saw the commit after 463 s: about 96 s until the query was running again and 363 s to process the micro-batch. The two drivers processed 2,498 + 2,496 + 6 = 5,000 events. | Passed: 305/305 keys reconcile, revenue 21,613.68 on both sides. This test wrote Parquet to HDFS; the Cassandra sink was not tested this way. |

The Kafka and Spark tests use their own topic, `shoppulse.chaos.events`, and their own lake and checkpoint, so Case 1 and Case 2 data are untouched. The Kafka test replays more slowly than Case 1 (`--speed 15` instead of `60`) so that sending continues while the broker is down. Recovery times come from script polling; the 20 s and 40 s values are accurate to within a few seconds.

![Recovery over time, drawn from the logs and Prometheus data. (a) After broker 1 dies, leadership moves away and all 6 partitions are briefly down to 2 replicas. (b) Micro-batch 1 is aborted with driver 1 and fully re-run by driver 2. (c) The NameNode uses about 1 core for as long as the stream runs.](../figures/fig06_chaos_recovery_k3s_en.pdf){width=159mm #fig:recovery}

**Resources under load.** While the stream ran, `k3s-win2` averaged 79% CPU, `k3s-win1` 28% and `k3s-mac` 7%. The load is uneven because `k3s-win2` held the NameNode and most Spark pods: the driver and one executor before the failure, both executors after it. The three Cassandra nodes rose only slightly (1.0 to 1.2–1.3 cores in total) because this test writes to HDFS. Source data: `chaos/prometheus_chaos_window.json`.

![The cluster during the tests of 19 December 2026 (UTC). (a) CPU and memory by namespace: the Kafka test at 16:46, the Spark driver killed at 17:00, where the `compute` line drops and recovers, and reconciliation from 17:10. (b) Spark UI of the new driver: two active executors, 136 completed tasks, 0 failed; Add Time is Vietnam time (UTC+7).](latex/figures/fig_chaos_k3s.pdf){width=159mm #fig:chaos}

```{=latex}
\Needspace{14\baselineskip}
```

**Operational incidents and fixes.**

| Incident | Cause | Fix |
|---|---|---|
| win2 extremely slow: load 15, `sy` 63–72%, 25–38 runnable tasks on 4 vCPUs | VirtualBox running on top of Hyper-V (`HypervisorPresent: True`) | Disabled `hypervisorlaunchtype` and Memory Integrity on that host and rebooted; the VM then failed to resume from a stale saved state (`VERR_SSM_LOAD_CONFIG_MISMATCH`), fixed with `VBoxManage discardstate`. |
| Spark Operator controller `OOMKilled` | 256 MiB limit too small when two streams are submitted together | Raised to 512 MiB request / 1 GiB limit in the Spark Operator values file. |
| Stream SparkApplications failed: `Label with key spark-role is not allowed` | Manifests declared `spark-role`, a label reserved by Spark | Removed it from the 7 stream manifests and the Airflow template; Spark adds it itself, so the PodMonitor and chaos scripts still match. |
| `hdfs-init` job failed | `hdfs dfs -setfacl` accepts only one path | Loop over `lake` and `lake-smoke`. |
| `shoppulse/*` images deleted, pods `ErrImagePull` | Mac VM disk reached 86% and k3s garbage-collected unused images | Re-imported and gave `shoppulse/*` the containerd pinned label on all 3 nodes, pruned build cache and duplicate Docker copies (disk down to 64%). |
| Grafana restarted 8 times; `kube-state-metrics` `TLS handshake timeout` | Liveness probe killed Grafana while it downloaded its plugin over the relay; API-server calls over the relay timed out | Placed both pods on the control-plane node and raised `initialDelaySeconds` to 240 (install-time override, repository values unchanged). |
| `make k8s-storage` hit its 15-minute wait | Each Cassandra node took about 12 minutes to pull its image and join over the relay | Re-ran the idempotent target to finish Postgres and the schema job. |
| `kill_datanode.sh` hung; `cassandra_cap.sh` could not stop nodes | An `until` loop using `grep -q` under `pipefail` loops forever because of SIGPIPE; `stopdaemon` is undone by Kubernetes restarts | Rewrote both scripts to follow the steps that were run by hand; the rewritten versions have not been re-run end to end on the cluster. |
| `trending` ranked the wrong window (found in a code review) | The code picked the window with the latest end time, which had just opened and did not yet hold 10 minutes of data | Switched to append mode and ranked closed windows only; the cluster run matches 1,050/1,050 rows. |
| First Kafka broker test received only 2,708 of 5,000 events | The `k3s-win2` VM rebooted by itself 42 s after broker 1 was killed, taking down broker 2 and the replayer pod running there. Broker 1 had already recovered after 18 s. Why the VM rebooted is unknown. | Counted as neither pass nor fail. The script now runs the replayer on broker 0's machine and reports "inconclusive" if any other node or broker fails; the second attempt was clean. |

**Limits.** The fixture has only 5,000 events and 32 minutes of data and the network went through relays, so no throughput or latency claim follows. Each fault test covers one type of failure on the small fixture; the Kafka and Spark tests have one passing run each and were not repeated. The team's eight alert rules and three PodMonitors (`infra/k8s/monitoring/`) were not installed on the cluster, so alerting, Kafka's own metrics and consumer lag are unverified. The full dataset, RPO/RTO after data loss or loss of the whole cluster, and a backup restore remain untested. Only arm64 image IDs were recorded; the amd64 images built on each Windows machine have no recorded digest. The fixes above were applied inside the VMs during the run and then copied back into the submitted code.

**Known limitations of this submission.** The three points below do not change the 305/305 reconciliation result:

- The team set `shuffle_partitions = 64` as the shared value for the `k8s` profile, aiming for about 128 MB per partition when batch jobs process large data. Streaming jobs share this profile, so the timings of 18–19 December correspond to 64; the value 12 in the manifests at that time had no effect and has since been corrected to match. A value of 64 is high for the 5,000-event fixture: in a separate test on 27 December, going from 64 to 12 cut the total time from 690 s to 419 s, with 305/305 keys matching in both (one run each). Planned improvement: give streaming its own permanent setting and repeat the measurement.
- The `trending` score has no per-customer limit: in the table above, one customer contributes 47 of the top product's 61 points. Proposed fix: cap the points each customer can add within a window.
- Malformed JSON records are excluded from the KPIs, but Bronze does not keep the raw string for investigation. Proposed fix: send these records to a separate dead-letter topic.

## 4. Lessons learned

The eleven lessons below follow the instructor's four-part structure. The [working lesson notes](../lessons/) retain historical experiments; the current evidence boundaries follow section 3.

### Lesson 1. Data ingestion

#### Problem Description

Batch and streaming both receive REES46 events, but Kafka offsets do not exist in CSV. Retries, duplicate source records and out-of-order arrivals can inflate metrics. Two-month real-data EDA on one machine also found missing category/brand values and a different distribution from the synthetic data. The promotion schedule is a separate synthetic input.

#### Approaches Tried

- Comparing all nine CSV fields avoids a new key, but is expensive and sensitive to formatting of prices and times.
- Random UUIDs and Kafka offsets identify deliveries but do not identify the same event in both paths.
- JSON is convenient for smoke testing; Avro adds a schema and backward-compatibility checks. They are separate wire formats, not interchangeable without testing.

#### Final Solution

Both paths derive `event_id` from the original UTC time, event type, product, user and session. Replay speed changes the monotonic sending schedule only; Kafka replay retains the original event time. Batch writes day-partitioned Parquet. The bounded Kafka smoke uses typed JSON; the producer treats delivery errors and unconfirmed messages as failures. Promotion ingestion through JDBC is separate and not a requirement for the first smoke.

**Evidence:** local fixtures verify keys, pacing and minute/category KPIs. A historical synthetic run produced 299,620 Silver rows from 300,900 Bronze rows. Section 3.2 lists the independent real-data measurements. On the three-machine k3s cluster (Section 3.3), replay sent 5,000 events with 0 delivery errors and the checkpoint recorded all 5,000 offsets over 6 partitions; a full-data run is pending.

#### Key Takeaways

Stable IDs form a cross-path contract. A key based on seconds cannot distinguish two genuine interactions with identical fields within one second when the source provides no event identifier. Document this limit and verify send, receipt and persistence independently.

### Lesson 2. Data processing with Spark

#### Problem Description

RFM and co-view pairs combine windows, aggregations and joins. A global ordering can bottleneck at one partition; co-view self-joins over events can explode. With three inputs, a poor join order or strategy adds shuffle and memory pressure.

#### Approaches Tried

- Global `ntile` gives exact ranks but limits parallelism; approximate quantiles reduce the need for one full ordering.
- A self-join is a useful small-data correctness baseline. Array operations on products grouped by session avoid pairing every underlying event.
- Fixed sort-merge makes a stable baseline. Isolate early filters and broadcast from CBO/AQE rather than attributing gains to a bundle of changes.

#### Final Solution

Use keyed windows for customer/session features, `approxQuantile` for RFM cutoffs, pivot/unpivot for funnels and a pandas UDAF for Gini. Table statistics support Catalyst CBO; AQE can combine small partitions and change a plan at runtime. Execution plans are in `docs/plans/`.

**Historical synthetic local evidence:** for 299,620 rows, three-way join variants measured 0.116 s / 5 Exchanges (naive), 0.096 s / 3 (early filters and broadcast), and 0.100 s / 3 (CBO). Comparable k3s measurements and shuffle bytes are pending.

#### Key Takeaways

Check both output equality and the physical plan. Fewer Exchanges do not guarantee lower latency when pruning, memory pressure or executor settings differ. Log cardinalities, skew and the environment.

### Lesson 3. Stream processing

#### Problem Description

Using arrival time instead of event time moves records between windows when replay is accelerated. Late input requires bounded state; restarts can replay a micro-batch and create stale or duplicate updates if sink semantics are unclear.

#### Approaches Tried

- Unbounded state accepts more historical input at the cost of memory growth.
- An aggressive watermark bounds state but more valid history must be reconciled by the batch path.
- Complete mode everywhere simplifies consumers but increases output. Choose a mode based on the table's update contract.

#### Final Solution

`bronze_sink` uses append with checkpoints. `kpi_minute` uses update, a ten-minute watermark and event-ID deduplication. `trending` uses append so that only closed windows are emitted. The complete-mode `category_summary` is a demonstration of a cumulative aggregation, not a deduplicated substitute for minute KPIs. Read the newest update per key from Parquet. Stateful session jobs use an event-time timeout and have their own acceptance boundary.

**Evidence:** local fixtures assert an admissible out-of-order case, a beyond-watermark case and the actual windows. On the three-machine k3s cluster (Section 3.3), the 5,000-event smoke matched 305/305 minute keys, also after a forced driver deletion mid-micro-batch; with 222 duplicates and 504 late records added, the 10-minute watermark gave 304/305 matching keys; `trending` matched 1,050/1,050 rows. Full data and the `sessions` job remain unmeasured.

#### Key Takeaways

Separate event time, ingest time and processing time. Subtracting a historical watermark from the current time is not network latency. Claim exactly-once only for the sink and recovery scenario actually verified.

### Lesson 4. Data storage

#### Problem Description

CSV and JSON are easy to share but read unnecessary bytes for narrow queries. Streams create small files. Layout, key representation and repeated string fields affect storage and scan costs.

#### Approaches Tried

- CSV/JSON are convenient for inspection but provide poor column pruning.
- Parquet Snappy is a useful CPU/size baseline; ORC Zlib or Parquet Gzip may compress more at a different query cost.
- Sorting by session and time, compact binary IDs and Zstd can reduce size without necessarily speeding up every query.

#### Final Solution

Design a Bronze/Silver/Gold HDFS lake with date partitions for event tables. Control small files and compact only closed output; do not rewrite files under an active sink or checkpoint. A format trial does not establish a retention policy.

**Evidence:** one synthetic local benchmark used 82.47 MB for CSV and 20.32 MB for Parquet Snappy. A separate real-data local experiment on 6,395,377 REES46 records from 17 November 2019 used 567.1 MB for unsorted Snappy, 291.7 MB for sorted binary Snappy and 242.4 MB for sorted Zstd with string IDs. On the three-machine k3s cluster (Section 3.3), HDFS RF 3 (120 blocks in `/shoppulse/lake-smoke`, `fsck` HEALTHY; 1,110 blocks per DataNode across all of HDFS, 0 missing after losing 1/3 DataNode) and Cassandra RF 3 were verified at 5,000 events; full-data HDFS throughput and federated Trino query times remain unmeasured.

#### Key Takeaways

Select a format for the workload and measure size, writes, narrow scans and lookups separately. Do not extrapolate the 57.3% reduction from one local day to the entire dataset or HDFS.

### Lesson 5. System integration

#### Problem Description

The pipeline crosses multiple runtimes, connectors and endpoint types. The Python worker can pick a different interpreter despite the driver having the right dependencies. A slow backend can delay many serving requests.

#### Approaches Tried

- Static addresses and runtime connector downloads are easy to start with but fragile across environments and network conditions.
- Per-request timeouts cap one wait but do not stop many requests from reaching the same broken dependency.
- Profile configuration, auditable image digests and circuit breaking isolate responsibilities; they still require service-by-service verification.

#### Final Solution

Use the same Python 3.11 for local driver and worker and Java 17. Keep endpoint and storage settings in local/k8s profiles. Verify real Spark Operator, Kafka connector and HDFS versions before accepting a cluster deployment. The API has a fail-fast path and bounded fallback; fallback is not equivalent to fresh data.

**Evidence:** the local launcher pins both interpreters and local API tests exercise module-level error handling. On the three-machine k3s cluster (Section 3.3), real logs verify CoreDNS, Strimzi/Spark Operator/kube-prometheus-stack charts, Spark–Kafka SCRAM–HDFS–Cassandra integration and Grafana; API load balancing and Trino on the cluster remain unmeasured.

#### Key Takeaways

Diagnose integration in order: interpreter, connector/JAR, DNS/credentials, then read/write. Label degraded results rather than treating one successful fallback response as system availability.

### Lesson 6. Performance optimization

#### Problem Description

No join or cache configuration works best for every workload. Python UDF overhead, shuffle, skew and unnecessary caching can consume time and memory.

#### Approaches Tried

- Compare Python UDF, pandas UDF and equivalent native expressions.
- Compare sort-merge, small-table broadcast and bucketed layouts instead of broadcasting indiscriminately.
- Compare AQE against a fixed baseline; cache only reused data. Salting may redistribute hot keys at the cost of expanding input.

#### Final Solution

`batch/optimization.py` records benchmark variants, timing and plans. Prefer native expressions where semantics match; broadcast only small dimensions; use day pruning to avoid scanning all history.

**Historical synthetic local evidence:** Python UDF 1.331 s, pandas UDF 0.689 s, native 0.263 s. Sort-merge 1.120 s / 3 Exchanges, broadcast 0.496 s / 2, bucketed 0.537 s / 1. AQE changed 1.048 to 0.266 s in that trial; these are not cluster timings.

#### Key Takeaways

Record medians, repetition counts and warm/cold conditions, and verify equal outputs before claiming speedup. Inspect shuffle bytes, skew and the physical plan as well as wall time.

### Lesson 7. Monitoring and debugging

#### Problem Description

Producer completion does not prove consumer completion. A Running pod can still lag behind the final offsets. During historical replay, the watermark can lag wall time by years without any network failure.

#### Approaches Tried

- Manual Spark UI and logs are useful for debugging but may lose context after a restart.
- A console sink helps inspect a few rows, not collect durable evidence.
- A listener, metrics and structured logs are less manual but scraping, thresholds, storage cost and access still need validation.

#### Final Solution

Track input/processed rows, late rows, micro-batch duration, per-partition Kafka offsets and checkpoints. Match ingest timestamps to processing observations for operational latency, and report watermark separately as event-time progress. Tie logs to source/run versions and omit secrets and raw identifiers.

**Evidence:** listener/metrics code and dashboard configuration exist. On the three-machine cluster, kube-prometheus-stack was installed and Grafana read KPIs directly from Cassandra (Section 3.3); debugging relied on `kubectl describe`, driver logs and HDFS checkpoints. Per-pod Prometheus data showed that the extra load in the storage layer came from the NameNode, not Cassandra, which the per-namespace chart hides. The team's alert rules and PodMonitors were not installed on the cluster, so there is no real alert or consumer-lag trace; logs are not yet aggregated.

#### Key Takeaways

Correlate observations by timestamp and run ID. Locate the bottleneck at source, consumption, processing or sink before changing settings. Neither producer logs nor a dashboard screenshot alone prove end-to-end completion.

### Lesson 8. Scaling

#### Problem Description

A single-machine run does not predict network cost, PVC use or quota admission on multiple nodes. Running batch and stream concurrently can compete for CPU/RAM and prevent pods from being admitted.

#### Approaches Tried

- Vertical scaling is easy to control but does not demonstrate multi-node placement or resilience.
- Static allocation gives a stable reference; dynamic allocation and HPA need load evidence.
- Measure strong scaling on fixed input and weak scaling with input size growing alongside resources.

#### Final Solution

Finish the small batch jobs and wait for quota to be released before the two streaming jobs in the bounded experiment. Record admitted requests and limits, node allocatable capacity, placement and PVC use. Compare strong/weak scaling on a pinned source version and check throughput and output differences.

**Evidence:** local real-data Parquet layout figures are not a scaling curve. Quota arithmetic is an admission estimate, not actual use. Measured use with one stream (Section 3.3) points to pod placement as the bottleneck: `k3s-win2` ran at 79% CPU and `k3s-mac` at 7%, so adding executors without spreading the pods may not help. Cluster throughput, HPA behavior and scaling curves are pending.

#### Key Takeaways

Separate requested, admitted and used resources. Change one factor at a time and do not extrapolate smoke behavior or one-day storage improvements to an entire cluster.

### Lesson 9. Data quality and testing

#### Problem Description

Batch and streaming can drift on zero-price purchases, event types, missing IDs and timestamps. Aggregate row counts can hide offsetting errors. Trial outputs can also overwrite real evidence when report directories are shared.

#### Approaches Tried

- Duplicated rules are fast to write but diverge. Manual notebook checks are hard to reproduce.
- Unit tests constrain schema and quality behavior, and file integration tests exercise event time; cluster tests additionally need Kafka offsets, restart and sink evidence.
- Compare each key and document any excluded windows rather than accepting totals as proof.

#### Final Solution

Share quality rules, quarantine invalid Silver records, deduplicate by ID and retain counts for input, output and rejection. Keep scratch writes away from historical benchmarks. A wildcard promotion test compares both `promo_campaign_id` and `discount_pct` as well as row counts.

**Evidence:** on 3,293,467 real local input records across two days with a synthetic promotion schedule, the missed matches fell from 2,733 to zero without changing the compared Silver row counts. File tests do not establish Kafka/HDFS durability or real-cluster recovery.

#### Key Takeaways

A test only supports the input, environment and assertions it exercises. Use explicit evidence categories and do not mark a result passed without supporting artifacts.

### Lesson 10. Security and governance

#### Problem Description

Behavioral data contains user and session identifiers. Tokens, credentials and cluster configuration can leak through collected logs. A private network does not replace service-level access control.

#### Approaches Tried

- Replicating raw identifiers into all layers simplifies lookups but expands access.
- Kerberos and mTLS are stronger options but have not been accepted in this scope; a private network is not application-layer encryption.
- Role separation, external secrets and aggregated evidence reduce exposure, subject to authorization testing.

#### Final Solution

Restrict raw data; derive salted keys in Silver. This is pseudonymization, not a guarantee of anonymity. Separate producer and consumer identities, use Kafka ACLs/NoSQL roles and keep secrets out of source control. Publish only redacted configuration, logs and aggregates to authorized readers.

**Evidence:** hashing and API checks are local; on the three-machine k3s cluster (Section 3.3), Kafka SCRAM and Cassandra authentication (`PasswordAuthenticator`, `shoppulse_writer`/`dashboard_reader` roles) ran end to end, while explicit denied-access tests, end-to-end audit logging and effective cluster network policies remain to be validated.

#### Key Takeaways

Verify both allowed and denied paths on an authorized test cluster. State retention and sharing rules. Hashing one field does not establish compliance or anonymity.

### Lesson 11. Fault tolerance and recovery

#### Problem Description

A broker, driver or node can fail during sending and writes. Replication protects against some hardware failures but does not restore accidentally deleted data. A checkpoint alone is not enough to prevent duplicate sink effects.

#### Approaches Tried

- Replication alone does not give an independent restore point after deletion or metadata corruption.
- Two complete clusters add redundancy but consume more machines and operational effort.
- Replay, checkpoints, idempotent sinks and lightweight backups form a design; RPO/RTO require experiments.

#### Final Solution

Define recovery boundaries for producer acknowledgements, Spark offset/state and the sink. Measure failure and recovery times, missing and duplicate records and when processing stabilizes. Backups/snapshots need a restore drill. Separate the baseline smoke from fault tests, which require approval on a dedicated cluster.

**Evidence:** local file tests exercise reruns and check for unexpected rows in the tested sinks. On the three-machine cluster (Section 3.3): losing 1/3 DataNode gave 0 missing blocks while reads continued; `kpi-minute` restarted from its checkpoint after a forced driver deletion mid-micro-batch and then reconciled 305/305 keys (new driver in 20 s); killing 1/3 Kafka brokers during sending lost and duplicated none of the 5,000 events (3 replicas back after 40 s); losing 2/3 Cassandra nodes made the auth layer reject every statement, `ONE` included, and repair brought the three replicas back to one value. Backup restoration and RPO/RTO after data loss or loss of the whole cluster remain unmeasured.

#### Key Takeaways

Distinguish restart logic tests from distributed resilience. Report failures and missing/duplicate counts, not just uptime. Never equate replication with backup or claim zero data loss without checking the sink.

## References and contributions

- [Instructor's project guidelines](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing#guidelines-for-milestone-project), [REES46 dataset](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store), [team repository](https://github.com/b1nhluong/Big-data-project).
- Armbrust et al., *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark*, SIGMOD 2018. Hu, Koren and Volinsky, *Collaborative Filtering for Implicit Feedback Datasets*, ICDM 2008.
- Team members: Nguyen Hoang Gia Minh (20235532), Luong Thanh Binh (20235480), Trinh Hoang Anh (20235476), Nguyen Hoang Long (20235524), Nguyen Thanh Vinh (20235576). Workstreams: platform/ingestion, batch, streaming, analytics, serving/testing.

## Appendix. Synthetic experiments

![Local Spark and storage formats on 299,620 synthetic rows: [optimization](../../benchmarks/results/optimization.json) reports medians of three runs; [format timings](../../benchmarks/results/format_benchmark.json) are from one run per format.](../figures/fig04_spark_optimization_sample300k_en.pdf){width=159mm #fig:spark}

```{=latex}
\clearpage
```

### Prediction, recommendation and GraphFrames

![The two ML tasks share a source fixture of roughly 300,000 events. GraphFrames 0.12.2 was verified on a separate fixture of 15,000 source events. All data are synthetic and all runs local.](../figures/fig05_ml_and_graphframes_sample_en.pdf){width=159mm #fig:ml}

Sources: [purchase prediction](../../benchmarks/results/ml_propensity.json), [ALS recommendations](../../benchmarks/results/ml_als.json), [GraphFrames verification](../../benchmarks/results/ml_product_graph_graphframes_local.json).
