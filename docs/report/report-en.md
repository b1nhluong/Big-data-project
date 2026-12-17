# ShopPulse: technical report (IT4931 / IT4043E)

**Team:** five members. **Instructor:** Dr. Viet-Trung Tran. **Status:** awaiting evidence from a real k3s cluster.

## 1. Problem and scope

ShopPulse processes e-commerce view, cart and purchase events. The speed layer produces per-minute KPIs, while the batch layer cleans and aggregates historical data. The first acceptance question is whether batch and streaming agree on one shared input for each UTC minute and category, using the same quality rules and deduplication. Recommendations, abandoned-cart alerts, bot detection and forecasting are extensions and require separate evidence.

The historical REES46 dataset is from one marketplace. Two months account for 109,950,743 bronze records in the team's local run. Volume calls for Spark and compressed columnar data; variable replay speed motivates a queue; CSV, JSON and Parquet serve distinct roles; missing categories, duplicate records and late inputs motivate quality rules. Purchase-event share is not user or session conversion. The promotion schedule is synthetic, not supplied by REES46.

## 2. Architecture and design

The reference flow uses the same small source CSV for a Spark batch path and a Kafka replay path. Batch writes bronze, silver and gold; Structured Streaming writes bronze and minute-level KPIs. Replay pacing changes while the original event time and event ID remain unchanged. A fair comparison joins on UTC minute and category and reads only the newest update per key.

| Component | Role and evidence status |
|---|---|
| Spark batch and Structured Streaming | Local evidence covers file input, Parquet and streaming fixtures. Real Kafka-to-HDFS end-to-end execution remains pending. |
| Kafka, HDFS, k3s | Code and manifests exist. Real cluster placement, replication, authentication and resilience remain unverified. |
| Serving, NoSQL and visualization | Cassandra, Redis, Trino and dashboard/API are part of the design and codebase. The bounded A+B smoke writes KPI Parquet on HDFS; it does not validate these services. |
| Advanced analytics | MLlib, GraphFrames, statistics and time-series modules have local examples. No result from a real-cluster run of the submission has been collected. |

![Target architecture, not an as-deployed diagram](latex/figures/fig_architecture_en.pdf)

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
| Separate Parquet layout experiment, 17 November | 6,395,377 records, 567.1 to 242.4 MB, a 57.3% reduction for that experiment only. |

Sources: `benchmarks/results/csv_to_parquet.json`, `silver_dq.json`, `bronze_layout.json` and `docs/eda.md`. These are preserved historical measurements, not a new run of the submission code. Do not draw conclusions from the old promotion match rate without rechecking marketplace-wide matches.

**New local Silver verification, separate from historical figures:** `python -m batch.silver --dates 2019-10-10,2019-11-11` ran on two real REES46 bronze days with a synthetic marketplace-wide promotion dimension. 3,293,467 rows in → 3,290,252 Silver rows, with 3,215 duplicate keys removed. Previously missed eligible records fell from 1,064 to 0 and from 1,669 to 0, with unchanged per-day Silver row counts between the two versions. This checks join logic, not actual promotion effectiveness. The de-identified aggregate is in `benchmarks/results/silver_promo_validation_local.json`.

### 3.3 Real cluster with real data: pending

| What to collect | Status |
|---|---|
| Environment | Pending. Capture versions, image digests, resource requests, actual pod placement, PVC/replicas and HDFS checks. |
| Batch and Kafka replay | Pending. Verify the same input checksum, producer completion and zero delivery errors, Kafka offsets by partition, Spark checkpoints and output counts. |
| Per-minute agreement | Pending. Compare all keys and values, record missing, extra and differing keys, and distinguish the no-fault baseline from separate watermark/recovery trials. |
| Serving, visualizations, ML, scaling, security and resilience | Pending. Provide independent evidence for each. No local figure substitutes for these runs. |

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

**Evidence:** local fixtures verify keys, pacing and minute/category KPIs. A historical synthetic run produced 299,620 Silver rows from 300,900 Bronze rows. Section 3.2 lists the independent real-data measurements. Kafka offsets and durable receipt on k3s are pending.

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

`bronze_sink` uses append with checkpoints. `kpi_minute` uses update, a ten-minute watermark and event-ID deduplication. The complete-mode `category_summary` is a demonstration of a cumulative aggregation, not a deduplicated substitute for minute KPIs. Read the newest update per key from Parquet. Stateful session jobs use an event-time timeout and have their own acceptance boundary.

**Evidence:** local fixtures assert an admissible out-of-order case, a beyond-watermark case and the actual windows. Historical aggregate agreement does not prove every minute, every output mode's deduplication or recovery through a real k3s incident.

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

**Evidence:** one synthetic local benchmark used 82.47 MB for CSV and 20.32 MB for Parquet Snappy. A separate real-data local experiment on 6,395,377 REES46 records from 17 November 2019 used 567.1 MB for unsorted Snappy, 291.7 MB for sorted binary Snappy and 242.4 MB for sorted Zstd. Replicated HDFS and federated query times have not been measured.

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

**Evidence:** the local launcher pins both interpreters and local API tests exercise module-level error handling. Cluster DNS, chart compatibility, load balancing and authentication require real run evidence.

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

**Evidence:** listener/metrics code and dashboard configuration exist. A real-cluster lag trace, alert calibration and log aggregation have not been measured.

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

**Evidence:** local real-data Parquet layout figures are not a scaling curve. Quota arithmetic is an admission estimate, not measured CPU/RAM utilization. Cluster throughput, HPA behavior and scaling curves are pending.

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

**Evidence:** hashing and API checks are local. Denied-access tests, end-to-end audit logging and effective cluster network policies remain to be validated.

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

**Evidence:** local file tests exercise reruns and check for unexpected rows in the tested sinks. Broker/driver/DataNode/Cassandra recovery, placement, backup restoration and real RPO/RTO remain unmeasured.

#### Key Takeaways

Distinguish restart logic tests from distributed resilience. Report failures and missing/duplicate counts, not just uptime. Never equate replication with backup or claim zero data loss without checking the sink.

## References and contributions

- [Instructor's project guidelines](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing#guidelines-for-milestone-project), [REES46 dataset](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store), [team repository](https://github.com/b1nhluong/Big-data-project).
- Armbrust et al., *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark*, SIGMOD 2018. Hu, Koren and Volinsky, *Collaborative Filtering for Implicit Feedback Datasets*, ICDM 2008.
- Roles: platform/ingestion, batch, streaming, analytics, serving/testing. Complete group details, student identifiers and each member's evidence before submission.
- The code started from AI-assisted material. The team is responsible for verification, authorship disclosures and the evidence presented here.
