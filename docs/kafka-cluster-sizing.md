# Kafka Cluster Sizing for Tempo

This document provides guidance for sizing a Kafka cluster when running Tempo in microservices mode with Kafka as the durable write-ahead log (WAL).

## Architecture Overview

In microservices mode, Tempo uses Kafka as a durable buffer between the distributor and downstream consumers:

```
Distributor (producer)
       |  writes PushBytesRequest (protobuf)
       v
   Kafka Topic (e.g. "tempo-ingest")
   +-- Partition 0
   +-- Partition 1
   +-- ... (configurable, default: 1000)
       |
   +---+------------------+
   |   |                  |
   v   v                  v
Block-Builder   Live-Store   Metrics-Generator
(-> storage)    (-> memory)  (-> derived metrics)
```

### Consumer Groups

Three independent consumer groups read from the same topic. Each maintains its own offsets but does **not** add storage overhead -- only read I/O.

| Consumer Group | Component | Purpose | Partition Assignment |
|---|---|---|---|
| `block-builder` | Block-Builder | Writes traces to long-term storage (Parquet blocks) | Static (1 per instance) |
| per-instance ID | Live-Store | Keeps recent traces in memory for queries | Per availability zone |
| `metrics-generator` | Metrics-Generator | Derives span metrics, service graphs | Cooperative sticky rebalancing |

### Producer Configuration (set by Tempo)

| Setting | Default | Notes |
|---|---|---|
| Acks | All ISR (`AllISRAcks`) | Waits for all in-sync replicas before acknowledging |
| Linger | 50 ms | Batches records for up to 50ms before sending |
| Max in-flight requests/broker | 10 | Concurrent produce requests per broker |
| Max record size | ~16 MB | Large traces are split into multiple records |
| Max buffered bytes | 1 GB | Per distributor instance |
| Idempotent writes | Disabled | Duplicates handled by compactor |
| Compression | Not configured | Must be set at topic/broker level |

## Recommended Kafka Topic Configuration

```properties
# Topic: tempo-ingest (or as configured in ingest.kafka.topic)
num.partitions=200
replication.factor=3
min.insync.replicas=2
retention.ms=86400000        # 24 hours
compression.type=zstd        # or snappy for lower CPU
segment.bytes=1073741824     # 1 GB segments
cleanup.policy=delete
```
## T-Shirt Sizes

Kafka cluster sizing follows t-shirt sizes inspired by [LokiStack sizing](https://docs.redhat.com/en/documentation/red_hat_openshift_logging/6.2/html/configuring_logging/configuring-lokistack-storage). All sizes assume:

- Combined controller+broker roles (KRaft mode)
- ZSTD compression at topic level (~0.35x ratio on protobuf trace data)
- 24-hour retention

Both RF2 and RF3 are viable options. Kafka is a transient buffer in Tempo — data is durable in object storage once consumed. LokiStack uses RF2 for all production sizes in a similar pattern.

### Replication Factor Trade-offs

| | RF2 (`min.insync.replicas=1`) | RF3 (`min.insync.replicas=2`) |
|---|---|---|
| **Data copies** | 2 | 3 |
| **Broker failure tolerance (reads)** | 1 | 2 |
| **Broker failure tolerance (writes)** | 1 (ISR can drop to 1) | 1 (ISR can drop to 2, still meets min ISR) |
| **Simultaneous broker failures before data loss** | 2 (both replicas must fail) | 3 (all replicas must fail) |
| **Risk during single broker failure** | No redundancy left — a second failure causes data loss | 1 replica of redundancy remains |
| **Disk cost** | Baseline | +50% vs RF2 |
| **CPU/Memory cost** | Baseline | +25-30% vs RF2 (more replication I/O) |
| **Network overhead** | 1 replication stream per partition | 2 replication streams per partition |
| **Recovery time after broker failure** | Faster (less data to replicate) | Slower (more data to replicate) |

**When RF2 is appropriate:**
- Kafka is used as a short-lived buffer, not as long-term storage
- Consumers (block-builder, live-store, metrics-generator) are keeping up with low lag
- A brief gap in trace data during a double failure is acceptable (observability data, not transactional)
- Cost efficiency is a priority

**When RF3 is preferred:**
- Strict durability requirements even during broker failures
- Broker maintenance windows are long or frequent (rolling restarts, upgrades)
- Consumer lag is high, meaning data sits in Kafka longer before being consumed
- The environment cannot tolerate any trace data loss

### Impact on Rolling Upgrades and Restarts

Rolling upgrades (Kafka version upgrades, config changes, certificate rotation) require restarting brokers one at a time. During each restart, partitions hosted on that broker lose one replica.

**RF2**: When a broker is restarting, its partitions drop to a single replica (ISR=1). Writes continue since `min.insync.replicas=1` is satisfied, but there is **zero redundancy** for the duration of the restart. If the remaining replica also fails during this window, data is lost. With a 3-broker cluster, roughly one third of partitions are in this vulnerable state during each broker restart.

**RF3**: When a broker is restarting, its partitions still have 2 replicas (ISR=2). Writes continue since `min.insync.replicas=2` is satisfied, and **one replica of redundancy remains**. A second concurrent failure would reduce ISR below 2, blocking writes but not losing data. Data loss requires all 3 replicas to fail simultaneously.

| Scenario | RF2 | RF3 |
|---|---|---|
| Normal operation | 1 failure tolerance | 2 failure tolerance |
| During rolling restart (1 broker down) | **0 failure tolerance** | 1 failure tolerance |
| During rolling restart (2 brokers down) | **Data loss risk** | **0 failure tolerance, writes blocked** |

This is the strongest argument for RF3 in production — rolling restarts are routine, and each one creates a window where RF2 has no safety margin.

**Note on partitions**: Tempo defaults to 1000 partitions (`--kafka.auto-create-topic-default-partitions`), regardless of deployment size. The partition counts listed below are recommendations for right-sizing. Fewer partitions reduce metadata overhead on Kafka controllers and the number of open file handles. Override the default by setting the config flag or pre-creating the topic with the desired partition count.

Sizing methodology:

```
sustained_throughput = daily_ingest / 86400
total_broker_io_per_broker = (sustained_throughput × RF + sustained_throughput × num_consumers) / num_brokers

total_disk = daily_ingest × compression_ratio × RF × overhead
           = daily_ingest × 0.35 × RF × 1.1
```

**CPU**: Kafka is rarely CPU-bound — disk and network are the typical bottlenecks ([Apache Kafka: Hardware and OS](https://kafka.apache.org/documentation/#hwandos)). However, ZSTD compression adds significant CPU overhead. [Cloudera benchmarks](https://docs-archive.cloudera.com/HDPDocuments/HDF3/HDF-3.1.1/bk_planning-your-deployment/content/ch_hardware-sizing.html) estimate ~75 MB/s throughput per 8-core node as a conservative baseline. With ZSTD compression overhead, we use ~50 MB/s per 8-core node (~6 MB/s per core). The replication factor affects CPU because each additional replica adds replication I/O that brokers must handle.

**Memory**: [Confluent recommends](https://docs.confluent.io/platform/current/kafka/deployment.html) JVM heap of 4-6 GB (never more than 8 GB) with the remainder allocated to OS page cache. The minimum page cache should cover `write_throughput_per_broker × 30 seconds` to buffer active readers and writers. For production workloads, Confluent recommends a minimum of 32 GB total RAM per broker. Kafka relies heavily on page cache — consumers reading from the tail of the log read from memory, not disk. RF affects memory indirectly: higher RF means more replication writes per broker, requiring more page cache to keep recent data in memory.

**Network**: Network is frequently the bottleneck in Kafka clusters ([Apache Kafka: Hardware and OS](https://kafka.apache.org/documentation/#hwandos)). Each broker handles inbound traffic (producer writes + follower replication) and outbound traffic (leader replication + consumer reads) simultaneously. Tempo does **not** configure producer-side compression, so producer → broker traffic is **uncompressed**. Replication between brokers and consumer reads are compressed (when topic-level compression is configured). With ZSTD compression, replication and consumer traffic is ~0.35x the raw ingest rate.

```
per_broker_inbound  = sustained / num_brokers                                        # producers (uncompressed)
                    + sustained × compression_ratio × (RF-1) / num_brokers           # follower replication (compressed)

per_broker_outbound = sustained × compression_ratio × (RF-1) / num_brokers           # leader replication (compressed)
                    + sustained × compression_ratio × num_consumers / num_brokers    # consumer reads (compressed)
```

Target ≤70% NIC utilization at sustained throughput to leave headroom for bursts (2-3x) and partition rebalancing. Consumer reads from the tail of the log hit page cache (no disk I/O) but do consume network bandwidth.

**References**:
- [Apache Kafka: Hardware and OS](https://kafka.apache.org/documentation/#hwandos)
- [Confluent: Running Kafka in Production](https://docs.confluent.io/platform/current/kafka/deployment.html)
- [AWS: Best practices for right-sizing Kafka clusters](https://aws.amazon.com/blogs/big-data/best-practices-for-right-sizing-your-apache-kafka-clusters-to-optimize-performance-and-cost/)
- [Cloudera: Hardware Sizing Recommendations](https://docs-archive.cloudera.com/HDPDocuments/HDF3/HDF-3.1.1/bk_planning-your-deployment/content/ch_hardware-sizing.html)
- [Strimzi: Optimizing Kafka broker configuration](https://strimzi.io/blog/2021/06/08/broker-tuning/)

### 1x.pico

For minimal production or pre-production environments with very low trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 50 GB/day |
| **Sustained throughput** | ~0.6 MB/s |
| **Write throughput** | ~1.2 MB/s (RF2) / ~1.8 MB/s (RF3) aggregate |
| **Read throughput (3 consumers)** | ~1.8 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 20-30 |

At this scale (~1 MB/s total I/O per broker), resources are at baseline minimums regardless of RF.

| Resource | Per Broker | Total (3 Brokers) | Notes |
|---|---|---|---|
| CPU | 1 core | **3 cores** | Well below CPU threshold |
| Memory | 4 GB | **12 GB** | JVM 2 GB + page cache + OS |
| Network | 1 Gbps | | ~3 Mbps per broker — minimal |
| Disk (RF2) | 13 GB | **40 GB** | |
| Disk (RF3) | 20 GB | **60 GB** | |

### 1x.extra-small

For small development or staging environments with low trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 100 GB/day |
| **Sustained throughput** | ~1.2 MB/s |
| **Write throughput** | ~2.4 MB/s (RF2) / ~3.5 MB/s (RF3) aggregate |
| **Read throughput (3 consumers)** | ~3.5 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 30-50 |

At this scale (~2 MB/s total I/O per broker), resources are at baseline minimums regardless of RF.

| Resource | Per Broker | Total (3 Brokers) | Notes |
|---|---|---|---|
| CPU | 1 core | **3 cores** | Well below CPU threshold |
| Memory | 8 GB | **24 GB** | JVM 4 GB + page cache + OS |
| Network | 1 Gbps | | ~6 Mbps per broker — minimal |
| Disk (RF2) | 27 GB | **80 GB** | |
| Disk (RF3) | 40 GB | **120 GB** | |

### 1x.small

For production environments with moderate trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 500 GB/day |
| **Sustained throughput** | ~5.8 MB/s |
| **Write throughput** | ~11.6 MB/s (RF2) / ~17.4 MB/s (RF3) aggregate |
| **Read throughput (3 consumers)** | ~17.4 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 50-100 |

Total I/O per broker: ~10 MB/s (RF2) / ~12 MB/s (RF3). Still moderate — CPU and memory difference between RF2 and RF3 is minor.

| Resource | Per Broker | Total (3 Brokers) | Notes |
|---|---|---|---|
| CPU | 2 cores | **6 cores** | ~12 MB/s is well within Cloudera's 75 MB/s per 8-core |
| Memory | 16 GB | **48 GB** | JVM 6 GB + ~10 GB page cache |
| Network | 1 Gbps | | ~27 Mbps per broker sustained, ~80 Mbps peak |
| Disk (RF2) | 130 GB | **400 GB** | |
| Disk (RF3) | 200 GB | **600 GB** | |

### 1x.medium

For production environments with high trace volume. This is the primary sizing target for the 2 TB/day scenario described above.

| | Value |
|---|---|
| **Ingest rate** | up to 2 TB/day |
| **Sustained throughput** | ~23.7 MB/s |
| **Write throughput** | ~47 MB/s (RF2) / ~71 MB/s (RF3) aggregate |
| **Read throughput (3 consumers)** | ~71 MB/s aggregate |
| **Brokers** | 3-5 |
| **Partitions** | 100-200 |

At this scale, RF affects CPU and memory. RF3 generates 50% more replication I/O per broker than RF2, requiring more CPU for network/disk handling and more page cache for replication data.

3-broker cluster:

Total I/O per broker: ~40 MB/s (RF2) / ~47 MB/s (RF3).

| Resource | Per Broker (RF2) | Total (RF2) | Per Broker (RF3) | Total (RF3) |
|---|---|---|---|---|
| CPU | 6 cores | **18 cores** | 8 cores | **24 cores** |
| Memory | 32 GB | **96 GB** | 32 GB | **96 GB** |
| Network | 1 Gbps | | 1-10 Gbps | |
| Disk | 530 GB | **1.6 TB** | 770 GB | **2.3 TB** |

Network: ~85 Mbps per broker (RF2) / ~110 Mbps (RF3) sustained, ~255-330 Mbps peak. 1 Gbps is sufficient with compression; 10 Gbps recommended for RF3 to handle bursts and partition rebalancing.

Memory: 32 GB per broker is Confluent's production minimum (JVM 6 GB + ~24 GB page cache + OS). Sufficient for both RF2 and RF3 at this throughput since consumers read from the tail.

5-broker cluster:

Total I/O per broker: ~24 MB/s (RF2) / ~28 MB/s (RF3).

| Resource | Per Broker (RF2) | Total (RF2) | Per Broker (RF3) | Total (RF3) |
|---|---|---|---|---|
| CPU | 4 cores | **20 cores** | 4 cores | **20 cores** |
| Memory | 16 GB | **80 GB** | 32 GB | **160 GB** |
| Network | 1 Gbps | | 1 Gbps | |
| Disk | 320 GB | **1.6 TB** | 460 GB | **2.3 TB** |

Network: ~51 Mbps per broker (RF2) / ~66 Mbps (RF3) sustained, ~153-198 Mbps peak. 1 Gbps is sufficient for both RFs.

### Summary

| Size | Ingest Rate | Brokers | Partitions | Total CPU | Total Memory | Network | Total Disk (RF2) | Total Disk (RF3) |
|---|---|---|---|---|---|---|---|---|
| **1x.pico** | up to 50 GB/day | 3 | 20-30 | 3 cores | 12 GB | 1 Gbps | 40 GB | 60 GB |
| **1x.extra-small** | up to 100 GB/day | 3 | 30-50 | 3 cores | 24 GB | 1 Gbps | 80 GB | 120 GB |
| **1x.small** | up to 500 GB/day | 3 | 50-100 | 6 cores | 48 GB | 1 Gbps | 400 GB | 600 GB |
| **1x.medium (3-node)** | up to 2 TB/day | 3 | 100-200 | 18 (RF2) / 24 (RF3) cores | 96 GB | 1-10 Gbps | 1.6 TB | 2.3 TB |
| **1x.medium (5-node)** | up to 2 TB/day | 5 | 100-200 | 20 cores | 80 (RF2) / 160 (RF3) GB | 1 Gbps | 1.6 TB | 2.3 TB |

## Comparison with AMQ Streams Generic Sizing

The [AMQ Streams sizing recommendations](https://access.redhat.com/solutions/4205851) provide generic Kafka cluster sizing for multi-tenant, general-purpose workloads. The Tempo-specific sizes above are intentionally smaller because Tempo's Kafka usage is narrower in scope. This section documents the key differences.

### Side-by-Side Comparison

| Resource | AMQ Streams Small (prod) | AMQ Streams Large (prod) | AMQ Streams Dev | Tempo 1x.small | Tempo 1x.medium (3-node RF3) |
|---|---|---|---|---|---|
| CPU per broker | 12+ cores | 12+ cores | 1 core | 2 cores | 8 cores |
| Memory per broker | 64 GB+ | 64 GB+ | 2 GB+ | 16 GB | 32 GB |
| Disk per broker | 1 TB+ | 1 TB+ | 100 GB+ | 130-200 GB | 530-770 GB |
| KRaft controllers | 4+ cores, 8 GB+ (dedicated) | 4+ cores, 16 GB+ (dedicated) | 1+ core, 1 GB+ | Combined with broker | Combined with broker |

### Why Tempo Sizes Are Smaller

1. **Single-purpose workload.** AMQ Streams sizes for arbitrary multi-tenant Kafka clusters with many topics, diverse producers, and varying consumer patterns. Tempo uses a single topic with one known producer (the distributor), three consumer groups, and a predictable message format (protobuf-encoded traces).

2. **Low retention.** AMQ Streams sizes assume arbitrary retention policies. Tempo uses Kafka as a short-lived buffer with 24-hour retention. Data is durable in object storage once consumed — Kafka is not the source of truth. This dramatically reduces disk requirements.

3. **Consumers read from the tail.** Tempo's consumers (block-builder, live-store, metrics-generator) are designed to keep up with producers. Consumer lag is typically low, meaning reads hit page cache rather than disk. This reduces both disk I/O and the memory needed for page cache compared to workloads with high consumer lag.

4. **Predictable throughput.** Trace ingest rates are relatively stable and bounded by the number of instrumented services. Unlike event-driven systems with unpredictable spikes, Tempo's ingest load is proportional to request traffic, which changes gradually.

### Areas Where Tempo Sizes May Be Aggressive

1. **CPU at small sizes.** AMQ Streams recommends 12+ cores per broker even for small production clusters. Our pico (1 core) and extra-small (1 core) sizes are well below this. Kafka needs CPU for JVM garbage collection, network thread handling, log segment rolling, and — critically — ZSTD compression when configured at the topic level. At very low throughput this is acceptable, but operators should monitor broker CPU and increase if compression overhead or GC pauses become visible.

2. **Memory at small sizes.** AMQ Streams recommends 64 GB+ for production brokers. Our pico (4 GB) and extra-small (8 GB) sizes rely on Tempo's low consumer lag to keep reads in page cache. If consumer lag grows (e.g., block-builder is slow), these sizes may not have enough page cache and brokers will fall back to disk reads. The medium size (32 GB) aligns with [Confluent's production minimum](https://docs.confluent.io/platform/current/kafka/deployment.html).

3. **Combined controller+broker roles.** AMQ Streams recommends dedicated KRaft controllers with 4+ cores and 8+ GB. Our sizes combine controller and broker roles on the same nodes. This is acceptable for clusters with fewer than 200 partitions, but at higher partition counts the controller metadata workload can compete with broker I/O. If partition counts grow beyond the recommended ranges, consider separating controller and broker roles.
