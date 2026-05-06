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

## Sizing Example: 2 TB/day Ingest, 24h Retention

### Input Parameters

| Parameter | Value |
|---|---|
| Daily span data ingest | 2 TB/day |
| Kafka retention | 24 hours |
| Replication factor | 3 (recommended, with `min.insync.replicas=2`) |
| Compression | ZSTD or Snappy at topic level |

### Storage Calculation

Tempo does **not** configure compression on the producer. Configure it at the Kafka topic or broker level. Protobuf-encoded trace data compresses well.

| Factor | Without Compression | With Compression (Snappy ~0.5x) | With Compression (ZSTD ~0.35x) |
|---|---|---|---|
| Data in retention window | 2 TB | 2 TB | 2 TB |
| After compression (per replica) | 2 TB | ~1 TB | ~0.7 TB |
| x Replication factor 3 | 6 TB | ~3 TB | ~2.1 TB |
| + Kafka overhead (~10%) | **~6.6 TB** | **~3.3 TB** | **~2.3 TB** |

### Throughput Calculation

| Metric | Value |
|---|---|
| Sustained ingest rate | 2 TB / 86,400s = **~23.7 MB/s** |
| Peak ingest (2-3x burst) | **~50-70 MB/s** |
| Write throughput (RF3) | 3 x 23.7 = **~71 MB/s** aggregate broker writes |
| Read throughput (3 consumer groups) | 3 x 23.7 = **~71 MB/s** aggregate broker reads |
| **Total broker I/O** | **~142 MB/s** sustained, **~280-420 MB/s** peak |

Consumer reads from the tail of the log typically hit page cache and do not generate disk I/O.

### Partition Count

Tempo defaults to 1000 partitions (`auto_create_topic_default_partitions`). At 2 TB/day (~24 MB/s), that yields only ~24 KB/s per partition. For this throughput:

- **100-200 partitions** is sufficient for data distribution
- Match the partition count to the number of block-builder + live-store instances
- Fewer partitions = less metadata overhead on controllers and fewer open file handles

## Cluster Configurations (Combined Controller+Broker Roles, KRaft)

### Option A: 3-Node Cluster (Minimum for RF3)

| Resource | Per Node |
|---|---|
| CPU | 8 cores |
| Memory | 64 GB |
| Disk | 1.1-1.2 TB NVMe/SSD (with compression) |
| Network | 10 Gbps recommended |
| KRaft role | Combined controller+broker |
| Partitions | 100-200 |

**Trade-off**: No headroom for a broker failure. When one node is down, under-replicated partitions cannot recover until it returns. Acceptable for non-critical workloads.

### Option B: 5-Node Cluster (Recommended)

| Resource | Per Node |
|---|---|
| CPU | 4-6 cores |
| Memory | 32 GB |
| Disk | 660-720 GB NVMe/SSD (with compression) |
| Network | 1-10 Gbps |
| KRaft role | Combined (3 voters, 2 observers) |
| Partitions | 200-300 |

**Benefit**: Survives 1 broker loss with full RF3 maintained. Spreads I/O across more nodes. 3 KRaft controller voters maintain quorum.

### Option C: 3-Node Cluster, RF2 (Cost-Optimized)

| Resource | Per Node |
|---|---|
| CPU | 4-6 cores |
| Memory | 32 GB |
| Disk | ~750 GB NVMe/SSD (with compression) |
| Network | 1-10 Gbps |
| Total disk | ~2.2 TB |

**Trade-off**: Lower durability. A single broker failure risks data loss during the failure window. May be acceptable when Tempo's block-builder and live-store consumers are keeping up (low lag).

### Comparison Summary

| | 3-Node RF3 (Min) | 5-Node RF3 (Recommended) | 3-Node RF2 (Budget) |
|---|---|---|---|
| Nodes | 3 | 5 | 3 |
| Disk per node | 1.1-1.2 TB | 660-720 GB | ~750 GB |
| **Total disk** | **3.3-3.6 TB** | **3.3-3.6 TB** | **~2.2 TB** |
| CPU per node | 8 cores | 4-6 cores | 4-6 cores |
| **Total CPU** | **24 cores** | **20-30 cores** | **12-18 cores** |
| Memory per node | 64 GB | 32 GB | 32 GB |
| **Total memory** | **192 GB** | **160 GB** | **96 GB** |
| Failure tolerance | 0 (degraded) | 1 broker | 0 (data risk) |
| Compression | ZSTD (topic-level) | ZSTD (topic-level) | ZSTD (topic-level) |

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
- Replication factor 3 with `min.insync.replicas=2`
- ZSTD compression at topic level (~0.35x ratio on protobuf trace data)
- 24-hour retention

Disk formula:

```
total_disk = daily_ingest × compression_ratio × replication_factor × overhead
           = daily_ingest × 0.35 × 3 × 1.1
```

### 1x.pico

For minimal production or pre-production environments with very low trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 50 GB/day |
| **Sustained throughput** | ~0.6 MB/s |
| **Write throughput (RF3)** | ~1.8 MB/s aggregate |
| **Read throughput (3 consumers)** | ~1.8 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 20-30 |

| Resource | Per Broker | Total (3 Brokers) |
|---|---|---|
| CPU | 1 core | **3 cores** |
| Memory | 4 GB | **12 GB** |
| Disk | 20 GB | **60 GB** |

### 1x.extra-small

For small development or staging environments with low trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 100 GB/day |
| **Sustained throughput** | ~1.2 MB/s |
| **Write throughput (RF3)** | ~3.5 MB/s aggregate |
| **Read throughput (3 consumers)** | ~3.5 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 30-50 |

| Resource | Per Broker | Total (3 Brokers) |
|---|---|---|
| CPU | 2 cores | **6 cores** |
| Memory | 8 GB | **24 GB** |
| Disk | 40 GB | **120 GB** |

### 1x.small

For production environments with moderate trace volume.

| | Value |
|---|---|
| **Ingest rate** | up to 500 GB/day |
| **Sustained throughput** | ~5.8 MB/s |
| **Write throughput (RF3)** | ~17.4 MB/s aggregate |
| **Read throughput (3 consumers)** | ~17.4 MB/s aggregate |
| **Brokers** | 3 |
| **Partitions** | 50-100 |

| Resource | Per Broker | Total (3 Brokers) |
|---|---|---|
| CPU | 4 cores | **12 cores** |
| Memory | 16 GB | **48 GB** |
| Disk | 200 GB | **600 GB** |

### 1x.medium

For production environments with high trace volume. This is the primary sizing target for the 2 TB/day scenario described above.

| | Value |
|---|---|
| **Ingest rate** | up to 2 TB/day |
| **Sustained throughput** | ~23.7 MB/s |
| **Write throughput (RF3)** | ~71 MB/s aggregate |
| **Read throughput (3 consumers)** | ~71 MB/s aggregate |
| **Brokers** | 3-5 |
| **Partitions** | 100-200 |

| Resource | Per Broker (3-node) | Total (3 Brokers) | Per Broker (5-node) | Total (5 Brokers) |
|---|---|---|---|---|
| CPU | 8 cores | **24 cores** | 4-6 cores | **20-30 cores** |
| Memory | 64 GB | **192 GB** | 32 GB | **160 GB** |
| Disk | 1.1-1.2 TB | **3.3-3.6 TB** | 660-720 GB | **3.3-3.6 TB** |

### Summary

| Size | Ingest Rate | Brokers | Partitions | Total CPU | Total Memory | Total Disk |
|---|---|---|---|---|---|---|
| **1x.pico** | up to 50 GB/day | 3 | 20-30 | 3 cores | 12 GB | 60 GB |
| **1x.extra-small** | up to 100 GB/day | 3 | 30-50 | 6 cores | 24 GB | 120 GB |
| **1x.small** | up to 500 GB/day | 3 | 50-100 | 12 cores | 48 GB | 600 GB |
| **1x.medium** | up to 2 TB/day | 3-5 | 100-200 | 20-24 cores | 160-192 GB | 3.3-3.6 TB |
