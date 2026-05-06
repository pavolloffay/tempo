# Tempo Replication Factor Analysis

This document explains how replication factor works in Grafana Tempo, why RF2 can be used for high availability, and the trade-offs involved.

## Table of Contents

- [Overview](#overview)
- [How Replication Works](#how-replication-works)
- [Standard Quorum Behavior](#standard-quorum-behavior)
- [Tempo's Special RF2 Handling](#tempos-special-rf2-handling)
- [Split-Brain Considerations](#split-brain-considerations)
- [Tempo 2.x vs 3.x Architecture](#tempo-2x-vs-3x-architecture)
- [Metrics Generator Support](#metrics-generator-support)
- [Recommendations](#recommendations)

## Overview

Tempo uses a distributed hash ring (via dskit) to determine which ingesters receive trace data. The replication factor controls how many copies of each span are written to provide durability and availability.

## How Replication Works

When a span arrives at the **distributor**:

1. The trace ID is hashed to determine ring token ownership
2. `N` ingesters are selected (where N = replication factor)
3. The span is written to those ingesters in parallel

```
                    Trace ID: abc123
                         │
                         ▼
                   ┌───────────┐
                   │Distributor│
                   └───────────┘
                         │
              Hash(abc123) → tokens
                         │
         ┌───────────────┼───────────────┐
         ▼               ▼               ▼
    ┌─────────┐    ┌─────────┐    ┌─────────┐
    │Ingester1│    │Ingester2│    │Ingester3│
    └─────────┘    └─────────┘    └─────────┘
         │               │               │
         └───────────────┴───────────────┘
                         │
                    Flush to
                   Object Storage
```

## Standard Quorum Behavior

The default dskit ring uses **quorum-based consistency**:

```go
// From vendor/github.com/grafana/dskit/ring/replication_strategy.go
minSuccess := (replicationFactor / 2) + 1
```

| Replication Factor | minSuccess (Quorum) | Failure Tolerance |
|--------------------|---------------------|-------------------|
| 1                  | 1                   | 0                 |
| 2                  | 2                   | 0 (both must succeed) |
| 3                  | 2                   | 1                 |
| 4                  | 3                   | 1                 |
| 5                  | 3                   | 2                 |

**Problem with RF2 + standard quorum**: Both ingesters must succeed for a write to be acknowledged, providing **no failure tolerance**.

## Tempo's Special RF2 Handling

Tempo overrides the default quorum behavior for RF2 with a custom **EventuallyConsistentStrategy**.

### Code Reference

From `pkg/ring/ring.go`:

```go
// New creates a new distributed consistent hash ring. It shadows the cortex
// ring.New method so we can use our own replication strategy for repl factor = 2
func New(cfg ring.Config, name, key string, reg prometheus.Registerer) (*ring.Ring, error) {
    if cfg.ReplicationFactor == 2 {
        return newEventuallyConsistentRing(cfg, name, key, reg)
    }
    return ring.New(cfg, name, key, log.Logger, reg)
}

// EventuallyConsistentStrategy represents a repl strategy with a consistency of 1 on read and
// write. Note this is NOT strongly consistent! It is _eventually_ consistent :)
type EventuallyConsistentStrategy struct{}

func (s *EventuallyConsistentStrategy) Filter(...) ([]ring.InstanceDesc, int, error) {
    minSuccess := 1  // Only 1 replica needs to succeed!
    // ...
}
```

### Behavior Comparison

| Aspect | Standard RF2 | Tempo RF2 (Eventually Consistent) |
|--------|--------------|-----------------------------------|
| minSuccess | 2 | **1** |
| Write succeeds if | Both ingesters are up | **Either** ingester is up |
| Failure tolerance | None | 1 ingester can fail |
| Consistency | Strong | **Eventual** |

### Trade-offs

**Advantages:**
- Write availability: One ingester can be down without failing writes
- Simpler operations during rolling upgrades

**Disadvantages:**
- Data may be lost if the single successful ingester crashes before flushing
- Queries may return incomplete traces if data hasn't propagated
- Not strongly consistent

## Split-Brain Considerations

### Why Traditional Split-Brain Doesn't Apply

Split-brain typically occurs in leader-based systems where network partitions cause multiple nodes to believe they are the leader. Tempo's architecture is different:

1. **No leader election** - Ingesters are stateless peers
2. **Trace ID determines ownership** - Consistent hashing, not coordination
3. **Object storage is the source of truth** - Ingesters are just a write buffer

```
Traditional Split-Brain:          Tempo's Model:

   ┌─────┐     ┌─────┐            Distributor
   │Node1│ X   │Node2│                │
   │LEADER│    │LEADER│          ┌────┴────┐
   └─────┘     └─────┘           ▼         ▼
   Both think they're         Ingester1  Ingester2
   authoritative              (peer)     (peer)
                                  │         │
                                  └────┬────┘
                                       ▼
                              Object Storage (truth)
```

### What CAN Go Wrong with RF2

#### 1. Data Loss on Ingester Failure

```
Time T1: Write arrives
         - Ingester1: ✓ (succeeds)
         - Ingester2: ✗ (down)
         - minSuccess=1, so write ACKed to client

Time T2: Ingester1 crashes BEFORE flush

Result: Data lost! It was only in Ingester1's memory.
```

#### 2. Incomplete Traces During Partition

```
Network Partition:

   Zone A          │          Zone B
   ┌──────────┐    │    ┌──────────┐
   │Ingester1 │    X    │Ingester2 │
   │has spans │    │    │has spans │
   │1,2,3     │    │    │4,5,6     │
   └──────────┘    │    └──────────┘

Query: Which ingester has the complete trace?
Neither! Trace is split across both.
```

#### 3. Duplicate Spans After Recovery

If both ingesters were written to successfully, and later one becomes unhealthy then recovers:
- Both ingesters may flush the same spans
- Object storage now has duplicates
- Compactor must deduplicate

## Tempo 2.x vs 3.x Architecture

### Tempo 2.x (Ingester-based)

```
┌─────────────┐     ┌───────────┐     ┌────────────────┐
│ Distributor │────▶│ Ingesters │────▶│ Object Storage │
└─────────────┘     └───────────┘     └────────────────┘
                          │
                    Ring-based RF
                    (RF2 = eventually consistent)
```

- Replication handled by ingester ring
- RF2 uses EventuallyConsistentStrategy
- RF3 recommended for strong durability

### Tempo 3.x (Kafka-based)

```
┌─────────────┐     ┌─────────┐     ┌────────────┐     ┌────────────────┐
│ Distributor │────▶│  Kafka  │────▶│ Live-store │────▶│ Object Storage │
└─────────────┘     └─────────┘     └────────────┘     └────────────────┘
                         │                 │
                   Kafka RF          Zone-aware RF2
                   (durability)      (read availability)
```

From `docs/sources/tempo/introduction/architecture.md`:
> "This enables Tempo to operate with a replication factor of 1 (RF1) while maintaining durability through Kafka."

**Key differences:**
- Kafka provides write durability (configure Kafka's own replication)
- Live-stores operate with RF1 for data processing
- Zone-aware live-stores provide RF2 for read availability (quorum=1)
- No split-brain concerns because Kafka handles ordering and durability

## Metrics Generator Support

Both architectures support the metrics-generator, but with different data sources:

| Aspect | Tempo 2.x | Tempo 3.x |
|--------|-----------|-----------|
| Data source | gRPC from distributor | Kafka consumer |
| Coupling | Tight (ring-based) | Loose (Kafka) |
| Failure impact | Generator down = lost metrics | Kafka buffers, replay possible |
| Scaling | Ring rebalancing | Kafka partitions |

### Generated Metrics

The metrics-generator produces:

**Span Metrics (RED):**
- `traces_spanmetrics_latency` (histogram)
- `traces_spanmetrics_calls_total` (counter)
- `traces_spanmetrics_size_total` (counter)

**Service Graphs:**
- `traces_service_graph_request_total`
- `traces_service_graph_request_failed_total`
- `traces_service_graph_request_server_seconds`
- `traces_service_graph_request_client_seconds`

**Host Info:**
- `traces_host_info` (gauge)

## Recommendations

### For Tempo 2.x (Ingester-based)

| Requirement | Recommended RF | Rationale |
|-------------|----------------|-----------|
| Development/Testing | 1 | Simplicity |
| Production (cost-sensitive) | 2 | HA with eventual consistency trade-off |
| Production (data-critical) | **3** | Strong durability, tolerates 1 failure |

### For Tempo 3.x (Kafka-based)

| Component | Recommended Configuration |
|-----------|---------------------------|
| Kafka | RF3 with `min.insync.replicas=2` |
| Live-stores | Zone-aware deployment (2+ zones) |
| Block-builders | At least 2 replicas |

### Migration Path

If currently on Tempo 2.x with RF2 and concerned about durability:

1. **Short-term**: Increase to RF3 for stronger guarantees
2. **Long-term**: Migrate to Tempo 3.x with Kafka for architectural improvements

## References

- [Tempo Architecture Documentation](https://grafana.com/docs/tempo/latest/introduction/architecture/)
- [Zone-aware Live-stores](https://grafana.com/docs/tempo/latest/operations/manage-advanced-systems/zone-aware-live-stores/)
- [dskit Ring Implementation](https://github.com/grafana/dskit/tree/main/ring)
- Source code: `pkg/ring/ring.go` (EventuallyConsistentStrategy)
