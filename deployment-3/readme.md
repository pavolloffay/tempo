# Tempo Distributed Deployment on Kubernetes (Kafka Architecture)

This example deploys Tempo using the new Kafka-based architecture on Kubernetes.

## Prerequisites

- A Kubernetes cluster (Kind, OpenShift, or other)
- `kubectl` configured to access the cluster
- Strimzi or Red Hat Streams for Apache Kafka operator installed

### Option A: Strimzi on Kind/Kubernetes

Install Strimzi and configure it to watch the `tempo-kafka` namespace (or all namespaces):

```bash
# Create Strimzi namespace and install the operator
kubectl create namespace strimzi-system
kubectl create -f 'https://strimzi.io/install/latest?namespace=strimzi-system' -n strimzi-system

# Wait for the operator to be ready
kubectl wait --for=condition=available deployment/strimzi-cluster-operator -n strimzi-system --timeout=120s

# Configure Strimzi to watch all namespaces (or set to 'tempo-kafka' for just this namespace)
kubectl set env deploy/strimzi-cluster-operator -n strimzi-system STRIMZI_NAMESPACE='*'
```

### Option B: Red Hat Streams on OpenShift

The operator is installed via OLM Subscription from the `redhat-operators` catalog:

```bash
kubectl apply -f namespace.yaml
kubectl apply -f streams-operator.yaml
# Wait for the operator CSV to succeed before creating Kafka resources
kubectl wait subscription/amq-streams -n openshift-operators --for=jsonpath='{.status.state}'=AtLatestKnown --timeout=300s
```

The `streams-operator.yaml` uses the OLM `Subscription` CR to install from the
`redhat-operators` catalog. This requires OpenShift or a cluster with OLM installed.

## Architecture

```
                         ┌──────────────┐
                         │  Distributor  │
                         └──────┬───────┘
                                │ writes
                                ▼
                    ┌───────────────────────┐
                    │   Kafka (Strimzi)     │
                    │   KRaft / no ZK       │
                    └───┬───────┬───────┬───┘
                        │       │       │
              ┌─────────┘       │       └─────────┐
              ▼                 ▼                  ▼
    ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐
    │  Live Store  │  │ Block Builder │  │ Metrics Generator │
    │  (zone-a/b)  │  │              │  │   (optional)      │
    └──────┬───────┘  └──────┬───────┘  └──────────────────┘
           │                 │
           │                 ▼
           │         ┌──────────────┐
           │         │ Object Store │ (MinIO / S3)
           │         └──────┬───────┘
           │                │
           ▼                ▼
    ┌──────────────────────────┐
    │         Querier          │
    └──────────┬───────────────┘
               │
    ┌──────────▼───────────────┐
    │     Query Frontend       │
    └──────────────────────────┘

    Backend Scheduler + Workers → compaction & retention
```

## Components

| Component | Kind | Replicas | Description |
|---|---|---|---|
| **Kafka** (Strimzi) | Kafka CR | 3 controllers + 3 brokers | KRaft-based Kafka cluster (no ZooKeeper) |
| **Distributor** | Deployment | 2 | Receives OTLP traces, writes to Kafka |
| **Live Store** | StatefulSet | 2 per zone (zone-a, zone-b) | Consumes Kafka, serves recent traces |
| **Block Builder** | StatefulSet | 3 | Consumes Kafka, builds Parquet blocks to object storage |
| **Backend Scheduler** | StatefulSet | 1 | Schedules compaction and retention jobs |
| **Backend Worker** | Deployment | 2 | Executes compaction and retention jobs |
| **Query Frontend** | Deployment | 2 | Routes and shards queries |
| **Querier** | Deployment | 2 | Queries live stores and object storage |
| **MinIO** | Deployment | 1 | S3-compatible object storage (dev only) |

## Deploy

```bash
kubectl apply -k .
```

Or apply individual files:

```bash
kubectl apply -f namespace.yaml
kubectl apply -f streams-operator.yaml
# Wait for operator to be ready
kubectl apply -f kafka.yaml
# Wait for Kafka to be ready
kubectl wait kafka/tempo-kafka --for=condition=Ready --timeout=300s -n tempo-kafka
kubectl apply -f minio.yaml
kubectl apply -f tempo-config.yaml
kubectl apply -f gossip-ring.yaml
kubectl apply -f distributor.yaml
kubectl apply -f live-store.yaml
kubectl apply -f block-builder.yaml
kubectl apply -f backend-scheduler.yaml
kubectl apply -f backend-worker.yaml
kubectl apply -f query-frontend.yaml
kubectl apply -f querier.yaml
```

## Send Traces

The distributor exposes OTLP endpoints:
- gRPC: `distributor.tempo-kafka.svc.cluster.local:4317`
- HTTP: `distributor.tempo-kafka.svc.cluster.local:4318`

## Query Traces

The query-frontend exposes the Tempo API:
- HTTP: `query-frontend.tempo-kafka.svc.cluster.local:3200`

## Notes

- **MinIO** is for development only. Replace with a real S3-compatible backend for production.
- **Strimzi** manages the Kafka cluster lifecycle. The `Kafka` CR uses KRaft mode (no ZooKeeper) with separate controller and broker node pools.
- **Live stores** are deployed across two availability zones for high availability.
- **Block builders** consume from Kafka partitions and write Parquet blocks to object storage. The number of replicas should match or divide evenly into the number of Kafka partitions.
- **Backend scheduler** runs as a single replica and coordinates compaction/retention work.

## Grafana

To query traces locally, port-forward the query-frontend and run Grafana with a Tempo datasource:

```bash
# Port-forward query-frontend to localhost:3200
kubectl port-forward svc/query-frontend -n tempo-kafka 3200:3200
```

Then run Grafana locally via Docker with the Tempo datasource pre-configured:

```bash
# Linux: use --network=host so Grafana can reach the port-forwarded service on localhost
docker run --rm --network=host \
  -e GF_AUTH_ANONYMOUS_ENABLED=true \
  -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
  -e GF_AUTH_DISABLE_LOGIN_FORM=true \
  grafana/grafana:latest
```

Once Grafana is running, add Tempo as a datasource:

1. Open http://localhost:3000
2. Go to **Connections > Data sources > Add data source**
3. Select **Tempo**
4. Set the URL to `http://localhost:3200` (Linux with `--network=host`) or `http://host.docker.internal:3200` (macOS/Windows)
5. Click **Save & test**
6. Navigate to **Explore** and select the Tempo datasource to search for traces

## Generate Sample Traces

Deploy telemetrygen as a Job in the cluster to send sample traces to the distributor:

```bash
kubectl apply -f telemetrygen.yaml
```

To re-run it, delete the old job first:

```bash
kubectl delete job telemetrygen -n tempo-kafka --ignore-not-found
kubectl apply -f telemetrygen.yaml
```

Check the job logs:

```bash
kubectl logs job/telemetrygen -n tempo-kafka
```