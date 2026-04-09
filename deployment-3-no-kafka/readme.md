# Tempo 3.0 without Kafka

This deployment demonstrates running Tempo 3.0 without Kafka, using the traditional ingester-based architecture with WAL (Write-Ahead Log).

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ Distributor │────▶│  Ingester   │────▶│   MinIO     │
│  (OTLP)     │     │   (WAL)     │     │ (S3 Store)  │
└─────────────┘     └─────────────┘     └─────────────┘
                           │
                           ▼
┌─────────────┐     ┌─────────────┐
│   Query     │◀────│   Querier   │
│  Frontend   │     │             │
└─────────────┘     └─────────────┘
```

- **Distributor**: Receives traces via OTLP (gRPC:4317, HTTP:4318) and pushes to ingesters
- **Ingester**: Stores traces in WAL, periodically flushes to object storage
- **Querier**: Queries ingesters for recent data and object storage for historical data
- **Query-Frontend**: Routes and schedules queries to queriers
- **MinIO**: S3-compatible object storage for trace blocks

## Prerequisites

- Kind cluster or Kubernetes cluster
- kubectl configured
- Docker/Podman for building images

## Build and Deploy

### 1. Create Kind Cluster

```bash
kind create cluster --name=workshop
```

### 2. Build Tempo Image

```bash
# Build the binary
CGO_ENABLED=0 go build -o bin/linux/tempo-amd64 ./cmd/tempo/

# Build Docker image
docker build -f ./cmd/tempo/Dockerfile -t pavolloffay/tempo:no-kafka-1 .

# Load into Kind
kind load docker-image pavolloffay/tempo:no-kafka-1 --name=workshop
```

### 3. Deploy to Kubernetes

```bash
kubectl apply -k ./deployment-3-no-kafka/
```

### 4. Wait for Pods

```bash
kubectl get pods -n tempo -w
```

All pods should become Ready:
- distributor
- ingester-0
- querier
- query-frontend
- minio

## Testing

### Send Test Traces

The deployment includes a telemetrygen job that sends test traces:

```bash
# Delete and recreate to send new traces
kubectl delete job telemetrygen -n tempo
kubectl apply -f ./deployment-3-no-kafka/telemetrygen.yaml
```

### Query Traces

```bash
# Using a curl pod
kubectl run -n tempo curl-test --rm -it --restart=Never --image=curlimages/curl -- \
  -s "http://query-frontend:3200/api/search?tags=service.name%3Dtelemetrygen"
```

### Check Ring Status

```bash
kubectl port-forward -n tempo svc/distributor 3200:3200
curl http://localhost:3200/ingester/ring
```

## Configuration

The Tempo configuration is in `tempo-config.yaml`. Key settings for kafkaless mode:

```yaml
ingester:
  lifecycler:
    ring:
      kvstore:
        store: memberlist
      replication_factor: 3
  flush_check_period: 10s
  flush_all_on_shutdown: true
  max_block_duration: 5m
```

## Troubleshooting

### Memberlist DNS Errors

Initial DNS errors for `gossip-ring.tempo.svc.cluster.local` are normal during startup. The pods will eventually join the cluster.

## Cleanup

```bash
kubectl delete -k ./deployment-3-no-kafka/
kind delete cluster --name=workshop
```

## Grafana

Run Grafana in Docker and connect it to Tempo running in Kind.

### 1. Expose Query-Frontend

```bash
# Port-forward query-frontend to localhost
kubectl port-forward -n tempo svc/query-frontend 3200:3200
```

### 2. Run Grafana

```bash
docker run --rm -it \
  --name grafana \
  --network host \
  -e GF_AUTH_ANONYMOUS_ENABLED=true \
  -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
  grafana/grafana:latest
```

