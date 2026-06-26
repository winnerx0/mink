# mink

Event streaming pipeline built with gRPC, Kafka (KRaft), and Prometheus.

## Architecture

```
gRPC Client
    │
    ▼
gRPC Server ──► Kafka (user-events topic)
                    │
                    ├──► consumer-audit      (logs every event)
                    ├──► consumer-analytics  (deduplication + Prometheus metrics)
                    └──► consumer-dlq        (dead-letter queue, WIP)
```

Events are sent via gRPC, serialized to JSON, and published to Kafka. Multiple consumers process the same topic under different consumer groups.

## Services

| Service | Description | Port |
|---|---|---|
| `grpc-server` | Accepts events over gRPC, publishes to Kafka | `50051` |
| `grpc-client` | Test client that sends a sample event | — |
| `consumer-audit` | Logs each event with timestamp | — |
| `consumer-analytics` | Deduplicates events, exposes Prometheus metrics | `2113` |
| `consumer-dlq` | Dead-letter queue consumer | WIP |
| Kafka | KRaft-mode broker | `9092` |
| Prometheus | Scrapes analytics metrics every 5s | `9090` |

## Getting Started

**Prerequisites:** Go, Docker

```bash
# Start Kafka + Prometheus
docker compose up -d

# Generate protobuf (requires protoc + plugins)
make gen

# Start the gRPC server
go run cmd/grpc_server/main.go

# In another terminal, run the audit consumer
go run cmd/consumer_audit/main.go

# In another terminal, run the analytics consumer
go run cmd/consumer_analytics/main.go

# Send a test event
go run cmd/grpc_client/main.go
```

## Metrics

The analytics consumer exposes a Prometheus counter at `http://localhost:2113/metrics`:

| Metric | Description |
|---|---|
| `mink_events_processed_total` | Total number of unique events processed |

Prometheus scrapes this endpoint and is accessible at `http://localhost:9090`.

## Proto

The event service is defined in `proto/event.proto`:

```proto
service EventService {
  rpc SendEvent(SendEventRequest) returns (SendEventResponse)
}
```

To regenerate after editing the proto:

```bash
make gen
```

Requires `protoc`, `protoc-gen-go`, and `protoc-gen-go-grpc`.
