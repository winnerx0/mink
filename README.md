# mink

Event streaming pipeline built with gRPC, Kafka (KRaft), Postgres, and Prometheus.

## Architecture

```
gRPC Client
    │
    ▼
gRPC Server ──► Kafka (user-events)
                    │
                    ├──► consumer-audit       (logs every event)
                    ├──► consumer-projection  (dedup + persist to Postgres + Prometheus metrics)
                    │         │
                    │         └── on failure ──► Kafka (dead-letter)
                    └──► consumer-dlq         (logs dead-letter events)
```

Events are sent via gRPC, serialized to JSON, and published to Kafka. Each consumer runs under its own consumer group so all consumers receive every message independently.

## Services

| Service | Description | Port |
|---|---|---|
| `grpc_server` | Accepts events over gRPC, publishes to Kafka | `50051` |
| `grpc_client` | Test client that sends a sample event | — |
| `consumer_audit` | Logs each event with timestamp | — |
| `consumer_projection` | Deduplicates events, persists to Postgres, exposes Prometheus metrics | `2113` |
| `consumer_dlq` | Reads from `dead-letter` topic and logs failed events | — |
| Kafka | KRaft-mode broker (internal `9092`, host `29092`) | `9092` / `29092` |
| Postgres | Event store | `5432` |
| Prometheus | Scrapes projection metrics every 5s | `9090` |

## Getting Started

**Prerequisites:** Docker

```bash
# Start everything
docker compose up -d --build
```

To send a test event from the host:

```bash
go run cmd/grpc_client/main.go
```

## Event Flow

1. `grpc_client` sends an event to `grpc_server` via gRPC
2. `grpc_server` publishes it to the `user-events` Kafka topic
3. `consumer_audit` logs it
4. `consumer_projection` deduplicates, inserts into Postgres, and increments the Prometheus counter
5. If all 3 insert attempts fail, the event is published to the `dead-letter` topic
6. `consumer_dlq` reads and logs dead-letter events

## Metrics

`consumer_projection` exposes a Prometheus counter at `http://localhost:2113/metrics`:

| Metric | Description |
|---|---|
| `mink_events_processed_total` | Total unique events successfully persisted |

Prometheus is accessible at `http://localhost:9090`.

## Database

Postgres runs at `localhost:5432`. Credentials: user `mink`, password `mink`, database `mink`.

The `consumer_projection` service auto-creates the `events` table on startup:

```sql
CREATE TABLE IF NOT EXISTS events (
    id        VARCHAR(20) PRIMARY KEY,
    type      VARCHAR(255) NOT NULL,
    payload   TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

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
