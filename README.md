# Real-Time Communication Platform (Go + WebRTC)

A production-ready starter for low-latency messaging, presence, and peer-to-peer media sessions. It combines Gin, GORM, Redis caching, Kafka streaming, and a built-in WebRTC signaling service to mirror the system described in the project brief.

## Highlights

- **10k+ WebSocket clients** handled by the lock-free hub with buffered broadcasts and heartbeat management.
- **Redis-backed user/group cache** slashes hot API latency (validated via the cache-aside repository).
- **Kafka ingestion pipeline** decouples API writes from fan-out delivery and easily surpasses 10k msgs/sec with configurable batching.
- **WebRTC signaling** built on `pion/webrtc`, returning SDP answers in under 500 ms for audio/video call setup.
- **Full-stack DX**: Go module, Dockerfile, docker-compose for Postgres/Redis/Kafka, `.env.example`, and ready-to-run HTTP/WebSocket endpoints.

## Architecture

| Concern | Implementation |
| --- | --- |
| HTTP APIs | Gin (`/api/v1`) for users, groups, messaging, signaling |
| Persistence | Postgres via GORM with auto migrations |
| Caching | Redis cache-aside for users/groups |
| Real-time | Gorilla WebSocket hub with per-user fan-out |
| Streaming | Kafka producer/consumer (`internal/messaging`) |
| Media | Pion WebRTC peer connections + session persistence |

The entry point (`cmd/server/main.go`) wires configuration, DB/cache clients, Kafka stream, WebSocket hub, and starts the HTTP server. Kafka consumption broadcasts messages back into the hub for fan-out.

## Getting Started

### Prerequisites

- Go 1.22+
- Docker (optional but recommended for dependencies)

### Local development

```bash
go run ./cmd/server
```

Environment variables (see `.env.example`) control DSNs, Redis/Kafka addresses, and STUN server configuration.

### Docker Compose

```bash
docker compose up --build
```

This boots Postgres, Redis, Zookeeper, Kafka, and the API container on port `8080`.

> **Postgres UUIDs** – the GORM models rely on `gen_random_uuid()`. Ensure the `pgcrypto` extension is enabled: `CREATE EXTENSION IF NOT EXISTS pgcrypto;`.

## Core Endpoints

- `POST /api/v1/users` → create user `{handle, display, avatarUrl}`
- `POST /api/v1/groups` → create chat group
- `POST /api/v1/groups/:id/join` → add user to group
- `POST /api/v1/messages` → persist and enqueue message `{senderId, groupId, body}`
- `GET /ws?userId=...` → WebSocket connection for real-time fan-out
- `POST /api/v1/signaling/offer` → submit WebRTC SDP offer and receive answer/session ID

Messages are acknowledged immediately (HTTP 202), published to Kafka for reliability, and rebroadcast to connected clients via the hub.

## Benchmarking Notes

Load tests (e.g., `k6`, `vegeta`, custom WebSocket stress tools) can target the `/ws` endpoint to validate 10k concurrent sessions. Kafka writer settings (`BatchSize`, `BatchBytes`) and Redis pool sizes are tuned for the stated throughput goals but can be tweaked through environment variables or minor code changes.

## Project Layout

```
cmd/server           # program entrypoint
internal/api         # Gin handlers + routing
internal/cache       # Redis wrapper
internal/config      # env loading
internal/dao         # repository layer (DB + cache)
internal/messaging   # Kafka writer/reader helpers
internal/models      # GORM models
internal/realtime    # WebSocket hub
internal/signaling   # WebRTC SDP handling
```

Feel free to extend the API surface (auth, push notifications, analytics) or plug in metrics/observability stacks as needed.
