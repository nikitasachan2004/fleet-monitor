# Architecture

## Overview

```mermaid
flowchart LR
    D[Devices / Simulator] -->|POST /api/v1/events| API[FastAPI Ingestion & Query API]
    API -->|TX: insert events + event_jobs + update last_seen| PG[(PostgreSQL)]
    PG -->|FOR UPDATE SKIP LOCKED + Lease| W[Async Worker]
    W -->|TX: evaluate rules + upsert incident + outbox + stream_events| PG
    PG -->|LISTEN/NOTIFY ops_stream| API
    API -->|SSE /api/v1/stream Last-Event-ID| UI[React Dashboard]
    W -->|Exponential Backoff + Jitter| WH[Webhook / Log Notifier]
    W -->|Dead-Letter on max_attempts| PG
```

## Data Flow

1. **Ingest**: `POST /api/v1/events` authenticates the device via `X-Device-Key` (SHA-256 hashed), checks queue depth for backpressure (`429 + Retry-After`), validates each event independently with Pydantic, inserts into `events` with `ON CONFLICT (device_id, event_id) DO NOTHING`, enqueues an `event_jobs` row, and advances `devices.last_seen_at` monotonically (`GREATEST`) in one transaction before returning `202 Accepted`.
2. **Process**: The worker claims pending or lease-expired `event_jobs` using `FOR UPDATE SKIP LOCKED`, evaluates enabled rules in `occurred_at` order, upserts active incidents via a partial unique index `WHERE state IN ('open', 'acknowledged')`, records `rule_evaluations` for explainability, writes `notifications` to the outbox, and emits `stream_events` + `pg_notify('ops_stream')`.
3. **Silence & Outbox**: On a 5s tick, the worker evaluates `silence` rules against `devices.last_seen_at` and dispatches pending `notifications` with exponential backoff and jitter.
4. **Live UI**: The React dashboard subscribes to `/api/v1/stream` (SSE). On disconnect, it retains last-known state, shows a warning banner, reconnects with exponential backoff passing `Last-Event-ID`, and refetches snapshots on recovery.

## Key Decisions & Alternatives Considered

| Choice | Alternative Rejected | Why |
|---|---|---|
| **PostgreSQL as DB + Queue (`SKIP LOCKED`) + Outbox** | Kafka / RabbitMQ / Redis | Eliminates dual-write races between DB commits and broker publishes. One ACID transaction commits `events`, `event_jobs`, `incidents`, and `notifications`. Zero extra infrastructure to operate at prototype/mid scale. |
| **HTTP `POST` batch ingestion** | MQTT / gRPC | Devices behind NAT/firewalls reconnect easily over HTTPS `POST` with standard `429 Retry-After` backpressure and per-item batch acks. |
| **Server-Sent Events (SSE)** | WebSockets | Traffic from server to dashboard is unidirectional; SSE works over plain HTTP/1.1+, supports native `Last-Event-ID` resume, and requires no sticky-session framing. |
| **Plain SQL migrations (`001_init.sql`)** | Alembic | 10 tables with partial unique indexes are clearer and easier to audit in raw SQL without migration-tool boilerplate. |

## Reliability Guarantees

**At-least-once processing with idempotent effects, giving effectively-once incident creation.**

- Event ingestion is idempotent on `(device_id, event_id)`.
- Job claiming uses a visibility lease (`locked_until`). If a worker crashes mid-job, the lease expires and another worker reclaims the job.
- Incident creation uses `INSERT ... ON CONFLICT (rule_id, device_id) WHERE state IN ('open', 'acknowledged') DO UPDATE`, so concurrent workers or reprocessed jobs never create duplicate active incidents.

## Failure Modes & Behaviour

- **Duplicate event delivery**: `ON CONFLICT DO NOTHING` returns `status: "duplicate"` in the batch response; no second job is enqueued and rules never re-fire.
- **Accepted event fails processing**: Worker catches the error, stores `last_error`, and retries up to `max_attempts` (default 5). After `max_attempts`, the job moves to `status = 'failed'` (visible in `/api/v1/admin/failures`).
- **Worker or API process restarts**: In-flight jobs whose `locked_until` lease expires are reclaimed by the restarted worker. API restarts trigger SSE reconnects with `Last-Event-ID` replay.
- **External notification service unavailable**: Outbox rows retry with exponential backoff (`base * 2^(attempt-1) * jitter(0.8..1.2)`). After `max_attempts`, status becomes `dead_letter` (reflected in the `ops_notifications_dead_letter` gauge on `/metrics`).
- **Device offline for minutes & burst replay**: Device buffers locally and replays in batches. `last_seen_at` only moves forward; consecutive threshold rules query ordered by `occurred_at DESC, seq DESC`.
- **Ingestion exceeds capacity**: When `event_jobs` depth reaches `QUEUE_BACKPRESSURE_DEPTH` (default 5000), ingestion returns `429 Too Many Requests` with `Retry-After`.

## Known Limitations

- **Out-of-order SSE commit visibility**: `stream_events.id` is assigned from a sequence before `COMMIT`, so two concurrent worker transactions can commit out of order. A reconnecting client resuming from `Last-Event-ID` could miss an event whose lower ID committed after a higher ID was already streamed.
- **One DB connection per SSE client**: Each `/api/v1/stream` connection opens a dedicated `asyncpg` connection for `LISTEN ops_stream`, so concurrent dashboard viewers are bounded by PostgreSQL `max_connections` unless fanned out in-process.
- **Unbounded table growth**: `stream_events`, `event_jobs`, and `rule_evaluations` have no automatic retention or pruning job in this prototype.
- **At-least-once notification delivery**: If the worker crashes after an external webhook HTTP `POST` succeeds but before `COMMIT`, the notification row remains `pending` and will be sent a second time on recovery.
- **Replayed historical events can open incidents**: Threshold and `event_type` rules evaluate on `occurred_at` even for old buffered events, so delayed anomalies still raise incidents and notify operators; silence auto-resolve is guarded by `opened_at <= occurred_at` so stale historical events cannot clear a newer outage.
- **Unauthenticated operator UI**: Dashboard, rule, incident, and `/api/v1/admin/failures` endpoints are unauthenticated (assuming a private network or VPN); only device ingestion requires `X-Device-Key`.
- **Clock skew**: Consecutive-threshold evaluation trusts device `occurred_at` (up to `MAX_FUTURE_SKEW_SECONDS`, default 300s), while `devices.last_seen_at` uses server `received_at` so a skewed device clock cannot hide from silence rules.
