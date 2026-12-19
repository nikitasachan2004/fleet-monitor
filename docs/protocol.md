# Device Ingestion Protocol

## Transport & Authentication

- **Endpoint**: `POST /api/v1/events`
- **Auth**: `X-Device-Key: <raw_api_key>` header. Keys are stored as SHA-256 hashes in `devices.api_key_hash`. Missing keys return `401`; unknown devices or invalid keys return `403`.
- **Body**: A single JSON object or a JSON array of up to `MAX_BATCH_SIZE` (default `200`) objects, capped at `MAX_REQUEST_BYTES` (default `1 MiB`).

## Event Schema

| Field | Type | Constraints | Notes |
|---|---|---|---|
| `event_id` | UUID | Required | Device-generated v4 UUID used for idempotency |
| `device_id` | string | 1..128 chars | Registered device identifier |
| `seq` | integer | `>= 0` | Per-device monotonic sequence number |
| `occurred_at` | ISO-8601 | Required | Device clock timestamp (UTC recommended) |
| `type` | string | 1..128 chars | e.g. `telemetry`, `fault`, `heartbeat` |
| `payload` | object | Required | Arbitrary JSON key-value readings |

Server stamps `received_at` on commit.

## Acknowledgement Semantics

`POST /api/v1/events` returns `202 Accepted` once all valid, non-duplicate events in the batch are durably committed to `events` and `event_jobs`.

```json
{
  "accepted": 2,
  "duplicate": 1,
  "rejected": 1,
  "results": [
    {"index": 0, "event_id": "...", "status": "accepted", "reason": null},
    {"index": 1, "event_id": "...", "status": "duplicate", "reason": null},
    {"index": 2, "event_id": "bad", "status": "rejected", "reason": "Input should be a valid UUID"}
  ]
}
```

- Malformed items are rejected individually without failing valid items in the same batch.
- `accepted` and `duplicate` items can be safely removed from the device's local buffer.

## Idempotency, Reconnect & Replay Contract

1. **Idempotency key**: `UNIQUE (device_id, event_id)`. Retrying a timed-out `POST` or replaying buffered events never creates duplicate rows or re-triggers rules.
2. **Offline buffering**: When unreachable or receiving `5xx`, devices buffer events locally in order.
3. **Backpressure**: On `429 Too Many Requests`, devices must honor the `Retry-After` header (seconds) before retrying.
4. **Out-of-order replay**: Devices may replay buffered events out of order or interleaved with live events. The server advances `devices.last_seen_at` only via `GREATEST` and evaluates consecutive rules ordered by `occurred_at DESC, seq DESC`.
