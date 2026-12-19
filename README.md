# Fleet Monitor — Device Operations Platform

**Author:** Nikita Sachan

Real-time device telemetry ingestion, rule evaluation, incident deduplication, transactional notifications, and a live operator dashboard backed by PostgreSQL.

## Overview

- **Ingest API (`backend/`)**: FastAPI service accepting single or batched device events (`POST /api/v1/events`) with SHA-256 `X-Device-Key` auth, per-item validation, `(device_id, event_id)` idempotency, and `429 Retry-After` queue backpressure.
- **Async Worker (`backend/app/worker.py`)**: Claims `event_jobs` via `FOR UPDATE SKIP LOCKED` with visibility leases, evaluates `threshold` (with consecutive-event support in `occurred_at` order), `silence`, and `event_type` rules, deduplicates active incidents, records `rule_evaluations` for explainability, and dispatches outbox notifications with exponential backoff and dead-lettering.
- **Live Dashboard (`frontend/`)**: React + TypeScript UI streaming real-time events and incident updates over SSE (`Last-Event-ID` resume), with device health views, incident acknowledgement/resolution, rule management, and failure inspection.
- **Fleet Simulator (`simulator/`)**: Generates telemetry and fault events across simulated locations with offline buffering, burst replay, duplicates, out-of-order delivery, and malformed payload injection.

## Documentation

- [Architecture & Reliability Notes](docs/architecture.md)
- [Device Ingestion Protocol](docs/protocol.md)
- [Deployment, Monitoring & Scaling](docs/deployment.md)

## Quick Start (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

- Dashboard: `http://localhost:3000`
- API & OpenAPI docs: `http://localhost:8000/docs`
- Health / Readiness / Metrics: `/healthz`, `/readyz`, `/metrics`

## Local Development (Without Docker)

Requires PostgreSQL 15+, Python 3.12+ (`uv`), and Node 20+.

```bash
# 1. Create role and databases (adjust as needed)
psql postgres -c "CREATE USER ops WITH SUPERUSER PASSWORD 'ops';"
createdb -O ops ops_platform
createdb -O ops ops_platform_test

# 2. Start API
cd backend && uv sync --dev
uv run uvicorn app.main:app --host 0.0.0.0 --port 8000

# 3. Start Worker (separate terminal)
cd backend && uv run python -m app.worker

# 4. Start Frontend (separate terminal)
cd frontend && npm install && npm run dev
```

Frontend runs at `http://localhost:5173` and proxies `/api/*` to `http://localhost:8000`.

## Device Simulator

```bash
cd simulator && uv run simulate.py
```

Defaults: `4` devices at `1.0` events/sec for `75s`, with `35s` offline windows every `20s`.

Available flags: `--url`, `--devices`, `--rate`, `--duration` (`0` = infinite), `--offline-every`, `--offline-duration`, `--dup-rate`, `--ooo-rate`, `--malformed-rate`.

## Running Tests

```bash
# Backend integration tests (runs against PostgreSQL)
cd backend && uv run pytest -v

# Simulator tests
cd simulator && uv run pytest -v

# Frontend unit tests
cd frontend && npm test
```
